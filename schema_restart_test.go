package graphdb

import "testing"

// Index definitions must survive a restart exactly: no index forgotten (even
// with zero entries), none invented from index key bytes. Covers the
// standalone write path and the WAL-follower applier.
func TestSchema_SurvivesRestartExactly(t *testing.T) {
	check := func(t *testing.T, db *DB) {
		t.Helper()
		if !db.HasIndex("empty") || !db.HasIndex("city") {
			t.Fatal("index forgotten after restart")
		}
		if got := db.ListCompositeIndexes(); len(got) != 1 {
			t.Fatalf("composite indexes after restart = %v, want exactly [city n]", got)
		}
	}
	populate := func(db *DB) {
		for i := 0; i < 20; i++ {
			db.AddNode(Props{"city": []string{"c0", "c1", "city"}[i%3], "n": i})
		}
	}

	t.Run("standalone", func(t *testing.T) {
		dir := t.TempDir()
		db := fsmOpen(t, dir)
		populate(db)
		for _, err := range []error{db.CreateIndex("empty"), db.CreateIndex("city"), db.CreateCompositeIndex("city", "n")} {
			if err != nil {
				t.Fatal(err)
			}
		}
		db.Close()
		db = fsmOpen(t, dir)
		defer db.Close()
		check(t, db)
	})

	t.Run("wal follower", func(t *testing.T) {
		leader := regOpen(t, "leader", true, 1)
		populate(leader)
		leader.CreateIndex("empty")
		leader.CreateIndex("city")
		leader.CreateCompositeIndex("city", "n")
		dir := t.TempDir()
		follower, err := Open(dir, Options{ShardCount: 1, Role: "follower", NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		regShip(t, leader, NewApplier(follower))
		follower.Close()
		follower, err = Open(dir, Options{ShardCount: 1, Role: "follower", NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		defer follower.Close()
		check(t, follower)
	})
}
