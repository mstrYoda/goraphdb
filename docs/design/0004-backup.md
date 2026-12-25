# 0004: Backup and restore

Status: implemented

## Goal

Someone who loses their server or whole cluster gets their data back, and knows
before that day that it will work.

## Decisions

- **A backup is a copy of the database files**, not an export of the data. It is
  fast, includes indexes, and needs no code per feature.
- **It does not hold up writes.** It copies the pages of one read transaction,
  and later commits write other pages. The file can grow meanwhile, because
  those pages cannot be reused. The file is opened together with the
  transaction, so a compaction can replace it during the copy.
- **All shards are copied as of the same moment.** Writes to a database with
  several shards hold a shared lock, which the backup takes for the instant it
  begins. Otherwise it could contain half of an edge between two shards.
- **Every damage is detected:** a SHA-256 over everything, then a check of the
  file structure and of every record at restore. An aborted download breaks the
  connection instead of ending normally.
- **Restore only creates.** It works offline, needs an empty directory, and the
  database appears when all checks passed. An interrupted restore leaves a
  marker, and Open refuses the directory.
- **The identity of the old cluster is removed.** Above all the applied Raft
  index: with it, a new cluster would silently skip its first writes.
- **IDs are not given out twice**, also not those of nodes deleted before the
  backup, because other systems can have stored them.
- **In a cluster, the leader answers by default,** after confirming that it
  still leads. So the backup has every acknowledged write. `?node=ID` takes the
  copy of one node as it is and spares the leader.

## Not included

- Recovery to a point between two backups
- Incremental backups and encryption
- Restore into a running server

## Cost

336 MB database, 8 durable writers, one laptop: 2.7 s, 86 MB compressed. Writes
during the backup: 1,828/s, p99 8.9 ms (without: 1,763/s, p99 9.6 ms).
