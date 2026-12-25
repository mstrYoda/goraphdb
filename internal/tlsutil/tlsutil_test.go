package tlsutil

import (
	"crypto/tls"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func gen(t *testing.T, hosts ...string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "certs")
	if err := GenerateCluster(dir, hosts); err != nil {
		t.Fatal(err)
	}
	return dir
}

func cluster(t *testing.T, dir, host string) *tls.Config {
	t.Helper()
	c, err := Cluster(dir+"/ca.crt", dir+"/"+host+".crt", dir+"/"+host+".key")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// talk connects client to a server and sends one byte each way.
func talk(t *testing.T, srv, cli *tls.Config) error {
	t.Helper()
	l, err := tls.Listen("tcp", "127.0.0.1:0", srv)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		b := make([]byte, 1)
		if _, err := io.ReadFull(c, b); err == nil {
			c.Write(b)
		}
	}()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", l.Addr().String(), cli)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte{1}); err != nil {
		return err
	}
	_, err = io.ReadFull(c, make([]byte, 1))
	return err
}

func TestClusterMutualTLS(t *testing.T) {
	a, other := gen(t, "127.0.0.1", "node2.example"), gen(t, "127.0.0.1")
	n1 := cluster(t, a, "127.0.0.1")
	if err := talk(t, n1, n1); err != nil {
		t.Fatalf("same cluster: %v", err)
	}
	if err := talk(t, n1, cluster(t, a, "node2.example")); err != nil {
		t.Fatalf("another node of the cluster: %v", err)
	}
	noCert := &tls.Config{RootCAs: n1.RootCAs}
	if talk(t, n1, noCert) == nil {
		t.Fatal("a client without a certificate was accepted")
	}
	foreign := cluster(t, other, "127.0.0.1")
	foreign.RootCAs = n1.RootCAs // it trusts us; we must not trust it
	if talk(t, n1, foreign) == nil {
		t.Fatal("a certificate from another CA was accepted")
	}
	if talk(t, cluster(t, a, "node2.example"), n1) == nil {
		t.Fatal("a certificate for another host was accepted")
	}
	if _, err := Cluster(other+"/ca.crt", a+"/127.0.0.1.crt", a+"/127.0.0.1.key"); err == nil {
		t.Fatal("a certificate that does not match the CA must fail at start-up")
	}
}

func TestGenerateRefuses(t *testing.T) {
	dir := gen(t, "h1")
	if GenerateCluster(dir, []string{"h2"}) == nil {
		t.Fatal("overwrote an existing CA")
	}
	for _, h := range []string{"", "ca", "h:7000", "../x"} {
		if GenerateCluster(t.TempDir(), []string{h}) == nil {
			t.Errorf("host %q accepted", h)
		}
	}
	if st, _ := os.Stat(dir + "/h1.key"); st.Mode().Perm() != 0o600 {
		t.Errorf("key mode %v", st.Mode())
	}
}

func TestReload(t *testing.T) {
	a, b := gen(t, "127.0.0.1"), gen(t, "127.0.0.1")
	dir := t.TempDir()
	put := func(from string) {
		for _, e := range []string{".crt", ".key"} {
			c, err := os.ReadFile(from + "/127.0.0.1" + e)
			if err != nil {
				t.Fatal(err)
			}
			os.WriteFile(dir+"/s"+e, c, 0o600)
		}
	}
	put(a)
	k, err := LoadKeyPair(dir+"/s.crt", dir+"/s.key")
	if err != nil {
		t.Fatal(err)
	}
	trust := func(d string) *tls.Config {
		c := cluster(t, d, "127.0.0.1")
		return &tls.Config{RootCAs: c.RootCAs}
	}
	if err := talk(t, k.ServerConfig(), trust(a)); err != nil {
		t.Fatal(err)
	}
	put(b)
	k.nextCheck = time.Time{}
	if err := talk(t, k.ServerConfig(), trust(b)); err != nil {
		t.Fatalf("renewed certificate not used: %v", err)
	}
	os.WriteFile(dir+"/s.crt", []byte("broken"), 0o600)
	k.nextCheck = time.Time{}
	if err := talk(t, k.ServerConfig(), trust(b)); err != nil {
		t.Fatalf("a broken file must keep the old certificate: %v", err)
	}
}
