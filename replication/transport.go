package replication

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/hashicorp/raft"
)

// raftStream is the Raft library's connection layer: TCP, or mutual TLS when
// a TLS configuration is given. With TLS, a peer without a certificate from
// the cluster's CA fails the handshake, which runs before the first Raft
// message is read.
type raftStream struct {
	net.Listener
	advertise net.Addr
	tls       *tls.Config
}

// raftAddr is an advertised address; it may be a DNS name.
type raftAddr string

func (raftAddr) Network() string  { return "tcp" }
func (a raftAddr) String() string { return string(a) }

func newRaftTransport(bind, advertise string, tc *tls.Config) (*raft.NetworkTransport, error) {
	host, _, err := net.SplitHostPort(advertise)
	if err != nil {
		return nil, fmt.Errorf("raft address %q: %w", advertise, err)
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		return nil, fmt.Errorf("other nodes cannot reach the raft address %q; set an advertise address", advertise)
	}
	l, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	s := &raftStream{Listener: l, advertise: raftAddr(advertise), tls: tc}
	if tc != nil {
		s.Listener = tls.NewListener(l, tc)
	}
	return raft.NewNetworkTransport(s, 3, 10*time.Second, os.Stderr), nil
}

func (s *raftStream) Addr() net.Addr { return s.advertise }

func (s *raftStream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	d := &net.Dialer{Timeout: timeout}
	if s.tls == nil {
		return d.Dial("tcp", string(address))
	}
	return tls.DialWithDialer(d, "tcp", string(address), s.tls)
}

var errClusterTLS = errors.New("cluster: ClusterTLS must require and verify client certificates")

func checkClusterTLS(tc *tls.Config) error {
	if tc != nil && (tc.ClientAuth != tls.RequireAndVerifyClientCert || tc.ClientCAs == nil || tc.RootCAs == nil) {
		return errClusterTLS
	}
	return nil
}
