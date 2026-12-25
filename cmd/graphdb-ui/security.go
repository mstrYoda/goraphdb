package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/mstrYoda/goraphdb/internal/tlsutil"
	"github.com/mstrYoda/goraphdb/server"
)

// securityFlags are the flags of design 0002 (authentication and TLS).
type securityFlags struct {
	auth, authFile, corsOrigins               string
	tlsCert, tlsKey, tlsCA                    string
	clusterCA, clusterCert, clusterKey        string
	clusterTLS, clusterTokenFile              string
	newToken, newClusterCerts, newClusterHost string
}

func (f *securityFlags) register() {
	flag.StringVar(&f.authFile, "auth-file", "", "Token file (JSON). Every request then needs a token; create one with -new-token")
	flag.StringVar(&f.auth, "auth", "", `"off" allows listening on a public address without -auth-file: anyone who can reach it can then read and change everything`)
	flag.StringVar(&f.corsOrigins, "cors-origins", "", `Comma-separated web origins that may call the API from a browser, e.g. https://app.example.com ("*" = all)`)
	flag.StringVar(&f.tlsCert, "tls-cert", "", "Certificate (PEM) of the HTTP port; turns HTTPS on. Renewed files are picked up without a restart")
	flag.StringVar(&f.tlsKey, "tls-key", "", "Key (PEM) for -tls-cert")
	flag.StringVar(&f.tlsCA, "tls-ca", "", "Additional CA (PEM) to trust when this node calls other nodes over HTTPS")
	flag.StringVar(&f.clusterCA, "cluster-ca", "", "CA (PEM) used only for this cluster. With -cluster-cert and -cluster-key, Raft and gRPC use mutual TLS")
	flag.StringVar(&f.clusterCert, "cluster-cert", "", "This node's certificate (PEM), signed by -cluster-ca")
	flag.StringVar(&f.clusterKey, "cluster-key", "", "Key (PEM) for -cluster-cert")
	flag.StringVar(&f.clusterTLS, "cluster-tls", "", `"off" allows a Raft or gRPC address that is not loopback without cluster certificates`)
	flag.StringVar(&f.clusterTokenFile, "cluster-token-file", "", "File with a secret that all nodes share; needed in a cluster with -auth-file")
	flag.StringVar(&f.newToken, "new-token", "", "Print a new token and its token file entry, and exit: name:role, with role read, write or admin")
	flag.StringVar(&f.newClusterCerts, "new-cluster-certs", "", "Write a new cluster CA and one certificate per -hosts entry to this directory, and exit")
	flag.StringVar(&f.newClusterHost, "hosts", "", "With -new-cluster-certs: comma-separated DNS names or IP addresses of the nodes, as used in their Raft addresses")
}

func (f *securityFlags) scheme() string {
	if f.tlsCert != "" {
		return "https"
	}
	return "http"
}

// runTool handles the flags that do something else than start a server.
func (f *securityFlags) runTool() bool {
	switch {
	case f.newToken != "":
		i := strings.LastIndex(f.newToken, ":")
		if i < 0 {
			log.Fatal("-new-token wants name:role, for example my-app:write")
		}
		role, err := server.ParseRole(f.newToken[i+1:])
		if err != nil {
			log.Fatalf("-new-token: %v", err)
		}
		token, entry, err := server.NewToken(f.newToken[:i], role)
		if err != nil {
			log.Fatalf("-new-token: %v", err)
		}
		fmt.Printf("Token (shown only now, keep it secret):\n  %s\n\nEntry for the \"tokens\" list of the -auth-file:\n  %s\n\nA file with only this token:\n  {\"tokens\": [%s]}\n", token, entry, entry)
		return true
	case f.newClusterCerts != "":
		var hosts []string
		for _, h := range strings.Split(f.newClusterHost, ",") {
			if h = strings.TrimSpace(h); h != "" {
				hosts = append(hosts, h)
			}
		}
		if err := tlsutil.GenerateCluster(f.newClusterCerts, hosts); err != nil {
			log.Fatalf("-new-cluster-certs: %v", err)
		}
		fmt.Printf("Wrote a CA and %d node certificate(s) to %s.\nGive each node ca.crt and its own .crt and .key. Keep ca.key offline: whoever has it can join the cluster.\n", len(hosts), f.newClusterCerts)
		return true
	}
	return false
}

// security is the checked configuration.
type security struct {
	tokens     *server.TokenFile
	nodeToken  string
	serverTLS  *tls.Config
	clusterTLS *tls.Config
	transport  http.RoundTripper
	origins    []string
	localOnly  bool
	summary    string
}

// load reads the files and refuses unsafe combinations. clusterAddrs are the
// Raft and gRPC listen addresses (nil when standalone).
func (f *securityFlags) load(addr string, clusterAddrs []string) (*security, error) {
	s := &security{}
	if f.auth != "" && f.auth != "off" {
		return nil, fmt.Errorf("invalid -auth %q (only \"off\"; to turn authentication on use -auth-file)", f.auth)
	}
	if f.clusterTLS != "" && f.clusterTLS != "off" {
		return nil, fmt.Errorf("invalid -cluster-tls %q (only \"off\"; to turn it on use -cluster-ca, -cluster-cert and -cluster-key)", f.clusterTLS)
	}
	if f.auth == "off" && f.authFile != "" {
		return nil, errors.New("-auth off and -auth-file contradict each other")
	}
	if (f.tlsCert == "") != (f.tlsKey == "") {
		return nil, errors.New("-tls-cert and -tls-key belong together")
	}
	public := !loopback(addr)
	if public && f.authFile == "" && f.auth != "off" {
		return nil, fmt.Errorf(`refusing to listen on %s without authentication: anyone who can reach it could read and change everything.
Choose one:
  - require tokens:     graphdb-ui -new-token my-app:admin   prints one and the file for -auth-file
  - stay local:         -addr 127.0.0.1:7474
  - accept the risk:    -auth off`, addr)
	}

	if f.authFile != "" {
		t, err := server.OpenTokenFile(f.authFile)
		if err != nil {
			return nil, err
		}
		if t.Len() == 0 {
			log.Printf("WARNING: %s holds no tokens, so nobody can use the API", f.authFile)
		}
		s.tokens = t
	}
	if f.tlsCert != "" {
		k, err := tlsutil.LoadKeyPair(f.tlsCert, f.tlsKey)
		if err != nil {
			return nil, fmt.Errorf("-tls-cert: %w", err)
		}
		s.serverTLS = k.ServerConfig()
	}
	t, err := tlsutil.Transport(f.tlsCA)
	if err != nil {
		return nil, fmt.Errorf("-tls-ca: %w", err)
	}
	s.transport = t

	if f.clusterCA != "" || f.clusterCert != "" || f.clusterKey != "" {
		if f.clusterTLS == "off" {
			return nil, errors.New("-cluster-tls off and cluster certificates contradict each other")
		}
		if s.clusterTLS, err = tlsutil.Cluster(f.clusterCA, f.clusterCert, f.clusterKey); err != nil {
			return nil, fmt.Errorf("cluster certificates: %w", err)
		}
	}
	if s.clusterTLS == nil && f.clusterTLS != "off" && f.auth != "off" {
		for _, a := range clusterAddrs {
			if a != "" && !loopback(a) {
				return nil, fmt.Errorf(`refusing to use the cluster address %s without TLS: anyone who can reach it could read and change everything.
Choose one:
  - create certificates:  graphdb-ui -new-cluster-certs ./certs -hosts node1,node2,node3
                          then -cluster-ca, -cluster-cert and -cluster-key
  - accept the risk:      -cluster-tls off`, a)
			}
		}
	}
	if f.clusterTokenFile != "" {
		b, err := os.ReadFile(f.clusterTokenFile)
		if err != nil {
			return nil, fmt.Errorf("-cluster-token-file: %w", err)
		}
		s.nodeToken = strings.TrimSpace(string(b))
		if len(s.nodeToken) < 32 || strings.ContainsAny(s.nodeToken, " \r\n\t") {
			return nil, errors.New("-cluster-token-file must hold one secret of at least 32 characters, for example from: openssl rand -hex 32")
		}
	} else if s.tokens != nil && len(clusterAddrs) > 0 {
		return nil, errors.New("a cluster with -auth-file also needs -cluster-token-file: a secret all nodes share, for example from: openssl rand -hex 32")
	}

	for _, o := range strings.Split(f.corsOrigins, ",") {
		if o = strings.TrimSpace(o); o != "" {
			s.origins = append(s.origins, o)
		}
	}
	s.localOnly = s.tokens == nil && f.auth != "off"

	switch {
	case s.tokens != nil && s.serverTLS != nil:
		s.summary = "tokens, HTTPS"
	case s.tokens != nil:
		s.summary = "tokens, no HTTPS"
		if public {
			log.Printf("WARNING: tokens are sent unencrypted on %s. Use -tls-cert, or a proxy in front that ends TLS", addr)
		}
	case public:
		s.summary = "NONE: anyone who can reach this address can read and change everything"
		log.Printf("WARNING: authentication is off on the public address %s", addr)
	default:
		s.summary = "no authentication (local connections only)"
	}
	if s.clusterTLS != nil {
		s.summary += ", cluster TLS"
	}
	return s, nil
}

func (s *security) apply(srv *server.Server) error {
	if s.tokens != nil {
		srv.SetAuth(s.tokens)
	}
	srv.SetPeer(s.nodeToken, s.transport)
	srv.SetLocalOnly(s.localOnly)
	return srv.SetAllowedOrigins(s.origins)
}

// loopback reports whether a listen address is only reachable from this
// machine.
func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
