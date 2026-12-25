// Package tlsutil loads, reloads and generates the certificates of a
// GoraphDB node (design 0002).
package tlsutil

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// KeyPair is a certificate and key that are read again when their files
// change. While the files are invalid the previous pair stays in use.
type KeyPair struct {
	certFile, keyFile string

	mu        sync.Mutex
	certPEM   []byte
	keyPEM    []byte
	cert      *tls.Certificate
	nextCheck time.Time
	lastErr   string
}

const reloadInterval = time.Second

// LoadKeyPair reads a certificate and its key.
func LoadKeyPair(certFile, keyFile string) (*KeyPair, error) {
	k := &KeyPair{certFile: certFile, keyFile: keyFile}
	if err := k.load(); err != nil {
		return nil, err
	}
	k.nextCheck = time.Now().Add(reloadInterval)
	return k, nil
}

func (k *KeyPair) load() error {
	c, err := os.ReadFile(k.certFile)
	if err != nil {
		return err
	}
	key, err := os.ReadFile(k.keyFile)
	if err != nil {
		return err
	}
	if k.cert != nil && bytes.Equal(c, k.certPEM) && bytes.Equal(key, k.keyPEM) {
		return nil
	}
	pair, err := tls.X509KeyPair(c, key)
	if err != nil {
		return fmt.Errorf("%s, %s: %w", k.certFile, k.keyFile, err)
	}
	if k.cert != nil {
		slog.Info("certificate reloaded", "path", k.certFile)
	}
	k.certPEM, k.keyPEM, k.cert = c, key, &pair
	return nil
}

func (k *KeyPair) get() *tls.Certificate {
	k.mu.Lock()
	defer k.mu.Unlock()
	if now := time.Now(); now.After(k.nextCheck) {
		k.nextCheck = now.Add(reloadInterval)
		if err := k.load(); err == nil {
			k.lastErr = ""
		} else if err.Error() != k.lastErr {
			k.lastErr = err.Error()
			slog.Error("certificate not reloaded; the previous one stays in use", "error", err)
		}
	}
	return k.cert
}

// ServerConfig is the TLS configuration of the HTTP port.
func (k *KeyPair) ServerConfig() *tls.Config {
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		NextProtos:     []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return k.get(), nil },
	}
}

func readPool(pool *x509.CertPool, file string) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if !pool.AppendCertsFromPEM(b) {
		return fmt.Errorf("%s holds no PEM certificate", file)
	}
	return nil
}

// Cluster is the mutual TLS configuration between nodes: both sides must
// present a certificate signed by the cluster's CA.
func Cluster(caFile, certFile, keyFile string) (*tls.Config, error) {
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, errors.New("cluster TLS needs a CA, a certificate and a key")
	}
	pair, err := LoadKeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if err := readPool(pool, caFile); err != nil {
		return nil, err
	}
	// Fail at start-up instead of at the first connection.
	leaf, err := x509.ParseCertificate(pair.cert.Certificate[0])
	if err != nil {
		return nil, err
	}
	inter := x509.NewCertPool()
	for _, der := range pair.cert.Certificate[1:] {
		if c, err := x509.ParseCertificate(der); err == nil {
			inter.AddCert(c)
		}
	}
	for _, use := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, Intermediates: inter, KeyUsages: []x509.ExtKeyUsage{use}}); err != nil {
			return nil, fmt.Errorf("%s is not usable with the CA %s: %w", certFile, caFile, err)
		}
	}
	return &tls.Config{
		MinVersion:           tls.VersionTLS12,
		ClientAuth:           tls.RequireAndVerifyClientCert,
		ClientCAs:            pool,
		RootCAs:              pool,
		GetCertificate:       func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return pair.get(), nil },
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return pair.get(), nil },
	}, nil
}

// Transport returns an HTTP transport that trusts the system's CAs and, if
// given, the ones in caFile.
func Transport(caFile string) (*http.Transport, error) {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 32
	if caFile == "" {
		return t, nil
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	if err := readPool(pool, caFile); err != nil {
		return nil, err
	}
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
	return t, nil
}

// ---------------------------------------------------------------------------
// Certificate generation
// ---------------------------------------------------------------------------

// GenerateCluster writes a new CA and one certificate per host (DNS name or
// IP address) to dir. It never overwrites a file. Certificates are valid for
// ten years: a private CA has nobody who would renew them.
func GenerateCluster(dir string, hosts []string) error {
	if len(hosts) == 0 {
		return errors.New("no hosts given")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	names := []string{"ca"}
	for _, h := range hosts {
		if h == "" || h == "ca" || strings.ContainsAny(h, `/\ `) || (strings.Contains(h, ":") && net.ParseIP(h) == nil) {
			return fmt.Errorf("invalid host %q (want a DNS name or an IP address, without a port)", h)
		}
		names = append(names, fileName(h))
	}
	for _, n := range names {
		for _, ext := range []string{".crt", ".key"} {
			if _, err := os.Lstat(filepath.Join(dir, n+ext)); err == nil {
				return fmt.Errorf("%s exists already", filepath.Join(dir, n+ext))
			}
		}
	}

	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	ca := &x509.Certificate{
		Subject:               pkix.Name{CommonName: "GoraphDB cluster CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	if err := writeCert(dir, "ca", ca, ca, caKey, caKey); err != nil {
		return err
	}
	for _, h := range hosts {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return err
		}
		c := &x509.Certificate{
			Subject:     pkix.Name{CommonName: h},
			NotBefore:   now.Add(-time.Hour),
			NotAfter:    now.AddDate(10, 0, 0),
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		if ip := net.ParseIP(h); ip != nil {
			c.IPAddresses = []net.IP{ip}
		} else {
			c.DNSNames = []string{h}
		}
		if err := writeCert(dir, fileName(h), c, ca, key, caKey); err != nil {
			return err
		}
	}
	return nil
}

// fileName turns a host into a file name (IPv6 addresses contain colons, and
// wildcard names a star).
func fileName(host string) string {
	return strings.NewReplacer(":", "_", "*", "_wildcard").Replace(host)
}

func writeCert(dir, name string, cert, parent *x509.Certificate, key, parentKey *ecdsa.PrivateKey) error {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return err
	}
	cert.SerialNumber = serial
	der, err := x509.CreateCertificate(rand.Reader, cert, parent, &key.PublicKey, parentKey)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	write := func(file, typ string, b []byte, mode os.FileMode) error {
		f, err := os.OpenFile(filepath.Join(dir, file), os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if err != nil {
			return err
		}
		if err := pem.Encode(f, &pem.Block{Type: typ, Bytes: b}); err != nil {
			f.Close()
			return err
		}
		return f.Close()
	}
	if err := write(name+".key", "PRIVATE KEY", keyDER, 0o600); err != nil {
		return err
	}
	return write(name+".crt", "CERTIFICATE", der, 0o644)
}
