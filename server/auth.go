package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// Authentication and authorization (design 0002)
// ---------------------------------------------------------------------------

// Role is what a token may do. Each role includes the ones before it.
type Role int

const (
	// RolePublic marks routes that need no token.
	RolePublic Role = iota
	RoleRead
	RoleWrite
	RoleAdmin
	// roleNode is the role of the cluster's own nodes. It cannot be given to
	// a token in the token file.
	roleNode
)

func (r Role) String() string {
	switch r {
	case RolePublic:
		return "public"
	case RoleRead:
		return "read"
	case RoleWrite:
		return "write"
	case RoleAdmin:
		return "admin"
	case roleNode:
		return "node"
	}
	return "unknown"
}

// ParseRole parses the role of a token: read, write or admin.
func ParseRole(s string) (Role, error) {
	switch s {
	case "read":
		return RoleRead, nil
	case "write":
		return RoleWrite, nil
	case "admin":
		return RoleAdmin, nil
	}
	return 0, fmt.Errorf("unknown role %q (want read, write or admin)", s)
}

// Principal is who sent a request.
type Principal struct {
	Name string
	Role Role
}

// Authenticator turns a bearer token into a principal.
type Authenticator interface {
	Authenticate(token string) (Principal, bool)
}

type principalKey struct{}

// PrincipalFrom returns who sent the request, if authentication is on.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// ---------------------------------------------------------------------------
// Token file
// ---------------------------------------------------------------------------

type tokenEntry struct {
	Name   string `json:"name"`
	Role   string `json:"role"`
	SHA256 string `json:"sha256"`
}

// TokenFile authenticates against a JSON file that holds token hashes:
//
//	{"tokens": [{"name": "my-app", "role": "write", "sha256": "..."}]}
//
// Changes are picked up within a second. If a changed file is invalid, the
// tokens read before stay in force and the problem is logged.
type TokenFile struct {
	path      string
	tokens    atomic.Pointer[map[[sha256.Size]byte]Principal]
	nextCheck atomic.Int64 // unix nanoseconds

	mu      sync.Mutex
	content []byte
	lastErr string
}

const reloadInterval = time.Second

// OpenTokenFile reads a token file. An invalid file is an error.
func OpenTokenFile(path string) (*TokenFile, error) {
	f := &TokenFile{path: path}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("token file: %w", err)
	}
	m, err := parseTokens(b)
	if err != nil {
		return nil, fmt.Errorf("token file %s: %w", path, err)
	}
	f.content = b
	f.tokens.Store(&m)
	f.nextCheck.Store(time.Now().Add(reloadInterval).UnixNano())
	return f, nil
}

// Len returns the number of tokens.
func (f *TokenFile) Len() int { return len(*f.tokens.Load()) }

func parseTokens(b []byte) (map[[sha256.Size]byte]Principal, error) {
	var doc struct {
		Tokens *[]tokenEntry `json:"tokens"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if doc.Tokens == nil {
		return nil, errors.New(`missing "tokens"`)
	}
	out := make(map[[sha256.Size]byte]Principal, len(*doc.Tokens))
	names := map[string]bool{}
	for i, t := range *doc.Tokens {
		if t.Name == "" {
			return nil, fmt.Errorf("token %d has no name", i+1)
		}
		if names[t.Name] {
			return nil, fmt.Errorf("two tokens are named %q", t.Name)
		}
		names[t.Name] = true
		role, err := ParseRole(t.Role)
		if err != nil {
			return nil, fmt.Errorf("token %q: %w", t.Name, err)
		}
		raw, err := hex.DecodeString(t.SHA256)
		if err != nil || len(raw) != sha256.Size {
			return nil, fmt.Errorf("token %q: sha256 must be 64 hex digits", t.Name)
		}
		key := [sha256.Size]byte(raw)
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("token %q has the same hash as another token", t.Name)
		}
		out[key] = Principal{Name: t.Name, Role: role}
	}
	return out, nil
}

// Authenticate implements Authenticator. Only the token's hash is compared,
// so lookup time says nothing useful about valid tokens.
func (f *TokenFile) Authenticate(token string) (Principal, bool) {
	now := time.Now().UnixNano()
	if next := f.nextCheck.Load(); now >= next && f.nextCheck.CompareAndSwap(next, now+int64(reloadInterval)) {
		f.reload()
	}
	p, ok := (*f.tokens.Load())[sha256.Sum256([]byte(token))]
	return p, ok
}

func (f *TokenFile) reload() {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := os.ReadFile(f.path)
	if err == nil && bytes.Equal(b, f.content) {
		f.lastErr = ""
		return
	}
	var m map[[sha256.Size]byte]Principal
	if err == nil {
		m, err = parseTokens(b)
	}
	if err != nil {
		if msg := err.Error(); msg != f.lastErr {
			f.lastErr = msg
			slog.Error("token file not reloaded; the previous tokens stay valid", "path", f.path, "error", err)
		}
		return
	}
	f.content, f.lastErr = b, ""
	f.tokens.Store(&m)
	slog.Info("token file reloaded", "path", f.path, "tokens", len(m))
}

// NewToken creates a random token and the token file entry (JSON) for it.
func NewToken(name string, role Role) (token, entry string, err error) {
	if name == "" {
		return "", "", errors.New("a token needs a name")
	}
	if role < RoleRead || role > RoleAdmin {
		return "", "", fmt.Errorf("role %s cannot be given to a token", role)
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", "", err
	}
	token = "gdb_" + base64.RawURLEncoding.EncodeToString(b)
	sum := sha256.Sum256([]byte(token))
	e, err := json.Marshal(tokenEntry{Name: name, Role: role.String(), SHA256: hex.EncodeToString(sum[:])})
	return token, string(e), err
}

// ---------------------------------------------------------------------------
// Server integration
// ---------------------------------------------------------------------------

// SetAuth turns authentication on: every request needs a bearer token, except
// for the health check and the console's static files.
func (s *Server) SetAuth(a Authenticator) { s.auth = a }

// SetPeer configures requests between cluster nodes: the shared secret nodes
// present to each other ("" = none) and the transport for calls to other
// nodes (nil = default).
func (s *Server) SetPeer(nodeToken string, transport http.RoundTripper) {
	s.nodeToken = nodeToken
	if transport != nil {
		s.peerTransport = transport
	}
}

// SetAllowedOrigins lists the web origins (scheme://host[:port]) that may use
// the API from a browser. "*" allows all. The server's own origin always may.
func (s *Server) SetAllowedOrigins(origins []string) error {
	for _, o := range origins {
		if o == "*" {
			continue
		}
		u, err := url.Parse(o)
		if err != nil || u.Scheme == "" || u.Host == "" || strings.TrimSuffix(o, "/") != u.Scheme+"://"+u.Host {
			return fmt.Errorf("invalid origin %q (want scheme://host[:port])", o)
		}
	}
	s.allowedOrigins = nil
	for _, o := range origins {
		s.allowedOrigins = append(s.allowedOrigins, strings.ToLower(strings.TrimSuffix(o, "/")))
	}
	return nil
}

// SetLocalOnly refuses requests whose Host is a name other than localhost.
// For a server without authentication on a loopback address this stops web
// pages that point their own domain name at 127.0.0.1 (DNS rebinding).
func (s *Server) SetLocalOnly(on bool) { s.localOnly = on }

// originAllowed reports whether a request that carries an Origin header may
// use the API. Browsers do not let a page forge Origin or Sec-Fetch-Site.
func (s *Server) originAllowed(r *http.Request, origin string) bool {
	if r.Header.Get("Sec-Fetch-Site") == "same-origin" {
		return true
	}
	if u, err := url.Parse(origin); err == nil && u.Host != "" && strings.EqualFold(u.Host, r.Host) {
		return true
	}
	return slices.Contains(s.allowedOrigins, "*") || slices.Contains(s.allowedOrigins, strings.ToLower(origin))
}

func localHost(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	return host == "" || strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil
}

func bearerToken(r *http.Request) string {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if len(h) > len(prefix) && strings.EqualFold(h[:len(prefix)], prefix) {
		return h[len(prefix):]
	}
	return ""
}

// authenticate finds out who sent the request.
func (s *Server) authenticate(r *http.Request) (Principal, bool) {
	token := bearerToken(r)
	if token == "" {
		return Principal{}, false
	}
	if s.nodeToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.nodeToken)) == 1 {
		return Principal{Name: "cluster-node", Role: roleNode}, true
	}
	return s.auth.Authenticate(token)
}

// authorize checks the request's token against the route. It returns false
// if it already answered the request.
func (s *Server) authorize(w http.ResponseWriter, r *http.Request, rt *route) (*http.Request, bool) {
	trace := traceID(r.Header.Get("Traceparent"))
	if s.auth == nil || rt.role == RolePublic {
		if trace != "" {
			r = r.WithContext(graphdb.WithCaller(r.Context(), graphdb.Caller{TraceID: trace}))
		}
		return r, true
	}
	p, ok := s.authenticate(r)
	if !ok {
		s.authRefused.Add(1)
		slog.Warn("request refused: no valid token", "method", r.Method, "path", r.URL.Path, "remote", r.RemoteAddr)
		w.Header().Set("WWW-Authenticate", `Bearer realm="goraphdb"`)
		writeError(w, http.StatusUnauthorized, "a valid token is required (Authorization: Bearer <token>)")
		return r, false
	}
	if p.Role < rt.role {
		s.authRefused.Add(1)
		slog.Warn("request refused: role too low", "token", p.Name, "role", p.Role.String(), "need", rt.role.String(), "method", r.Method, "path", r.URL.Path)
		writeError(w, http.StatusForbidden, fmt.Sprintf("this needs the %s role; the token has %s", rt.role, p.Role))
		return r, false
	}
	ctx := context.WithValue(r.Context(), principalKey{}, p)
	ctx = graphdb.WithCaller(ctx, graphdb.Caller{Name: p.Name, TraceID: trace})
	if p.Role < RoleWrite {
		// The engine refuses writes, however they are sent.
		ctx = graphdb.WithReadOnly(ctx)
	}
	return r.WithContext(ctx), true
}

// handleWhoAmI tells the console what the token may do.
func (s *Server) handleWhoAmI(w http.ResponseWriter, r *http.Request) {
	p, ok := PrincipalFrom(r.Context())
	if !ok {
		writeJSON(w, 200, map[string]any{"auth": false, "role": RoleAdmin.String()})
		return
	}
	writeJSON(w, 200, map[string]any{"auth": true, "name": p.Name, "role": p.Role.String()})
}
