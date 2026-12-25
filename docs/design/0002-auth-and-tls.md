# Design 0002 — Authentication and TLS

| | |
|---|---|
| Status | **Approved** 2026-12-25, token file on each node |
| Date | 2026-12-25 |
| Scope | `graphdb-ui` server, cluster traffic, console, Go SDK, operator |
| Not affected | The embedded library: `graphdb.Open` has no network surface |

## 1. Problem

| # | Open today | Consequence |
|---|---|---|
| A1 | Every HTTP route | Anyone who reaches the port reads and changes all data |
| A2 | `/api/write`, `/api/cluster/join`, `DELETE /api/cluster/members/{id}` | Anyone can add or remove cluster nodes |
| A3 | The Raft port (and gRPC in the deprecated WAL mode) | Anyone can speak Raft to a node, so HTTP authentication alone does not protect a cluster |
| A4 | `Access-Control-Allow-Origin: *`, and the body is parsed whatever its content type | A web page on another origin can write to and read from a GoraphDB on the visitor's own machine, unless the browser blocks local network access. Reproduced on 2026-12-24 with a foreign `Origin` and a `text/plain` body |
| A5 | The default address `:7474` listens on every interface | A1–A4 apply to the local network by default |

## 2. Goals and non-goals

**Goals:** safe by default; simple enough for one person to set up; works for
standalone, Raft clusters and Kubernetes Secrets; no new dependency.

**Not now:** user accounts and passwords, single sign-on, per-label or per-user
permissions, encryption of the database file, a full query audit log.

## 3. Approaches

| | Approach | For | Against |
|---|---|---|---|
| **A** | **Token file, read by each node (proposed)** | No bootstrap problem, fits Kubernetes Secrets, nothing secret in the database or its snapshots | The operator of a cluster copies the file to each node |
| B | Tokens in the database, replicated by Raft, managed over the API | One change reaches all nodes | Needs a first-admin bootstrap, a new log operation older nodes do not know, and puts credentials in every snapshot |
| C | External identity provider (OIDC) | Fits large companies | Another service to run; too heavy for a single small server |

A does not block B or C later: they would be another source for the same check.

## 4. Tokens and roles

`-auth-file tokens.json` holds names, roles and SHA-256 hashes, never tokens:

    {"tokens": [{"name": "my-app", "role": "write", "sha256": "…"}]}

`graphdb-ui -new-token my-app:write` prints a new token once, with the entry to
add. Tokens are 32 random bytes, which is why a plain SHA-256 is enough: there
is no weak password to guess. Only hashes are looked up, never the token itself. The file is reloaded
when it changes, so revoking a token needs no restart. An invalid file stops
the start; an invalid *reload* keeps the old tokens and logs an error.

Clients send `Authorization: Bearer <token>`.

| Role | May do |
|---|---|
| `read` | Read queries, nodes, edges, statistics, metrics, cluster status |
| `write` | `read`, plus change data, indexes and constraints |
| `admin` | `write`, plus cluster membership, snapshots, and slow queries (they contain query text) |

- **Default deny.** Each route is registered with its role. A route without one
  is refused, and a test fails.
- **Cypher is checked in the engine, not by looking at the text.** The request
  context carries "read only" and `runParsed` refuses a write. That covers
  plain, batch, prepared and streamed queries the same way.
- **Without a token:** only `GET /api/health` and the console's static files.
- 401 for a missing or unknown token, 403 for too low a role. Refusals are
  logged with the token's name, never the token.

## 5. TLS for clients

`-tls-cert` and `-tls-key` switch the HTTP port to TLS 1.2 or newer. Renewed
files are picked up without a restart. `-tls-ca` adds a private CA to those
this node trusts when it calls other nodes.

## 6. Between nodes

- **Raft (and gRPC):** mutual TLS with a CA used only for this cluster:
  `-cluster-ca`, `-cluster-cert`, `-cluster-key`. A connection without a
  certificate from that CA is dropped before any Raft message is read. The
  Raft library supports this through its `StreamLayer`.
- **HTTP between nodes:** a shared secret, `-cluster-token-file`, gives the
  internal role `node`, the only one that may call `/api/write`. A follower
  checks the client's role *before* forwarding. Requests that are proxied
  whole keep the client's own token, and the leader checks it again.
- `graphdb-ui -new-cluster-certs dir -hosts a,b,c` writes the CA and one
  certificate per node, so no OpenSSL knowledge is needed.

Turning this on in a running cluster needs a full stop and start: nodes with
and without TLS cannot talk to each other.

## 7. Safe defaults (breaking change)

- The default address becomes `127.0.0.1:7474`.
- Without `-auth-file`, the server **refuses to start** on any address other
  than loopback, unless `-auth off` is given. The error says how to fix it.
- The same applies to a Raft or gRPC address without cluster certificates
  (`-cluster-tls off` allows it on its own, for private networks).
- Without tokens, a loopback server only answers requests addressed to
  `localhost` or an IP address, which stops DNS rebinding.
- With authentication but no TLS on a public address, it starts with a warning,
  because TLS often ends at a proxy in front.
- Requests from another web origin are refused unless listed in
  `-cors-origins`. The console is unaffected: it has the same origin.

Existing public deployments, the Docker image and the operator therefore need
either tokens or `-auth off` when they upgrade.

## 8. Clients

- **Console:** asks for a token after a 401 and keeps it for the browser tab only.
- **Go SDK:** `WithBearerToken` exists; add `ErrUnauthorized` and `ErrForbidden`.
- **Benchmarks:** a `-token` flag.
- **Operator:** mounts tokens and certificates from Secrets. Until that part is
  done it passes `-auth off`, so it behaves as it does today.

## 9. Build order

Each step has failing tests first and leaves `main` usable.

1. Origin check (A4). Independent of the rest and worth releasing at once.
2. Tokens, roles, read-only enforcement in the engine.
3. HTTPS and certificate reload.
4. Raft and gRPC mutual TLS, node secret, join.
5. Safe defaults, Docker image, console, SDK, benchmark flag, docs.
6. Operator.

**Accepted when:** a table test calls every route with no token, a wrong token
and each role; a read token cannot write through any Cypher entry point,
including through a follower; a real 3-node TLS cluster survives `kill -9` of
its leader; a node with a certificate from another CA cannot connect; point-read
throughput with a token stays within 3% of today's.
