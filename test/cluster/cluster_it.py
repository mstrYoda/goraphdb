#!/usr/bin/env python3
"""3-node goraphdb cluster integration test: replication, follower cache
freshness, deletes, concurrent updates (WAL order == commit order), follower
restart, leader failover (no ID reuse, data intact) and old-leader rejoin.

Normally started via test/cluster/run.sh, which brings up compose project
"gdbit" (compose.yml next to this file) before running this script.
Exit code 0 = all checks passed.
"""
import json, os, subprocess, sys, threading, time, urllib.request, urllib.error

NODES = {"node1": 17474, "node2": 17475, "node3": 17476}
PROJECT = "gdbit"
MODE = os.environ.get("MODE", "wal")
failures = []


def req(port, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(f"http://localhost:{port}{path}", data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=5) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")
    except Exception as e:  # connection refused etc.
        return 0, {"error": str(e)}


def check(cond, msg):
    print(("  PASS " if cond else "  FAIL ") + msg)
    if not cond:
        failures.append(msg)


def leader(alive):
    for _ in range(60):
        for n in alive:
            st, c = req(NODES[n], "GET", "/api/cluster")
            if st == 200 and c.get("role") == "leader" and c.get("db_role") == "leader":
                return n
        time.sleep(0.5)
    raise SystemExit("no leader elected")


def wait_until(fn, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.25)
    return False


def get_props(n, nid):
    st, body = req(NODES[n], "GET", f"/api/nodes/{nid}")
    return body.get("props") if st == 200 else None


def docker(*args):
    subprocess.run(["docker", *args], check=True, capture_output=True)


def compose(*args):
    subprocess.run(["docker", "compose", "-p", PROJECT, "-f", os.environ["COMPOSE_FILE_PATH"], *args],
                   check=True, capture_output=True)


def converged(nodes):
    sums = [req(NODES[n], "GET", "/api/cluster/checksum") for n in nodes]
    if any(st != 200 for st, _ in sums):
        return False
    return len({(b["applied_index"], b["checksum"]) for _, b in sums}) == 1


alive = list(NODES)
L = leader(alive)
followers = [n for n in alive if n != L]
print(f"leader={L} followers={followers}")

# --- 1. writes on leader ---------------------------------------------------
print("[1] replicate writes")
expected = {}
for i in range(20):
    st, b = req(NODES[L], "POST", "/api/nodes", {"props": {"name": f"n{i}", "v": 0}})
    assert st == 201, b
    expected[b["id"]] = {"name": f"n{i}", "v": 0}
ids = sorted(expected)
for a, b in zip(ids, ids[1:]):
    req(NODES[L], "POST", "/api/edges", {"from": a, "to": b, "label": "NEXT"})

ok = all(wait_until(lambda f=f: all(get_props(f, i) == p for i, p in expected.items())) for f in followers)
check(ok, "all 20 nodes replicated to both followers")

# --- 2. update after the follower cached the node -------------------------
print("[2] follower cache freshness")
target = ids[0]
for f in followers:
    get_props(f, target)  # warm cache
req(NODES[L], "PUT", f"/api/nodes/{target}", {"props": {"v": 42}})
expected[target]["v"] = 42
for f in followers:
    check(wait_until(lambda f=f: (get_props(f, target) or {}).get("v") == 42),
          f"{f} sees updated v=42 for cached node {target}")

# --- 3. delete after caching ----------------------------------------------
print("[3] follower sees delete")
victim = ids[-1]
for f in followers:
    get_props(f, victim)
st, _ = req(NODES[L], "DELETE", f"/api/nodes/{victim}")
assert st in (200, 204), st
del expected[victim]
for f in followers:
    check(wait_until(lambda f=f: get_props(f, victim) is None),
          f"{f} no longer returns deleted node {victim}")

# --- 3b. concurrent updates to the same nodes --------------------------------
print("[3b] concurrent updates converge")
hot = ids[1:4]
def hammer(w):
    for i in range(30):
        req(NODES[L], "PUT", f"/api/nodes/{hot[(w + i) % len(hot)]}", {"props": {"v": w * 1000 + i}})
threads = [threading.Thread(target=hammer, args=(w,)) for w in range(8)]
[t.start() for t in threads]
[t.join() for t in threads]
for h in hot:
    expected[h] = get_props(L, h)
for f in followers:
    check(wait_until(lambda f=f: all(get_props(f, h) == expected[h] for h in hot)),
          f"{f} converged with leader on concurrently-updated nodes {hot}")

# --- 3c. plain follower restart after deletes ------------------------------
restarted = followers[0]
print(f"[3c] restart follower {restarted} (leader unchanged)")
docker("restart", f"{PROJECT}-{restarted}-1")
check(wait_until(lambda: req(NODES[restarted], "GET", "/api/cluster")[1].get("leader_id") == L, 30),
      f"{restarted} back and following {L}")
st, b = req(NODES[L], "POST", "/api/nodes", {"props": {"name": "after-follower-restart"}})
expected[b["id"]] = {"name": "after-follower-restart"}
check(wait_until(lambda: get_props(restarted, b["id"]) == expected[b["id"]], 20),
      f"{restarted} still replicating after restart (got new node {b['id']})")
check(all(get_props(restarted, i) == p for i, p in expected.items()),
      f"{restarted} data intact after restart")

# --- 4. failover -------------------------------------------------------------
print(f"[4] kill leader {L} and fail over")
docker("kill", f"{PROJECT}-{L}-1")
old_leader = L
alive = [n for n in NODES if n != old_leader]
L = leader(alive)
other = [n for n in alive if n != L][0]
print(f"  new leader={L}")

new_ids = []
for i in range(10):
    st, b = req(NODES[L], "POST", "/api/nodes", {"props": {"name": f"post-failover-{i}"}})
    if st == 201:
        new_ids.append(b["id"])
        expected[b["id"]] = {"name": f"post-failover-{i}"}

check(len(new_ids) == 10, f"new leader accepted all 10 writes ({len(new_ids)}/10)")
clash = sorted(set(new_ids) & set(ids))
check(not clash, f"new leader allocated fresh IDs (clashes with pre-failover IDs: {clash})")
bad = {i: get_props(L, i) for i, p in expected.items() if i in ids and get_props(L, i) != p}
check(not bad, f"pre-failover data intact on new leader (corrupted: {bad})")
check(wait_until(lambda: all(get_props(other, i) == p for i, p in expected.items())),
      f"remaining follower {other} converged with new leader")

# --- 5. old leader rejoins -------------------------------------------------
print(f"[5] restart old leader {old_leader}")
docker("start", f"{PROJECT}-{old_leader}-1")
check(wait_until(lambda: req(NODES[old_leader], "GET", "/api/cluster")[1].get("db_role") == "follower", 40),
      f"{old_leader} rejoined as follower")
conv = wait_until(lambda: all(get_props(old_leader, i) == p for i, p in expected.items()), 30)
diff = {} if conv else {i: (p, get_props(old_leader, i)) for i, p in expected.items() if get_props(old_leader, i) != p}
check(conv, f"{old_leader} converged (has post-failover writes, pre-failover data intact) diff(expected, got)={diff}")

if MODE == "raft":
    # --- 6. acknowledged writes survive leader loss ------------------------
    alive = list(NODES)
    L = leader(alive)
    print(f"[6] kill leader {L} under concurrent writes (sent to all nodes)")
    acked, stop = {}, threading.Event()
    lock = threading.Lock()

    def writer(w):
        i = 0
        while not stop.is_set():
            n = alive[(w + i) % len(alive)]
            props = {"w": w, "i": i}
            st, b = req(NODES[n], "POST", "/api/nodes", {"props": props})
            if st == 201:
                with lock:
                    acked[b["id"]] = props
            i += 1

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(8)]
    [t.start() for t in threads]
    time.sleep(3)
    docker("kill", f"{PROJECT}-{L}-1")
    killed = L
    alive = [n for n in NODES if n != killed]
    L = leader(alive)
    time.sleep(3)
    stop.set()
    [t.join() for t in threads]
    lost = [i for i, p in acked.items() if get_props(L, i) != p]
    check(len(acked) > 0 and not lost,
          f"all {len(acked)} acknowledged writes present on new leader {L} (lost: {lost[:10]})")

    # --- 7. every replica converges to identical state ---------------------
    print(f"[7] restart {killed}; replicas converge (same applied index => same checksum)")
    docker("start", f"{PROJECT}-{killed}-1")

    check(wait_until(lambda: converged(NODES), 60), "all 3 nodes report identical applied index and checksum")
    for n in NODES:
        st, b = req(NODES[n], "GET", "/api/cluster/checksum")
        print(f"  {n}: {b}")

    # --- 8. an empty node joins and receives a snapshot --------------------
    print("[8] node4 joins empty (log compacted: must receive a snapshot)")
    st, m = req(NODES["node1"], "GET", "/api/cluster/members")
    check(st == 200 and len(m["members"]) == 3, f"3 members before join: {m}")
    compose("--profile", "join", "up", "-d", "node4")
    NODES["node4"] = 17477
    check(wait_until(lambda: req(NODES["node1"], "GET", "/api/cluster/members")[1].get("members") is not None
                     and len(req(NODES["node1"], "GET", "/api/cluster/members")[1]["members"]) == 4, 60),
          "node4 is a member")
    check(wait_until(lambda: converged(NODES), 60), "node4 has identical applied index and checksum")
    st, b = req(NODES["node4"], "GET", "/api/cluster/checksum")
    print(f"  node4: {b}")
    # Write through the new node (forwarded to the leader using the
    # replicated member addresses) and read it back read-your-writes.
    r = urllib.request.Request("http://localhost:17477/api/nodes", data=json.dumps({"props": {"via": "node4"}}).encode(),
                               method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=10) as resp:
        idx = resp.headers.get("X-Graphdb-Index")
        nid = json.loads(resp.read())["id"]
    check(idx is not None and int(idx) > 0, f"write via node4 returned X-Graphdb-Index={idx}")
    r = urllib.request.Request(f"http://localhost:17477/api/nodes/{nid}",
                               headers={"X-Graphdb-Read-Consistency": "read-your-writes", "X-Graphdb-Min-Index": idx})
    with urllib.request.urlopen(r, timeout=10) as resp:
        check(resp.status == 200, "read-your-writes read on node4")

    # An agent may talk to any node and sees at once what it stored through another.
    print("[8b] MCP through every node")

    def tool(n, name, **args):
        st, b = req(NODES[n], "POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                               "params": {"name": name, "arguments": args}})
        text = b.get("result", {}).get("content", [{}])[0].get("text", str(b))
        return st == 200 and not b["result"]["isError"], text

    for n in NODES:
        ok, text = tool(n, "remember", text=f"fact stored through {n}", about=["Cluster"])
        check(ok, f"remember through {n}: {text}")
        seen = [m for m in NODES if f"through {n}" not in tool(m, "recall", query=n, about="cluster")[1]]
        check(not seen, f"every node recalls it (missing on {seen})")

    # --- 9. a wiped follower recovers ---------------------------------------
    L = leader(list(NODES))
    victim = next(n for n in ["node1", "node2", "node3"] if n != L)
    print(f"[9] wipe follower {victim} (container recreated with empty data)")
    compose("rm", "-sf", victim)
    req(NODES[L], "POST", "/api/nodes", {"props": {"after": "wipe"}})
    compose("up", "-d", victim)
    check(wait_until(lambda: converged(NODES), 90), f"wiped {victim} rebuilt: identical checksum on all 4 nodes")

print()
if failures:
    print(f"FAILED: {len(failures)} check(s)")
    for f in failures:
        print("  -", f)
    sys.exit(1)
print("ALL CHECKS PASSED")
