package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

type mcpReply struct {
	ID     any            `json:"id"`
	Result map[string]any `json:"result"`
	Error  *struct {
		Code int            `json:"code"`
		Data map[string]any `json:"data"`
	} `json:"error"`
}

func mcpSend(t *testing.T, s *Server, token, body string, headers ...string) (int, mcpReply) {
	t.Helper()
	rec := do(s, "POST", "/mcp", token, body, headers...)
	var out mcpReply
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("answer is not JSON: %q", rec.Body)
		}
	}
	return rec.Code, out
}

// tool calls a tool and decodes its text, which is JSON unless it failed.
func tool(t *testing.T, s *Server, token, name string, args map[string]any) (out map[string]any, failure string) {
	t.Helper()
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": args}})
	code, r := mcpSend(t, s, token, string(b))
	if code != 200 || r.Error != nil {
		t.Fatalf("%s: HTTP %d, %+v", name, code, r.Error)
	}
	text := r.Result["content"].([]any)[0].(map[string]any)["text"].(string)
	if r.Result["isError"].(bool) {
		return nil, text
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("%s: %q", name, text)
	}
	return out, ""
}

func mustTool(t *testing.T, s *Server, name string, args map[string]any) map[string]any {
	t.Helper()
	out, failure := tool(t, s, "", name, args)
	if failure != "" {
		t.Fatalf("%s %v: %s", name, args, failure)
	}
	return out
}

func recalled(t *testing.T, s *Server, args map[string]any) []string {
	t.Helper()
	texts := []string{}
	for _, m := range mustTool(t, s, "recall", args)["memories"].([]any) {
		texts = append(texts, m.(map[string]any)["text"].(string))
	}
	return texts
}

const modernMeta = `"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}`

func TestMCP_ModernProtocol(t *testing.T) {
	s := New(newServerTestDB(t), "")
	h := func(method string, more ...string) []string {
		return append([]string{"MCP-Protocol-Version", "2026-07-28", "Mcp-Method", method}, more...)
	}

	code, r := mcpSend(t, s, "", `{"jsonrpc":"2.0","id":"a","method":"server/discover","params":{`+modernMeta+`}}`, h("server/discover")...)
	if code != 200 || r.ID != "a" || r.Result["resultType"] != "complete" || r.Result["ttlMs"] == nil ||
		r.Result["cacheScope"] != "private" || !strings.Contains(fmt.Sprint(r.Result["supportedVersions"]), "2026-07-28") ||
		r.Result["capabilities"].(map[string]any)["tools"] == nil {
		t.Errorf("discover: %d %+v", code, r)
	}
	code, r = mcpSend(t, s, "", `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{`+modernMeta+`}}`, h("tools/list")...)
	if code != 200 || len(r.Result["tools"].([]any)) != len(mcpTools) || r.Result["resultType"] != "complete" || r.Result["ttlMs"] == nil {
		t.Errorf("list: %d %+v", code, r)
	}
	call := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"recall","arguments":{},` + modernMeta + `}}`
	for _, name := range []string{"recall", "=?base64?cmVjYWxs?="} {
		code, r = mcpSend(t, s, "", call, h("tools/call", "Mcp-Name", name)...)
		if code != 200 || r.Result["isError"] != false || r.Result["resultType"] != "complete" || r.Result["ttlMs"] != nil {
			t.Errorf("call: %d %+v", code, r)
		}
	}

	for name, c := range map[string]struct {
		body    string
		headers []string
		status  int
		code    int
	}{
		"no Mcp-Name":        {call, h("tools/call"), 400, rpcHeaderMismatch},
		"other Mcp-Name":     {call, h("tools/call", "Mcp-Name", "write"), 400, rpcHeaderMismatch},
		"other Mcp-Method":   {call, h("tools/list", "Mcp-Name", "recall"), 400, rpcHeaderMismatch},
		"no version header":  {call, []string{"Mcp-Method", "tools/call", "Mcp-Name", "recall"}, 400, rpcHeaderMismatch},
		"no _meta":           {`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, h("tools/list"), 400, rpcInvalidParams},
		"no capabilities":    {`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}`, h("tools/list"), 400, rpcInvalidParams},
		"unknown version":    {strings.Replace(call, "2026-07-28", "2099-01-01", 1), h("tools/call", "Mcp-Name", "recall"), 400, rpcUnsupportedVersion},
		"unknown method":     {`{"jsonrpc":"2.0","id":1,"method":"nope","params":{` + modernMeta + `}}`, h("nope"), 404, rpcMethodNotFound},
		"removed initialize": {`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{` + modernMeta + `}}`, h("initialize"), 404, rpcMethodNotFound},
		"unknown tool":       {strings.Replace(call, `"recall"`, `"nope"`, 1), h("tools/call", "Mcp-Name", "nope"), 200, rpcInvalidParams},
		"not JSON":           {`{`, nil, 400, rpcParseError},
		"a batch":            {`[` + call + `]`, nil, 400, rpcInvalidRequest},
		"not JSON-RPC":       {`{"id":1,"method":"tools/list"}`, nil, 400, rpcInvalidRequest},
		"id is an object":    {`{"jsonrpc":"2.0","id":{},"method":"tools/list"}`, nil, 400, rpcInvalidRequest},
		"params is a list":   {`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":[1]}`, nil, 400, rpcInvalidParams},
	} {
		code, r := mcpSend(t, s, "", c.body, c.headers...)
		if code != c.status || r.Error == nil || r.Error.Code != c.code {
			t.Errorf("%s: HTTP %d %+v, want %d and %d", name, code, r.Error, c.status, c.code)
		}
	}
	if _, r := mcpSend(t, s, "", strings.Replace(call, "2026-07-28", "2099-01-01", 1)); r.Error == nil || r.Error.Data["requested"] != "2099-01-01" || r.Error.Data["supported"] == nil {
		t.Errorf("unsupported version: %+v", r.Error)
	}
}

func TestMCP_OlderProtocol(t *testing.T) {
	s := New(newServerTestDB(t), "")
	for asked, want := range map[string]string{"2025-06-18": "2025-06-18", "2025-11-25": "2025-11-25", "2024-11-05": "2025-11-25", "2026-07-28": "2025-11-25"} {
		_, r := mcpSend(t, s, "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"`+asked+`","capabilities":{}}}`)
		if r.Result["protocolVersion"] != want || r.Result["serverInfo"] == nil || r.Result["resultType"] != nil {
			t.Errorf("initialize %s: %+v", asked, r)
		}
	}
	if code, _ := mcpSend(t, s, "", `{"jsonrpc":"2.0","method":"notifications/initialized"}`, "MCP-Protocol-Version", "2025-11-25"); code != 202 {
		t.Errorf("notification: %d", code)
	}
	if code, r := mcpSend(t, s, "", `{"jsonrpc":"2.0","id":0,"method":"ping"}`, "MCP-Protocol-Version", "2025-11-25"); code != 200 || r.ID != 0.0 || r.Error != nil {
		t.Errorf("ping: %d %+v", code, r)
	}
	if code, r := mcpSend(t, s, "", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, "MCP-Protocol-Version", "2025-06-18"); code != 200 || r.Result["tools"] == nil || r.Result["ttlMs"] != nil {
		t.Errorf("list: %d %+v", code, r)
	}
	if code, _ := mcpSend(t, s, "", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, "MCP-Protocol-Version", "1999-01-01"); code != 400 {
		t.Errorf("unknown version header: %d", code)
	}
	for _, m := range []string{"GET", "DELETE"} {
		if rec := do(s, m, "/mcp", "", ""); rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "POST" {
			t.Errorf("%s: %d", m, rec.Code)
		}
	}
	if rec := do(s, "POST", "/mcp", "", strings.Repeat(" ", mcpBodyLimit+1)); rec.Code != 413 {
		t.Errorf("huge body: %d", rec.Code)
	}
	if rec := do(s, "POST", "/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, "Origin", "https://evil.example"); rec.Code != 403 {
		t.Errorf("foreign web page: %d", rec.Code)
	}
}

func TestMCP_ToolSchemas(t *testing.T) {
	for _, tl := range mcpTools {
		var sc struct {
			Type       string
			Properties map[string]map[string]any
			Required   []string
		}
		if err := json.Unmarshal(tl.InputSchema, &sc); err != nil || sc.Type != "object" {
			t.Errorf("%s: invalid schema: %v", tl.Name, err)
		}
		for _, r := range sc.Required {
			if sc.Properties[r] == nil {
				t.Errorf("%s: required %s is not described", tl.Name, r)
			}
		}
		if tl.role == RoleRead != tl.Annotations.ReadOnly || tl.Description == "" {
			t.Errorf("%s: role %s, annotations %+v", tl.Name, tl.role, tl.Annotations)
		}
	}
}

func TestMCP_Roles(t *testing.T) {
	s := authServer(t)
	list := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	if code := do(s, "POST", "/mcp", "", list).Code; code != 401 {
		t.Errorf("without a token: %d", code)
	}
	for token, want := range map[string]string{"r": "recall get_schema query", "w": "recall remember forget get_schema query write"} {
		_, r := mcpSend(t, s, token, list)
		var names []string
		for _, x := range r.Result["tools"].([]any) {
			names = append(names, x.(map[string]any)["name"].(string))
		}
		if strings.Join(names, " ") != want {
			t.Errorf("tools of %s: %v", token, names)
		}
	}
	before := s.db.NodeCount()
	for name, args := range map[string]map[string]any{
		"remember": {"text": "x"}, "forget": {"id": "x"}, "write": {"cypher": "CREATE (:X)"}, "query": {"cypher": "CREATE (:X)"},
	} {
		if _, failure := tool(t, s, "r", name, args); failure == "" {
			t.Errorf("a read token may use %s", name)
		}
	}
	if _, failure := tool(t, s, "w", "query", map[string]any{"cypher": "CREATE (:X)"}); !strings.Contains(failure, "write tool") {
		t.Errorf("query that writes: %q", failure)
	}
	if n := s.db.NodeCount(); n != before {
		t.Errorf("%d nodes were created", n-before)
	}
	if _, failure := tool(t, s, "w", "remember", map[string]any{"text": "x"}); failure != "" {
		t.Error(failure)
	}
}

func TestMCP_Memory(t *testing.T) {
	db := newServerTestDB(t)
	s := New(db, "")
	remember := func(args map[string]any) map[string]any { t.Helper(); return mustTool(t, s, "remember", args) }

	tea := remember(map[string]any{"text": "  Prefers green tea ", "about": []string{"Alice", "alice", " ", "Drinks"}})
	remember(map[string]any{"text": "Billing deploy failed with ERR-4012", "about": []string{"Billing"}})
	remember(map[string]any{"text": "Prefers green tea", "scope": "bob"})
	if again := remember(map[string]any{"text": "Prefers green tea", "about": []string{"ALICE", "Tea"}}); again["id"] != tea["id"] || again["status"] != "already known" {
		t.Errorf("stored twice: %v, %v", tea, again)
	}

	for _, c := range []struct {
		args map[string]any
		want []string
	}{
		{map[string]any{"query": "GREEN coffee"}, []string{"Prefers green tea"}},
		{map[string]any{"query": "drinks"}, []string{"Prefers green tea"}}, // by what it is about
		{map[string]any{"query": "tea err 4012"}, []string{"Billing deploy failed with ERR-4012", "Prefers green tea"}},
		{map[string]any{"query": "tea deploy", "limit": 1}, nil},
		{map[string]any{"query": "nothing here"}, []string{}},
		{map[string]any{"about": "alice"}, []string{"Prefers green tea"}},
		{map[string]any{"about": "billing", "query": "tea"}, []string{}},
		{map[string]any{"scope": "bob"}, []string{"Prefers green tea"}},
		{map[string]any{"scope": "carol"}, []string{}},
	} {
		got := recalled(t, s, c.args)
		if c.want == nil && len(got) == 1 {
			continue
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("recall %v: %q, want %q", c.args, got, c.want)
		}
	}
	if got := recalled(t, s, map[string]any{}); len(got) != 2 {
		t.Errorf("newest: %q", got)
	}

	// The graph behind it.
	for q, want := range map[string]string{
		`MATCH (m:Memory) RETURN count(m) AS n`:                                                         "3",
		`MATCH (e:MemoryEntity) RETURN count(e) AS n`:                                                   "4",
		`MATCH (s:MemoryScope)-[r:HAS]->(m) RETURN count(r) AS n`:                                       "3",
		`MATCH (m:Memory)-[r:ABOUT]->(e:MemoryEntity {name_key: "alice"}) RETURN count(r) AS n`:         "1",
		`MATCH (m:Memory {text: "Prefers green tea"})-[r:ABOUT]->(e:MemoryEntity) RETURN count(r) AS n`: "3",
	} {
		res, err := db.Cypher(context.Background(), q)
		if err != nil || fmt.Sprint(res.Rows[0]["n"]) != want {
			t.Errorf("%s: %v %v, want %s", q, res, err, want)
		}
	}

	if got := mustTool(t, s, "forget", map[string]any{"id": tea["id"]}); got["text"] != "Prefers green tea" {
		t.Errorf("forget: %v", got)
	}
	if got := recalled(t, s, map[string]any{"query": "tea"}); len(got) != 0 {
		t.Errorf("still recalled: %q", got)
	}
	if got := recalled(t, s, map[string]any{"query": "tea", "scope": "bob"}); len(got) != 1 {
		t.Errorf("forgotten in another scope too: %q", got)
	}
	if again := remember(map[string]any{"text": "Prefers green tea"}); again["status"] != "stored" {
		t.Errorf("after forgetting: %v", again)
	}

	for want, call := range map[string][2]any{
		"text is required":       {"remember", map[string]any{"text": " "}},
		"store single facts":     {"remember", map[string]any{"text": strings.Repeat("x", mcpMaxText+1)}},
		"more than the limit of": {"remember", map[string]any{"text": "x", "about": slices.Repeat([]string{"a"}, 21)}},
		"scope is longer":        {"recall", map[string]any{"scope": strings.Repeat("x", 201)}},
		"limit must be":          {"recall", map[string]any{"limit": 51}},
		"unknown field":          {"recall", map[string]any{"text": "x"}},
		"invalid arguments":      {"recall", map[string]any{"query": 5}},
		"no memory with the id":  {"forget", map[string]any{"id": tea["id"]}},
	} {
		if call[0] == "forget" {
			call[1] = map[string]any{"id": "00"}
		}
		if _, failure := tool(t, s, "", call[0].(string), call[1].(map[string]any)); !strings.Contains(failure, want) {
			t.Errorf("%v: %q, want %q", call[0], failure, want)
		}
	}
}

func TestMCP_MemoryWithEmbeddings(t *testing.T) {
	s := New(newServerTestDB(t), "")
	mustTool(t, s, "remember", map[string]any{"text": "Likes the sea", "embedding": []float64{1, 0}})
	mustTool(t, s, "remember", map[string]any{"text": "Works at a bank", "embedding": []int{0, 1}})
	if got := recalled(t, s, map[string]any{"query": "ocean", "embedding": []float64{0.9, 0.1}}); len(got) != 2 || got[0] != "Likes the sea" {
		t.Errorf("by meaning: %q", got)
	}
	if got := recalled(t, s, map[string]any{"embedding": []float64{0.1, 0.9}, "limit": 1}); len(got) != 1 || got[0] != "Works at a bank" {
		t.Errorf("by meaning only: %q", got)
	}
	if _, failure := tool(t, s, "", "recall", map[string]any{"embedding": []float64{1, 2, 3}}); !strings.Contains(failure, "dimensions") {
		t.Errorf("other model: %q", failure)
	}
	if _, failure := tool(t, s, "", "remember", map[string]any{"text": "z", "embedding": []float64{1, 2, 3}}); failure == "" {
		t.Error("stored a vector of another model")
	}
	if got := recalled(t, s, map[string]any{"query": "z"}); len(got) != 0 {
		t.Errorf("a refused memory was stored: %q", got)
	}
}

func TestMCP_RememberConcurrently(t *testing.T) {
	db := newServerTestDB(t)
	s := New(db, "")
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, failure := tool(t, s, "", "remember", map[string]any{"text": fmt.Sprintf("fact %d", i%4), "about": []string{"X", "Y"}}); failure != "" {
				t.Error(failure)
			}
		}()
	}
	wg.Wait()
	for q, want := range map[string]string{
		`MATCH (m:Memory) RETURN count(m) AS n`:                 "4",
		`MATCH (s:MemoryScope) RETURN count(s) AS n`:            "1",
		`MATCH (e:MemoryEntity) RETURN count(e) AS n`:           "2",
		`MATCH (:MemoryScope)-[r:HAS]->() RETURN count(r) AS n`: "4",
		`MATCH (:Memory)-[r:ABOUT]->() RETURN count(r) AS n`:    "8",
	} {
		res, err := db.Cypher(context.Background(), q)
		if err != nil || fmt.Sprint(res.Rows[0]["n"]) != want {
			t.Errorf("%s: %v %v, want %s", q, res, err, want)
		}
	}
}

func TestMCP_CypherLimits(t *testing.T) {
	db := newServerTestDB(t)
	s := New(db, "")
	for i := range 300 {
		if _, err := db.AddNodeWithLabels([]string{"N"}, graphdb.Props{"i": i, "big": strings.Repeat("x", 1000)}); err != nil {
			t.Fatal(err)
		}
	}
	out := mustTool(t, s, "query", map[string]any{"cypher": `MATCH (n:N) RETURN n.i AS i`})
	if len(out["rows"].([]any)) != mcpMaxRows || out["row_count"] != 300.0 || out["note"] == nil {
		t.Errorf("rows are not limited: %v of %v", len(out["rows"].([]any)), out["row_count"])
	}
	out = mustTool(t, s, "query", map[string]any{"cypher": `MATCH (n:N) RETURN n`})
	if n := len(out["rows"].([]any)); n < 50 || n > 65 || out["note"] == nil {
		t.Errorf("size is not limited: %d rows", n)
	}
	if _, failure := tool(t, s, "", "query", map[string]any{"cypher": `MATCH (n:N) RETURN collect(n.big) AS all`}); !strings.Contains(failure, "single properties") {
		t.Errorf("one huge row: %q", failure)
	}
	out = mustTool(t, s, "write", map[string]any{"cypher": `CREATE (n:P {i: $i, f: $f, l: $l}) RETURN n`, "params": map[string]any{"i": 9007199254740993, "f": 1.5, "l": []int{1}}})
	if len(out["rows"].([]any)) != 1 {
		t.Errorf("write with RETURN: %v", out)
	}
	res, _ := db.Cypher(context.Background(), `MATCH (n:P) RETURN n.i AS i, n.f AS f`)
	if fmt.Sprint(res.Rows[0]["i"]) != "9007199254740993" || res.Rows[0]["f"] != 1.5 {
		t.Errorf("parameters changed: %v", res.Rows)
	}
	if out := mustTool(t, s, "write", map[string]any{"cypher": `MATCH (n:P) DELETE n`}); out["status"] != "done" {
		t.Errorf("write without RETURN: %v", out)
	}
	if _, failure := tool(t, s, "", "query", nil); !strings.Contains(failure, "cypher is required") {
		t.Errorf("no statement: %q", failure)
	}
	if got := mustTool(t, s, "get_schema", nil); got["labels"] == nil {
		t.Errorf("schema: %v", got)
	}
}

func TestMCP_Stdio(t *testing.T) {
	s := New(newServerTestDB(t), "")
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- s.ServeMCP(context.Background(), inR, outW); outW.Close() }()
	answers := make(chan string, 100)
	go func() {
		sc := bufio.NewScanner(outR)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			answers <- sc.Text()
		}
		close(answers)
	}()
	next := func() string {
		t.Helper()
		select {
		case a := <-answers:
			return a
		case <-time.After(10 * time.Second):
			t.Fatal("no answer")
			return ""
		}
	}
	for _, c := range [][2]string{
		{`{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{` + modernMeta + `}}`, `"resultType":"complete"`},
		{`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`, `"protocolVersion":"2025-06-18"`},
		{`{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n\n" + `{"jsonrpc":"2.0","id":"x","method":"ping"}`, `"id":"x"`},
		{`nonsense`, `-32700`},
		{`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"remember","arguments":{"text":"line one\nline two <b>"}}}`, `stored`},
		{`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"recall"}}`, `line two <b>`},
	} {
		fmt.Fprintln(inW, c[0])
		if a := next(); !strings.Contains(a, c[1]) || !json.Valid([]byte(a)) {
			t.Errorf("%s: %s", c[0], a)
		}
	}
	// What was asked before the end of the input is still answered.
	for i := range 40 {
		fmt.Fprintf(inW, `{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"recall","arguments":{}}}`+"\n", 100+i)
	}
	inW.Close()
	if err := <-done; err != nil {
		t.Error(err)
	}
	n := 0
	for range answers {
		n++
	}
	if n != 40 {
		t.Errorf("%d of 40 answers before the end", n)
	}
}

func TestMCP_StdioCancel(t *testing.T) {
	db := newServerTestDB(t)
	for i := range 3000 {
		if _, err := db.AddNodeWithLabels([]string{"N"}, graphdb.Props{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	s := New(db, "")
	inR, inW := io.Pipe()
	var out strings.Builder
	done := make(chan error, 1)
	go func() { done <- s.ServeMCP(context.Background(), inR, &out) }()
	fmt.Fprintln(inW, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"query","arguments":{"cypher":"MATCH (a:N), (b:N), (c:N) RETURN count(*) AS n"}}}`)
	for s.running.len() == 0 {
		time.Sleep(time.Millisecond)
	}
	fmt.Fprintln(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":7}}`)
	fmt.Fprintln(inW, `{"jsonrpc":"2.0","id":8,"method":"ping"}`)
	inW.Close()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the cancelled query still runs")
	}
	if strings.Contains(out.String(), `"id":7`) || !strings.Contains(out.String(), `"id":8`) {
		t.Errorf("answers: %s", out.String())
	}
}
