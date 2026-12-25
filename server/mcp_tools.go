package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	graphdb "github.com/mstrYoda/goraphdb"
)

// ---------------------------------------------------------------------------
// MCP tools (design 0006)
//
// Memories are ordinary graph data, so they can also be used with Cypher:
//
//	(:MemoryScope {name})-[:HAS]->(:Memory {text, about, created_at, memory_key})
//	                               (:Memory)-[:ABOUT]->(:MemoryEntity {name, name_key})
//
// memory_key is made from scope and text, so storing the same fact again
// changes nothing, and a client may repeat a call it got no answer for.
// ---------------------------------------------------------------------------

const (
	mcpMaxRows   = 200
	mcpMaxBytes  = 64 << 10 // of rows in an answer: it goes into the context of a model
	mcpMaxText   = 8 << 10  // of a memory
	mcpMaxAbout  = 20
	defaultScope = "default"
)

type mcpTool struct {
	Name        string          `json:"name"`
	Title       string          `json:"title"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
	Annotations mcpAnnotations  `json:"annotations"`

	role Role
	run  func(s *Server, r *http.Request, args json.RawMessage) (any, error)
}

type mcpAnnotations struct {
	ReadOnly    bool `json:"readOnlyHint"`
	Destructive bool `json:"destructiveHint"`
	Idempotent  bool `json:"idempotentHint"`
	OpenWorld   bool `json:"openWorldHint"`
}

const (
	schemaScope     = `"scope":{"type":"string","description":"Whose memories, for example a user or project name. Default: \"default\""}`
	schemaEmbedding = `"embedding":{"type":"array","items":{"type":"number"},"description":"Embedding of the text, only if you have a model for it. Always use the same model"}`
	schemaCypher    = `{"type":"object","properties":{"cypher":{"type":"string","description":"One Cypher statement"},"params":{"type":"object","description":"Values for $name parameters in the statement"}},"required":["cypher"],"additionalProperties":false}`
)

var mcpTools = []mcpTool{
	{
		Name: "recall", Title: "Recall memories",
		Description: "Search stored memories, best match first. The search is by words, and one matching word is enough, so include synonyms, other word forms and names. Without a query it returns the newest memories.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string","description":"Words to look for"},"about":{"type":"string","description":"Only memories about this person, project or thing"},` + schemaScope + `,"limit":{"type":"integer","minimum":1,"maximum":50,"description":"Default: 10"},` + schemaEmbedding + `},"additionalProperties":false}`),
		Annotations: mcpAnnotations{ReadOnly: true, Idempotent: true},
		role:        RoleRead, run: (*Server).mcpRecall,
	},
	{
		Name: "remember", Title: "Remember a fact",
		Description: "Store a lasting fact, preference or decision for later conversations. Write one self-contained fact that is clear without this conversation. Storing the same text again changes nothing.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string","description":"The fact"},"about":{"type":"array","items":{"type":"string"},"maxItems":20,"description":"Names of the people, projects or things it is about"},` + schemaScope + `,` + schemaEmbedding + `},"required":["text"],"additionalProperties":false}`),
		Annotations: mcpAnnotations{Idempotent: true},
		role:        RoleWrite, run: (*Server).mcpRemember,
	},
	{
		Name: "forget", Title: "Forget a memory",
		Description: "Delete a memory that is wrong or no longer wanted. To correct one, forget it and remember the new fact.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string","description":"The id from recall or remember"}},"required":["id"],"additionalProperties":false}`),
		Annotations: mcpAnnotations{Destructive: true, Idempotent: true},
		role:        RoleWrite, run: (*Server).mcpForget,
	},
	{
		Name: "get_schema", Title: "Show the graph's schema",
		Description: "Labels, relationship types, their properties, indexes and constraints. Call this before writing a query.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
		Annotations: mcpAnnotations{ReadOnly: true, Idempotent: true},
		role:        RoleRead, run: (*Server).mcpSchema,
	},
	{
		Name: "query", Title: "Read with Cypher",
		Description: "Run a Cypher statement that only reads, such as MATCH (p:Person)-[:KNOWS]->(f) WHERE p.name = $name RETURN f.name LIMIT 20. Return the properties you need and use LIMIT; long results are cut. search.text(n.prop, $words) in RETURN ranks by words. CALL, subqueries and regular expressions are not supported.",
		InputSchema: json.RawMessage(schemaCypher),
		Annotations: mcpAnnotations{ReadOnly: true, Idempotent: true},
		role:        RoleRead, run: (*Server).mcpQuery,
	},
	{
		Name: "write", Title: "Change data with Cypher",
		Description: "Run a Cypher statement that changes data: CREATE, MERGE, SET, REMOVE or DELETE. Deleting a node also deletes its relationships. There is no undo.",
		InputSchema: json.RawMessage(schemaCypher),
		Annotations: mcpAnnotations{Destructive: true},
		role:        RoleWrite, run: (*Server).mcpWrite,
	},
}

func (s *Server) mcpAllowed(r *http.Request, t *mcpTool) bool {
	p, ok := PrincipalFrom(r.Context())
	return !ok || p.Role >= t.role // no principal: authentication is off
}

// mcpToolsFor lists the tools the caller may use.
func (s *Server) mcpToolsFor(r *http.Request) []mcpTool {
	out := []mcpTool{}
	for i := range mcpTools {
		if s.mcpAllowed(r, &mcpTools[i]) {
			out = append(out, mcpTools[i])
		}
	}
	return out
}

// mcpCall runs a tool. An error of the tool is a result, so that the model
// sees it and can correct itself.
func (s *Server) mcpCall(r *http.Request, params json.RawMessage) (map[string]any, *rpcError) {
	var p struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &rpcError{Code: rpcInvalidParams, Message: "invalid params of tools/call", status: 400}
	}
	for i := range mcpTools {
		t := &mcpTools[i]
		if t.Name != p.Name {
			continue
		}
		var out any
		err := fmt.Errorf("the tool %s needs a token with the %s role", t.Name, t.role)
		if s.mcpAllowed(r, t) {
			out, err = t.run(s, r, p.Arguments)
		}
		if err != nil {
			return mcpText(err.Error(), true), nil
		}
		text, err := mcpJSON(out)
		if err != nil {
			return mcpText("cannot encode the result: "+err.Error(), true), nil
		}
		return mcpText(string(text), false), nil
	}
	return nil, &rpcError{Code: rpcInvalidParams, Message: "Unknown tool: " + clip(p.Name, 100)}
}

func mcpText(text string, isError bool) map[string]any {
	return map[string]any{"content": []map[string]string{{"type": "text", "text": text}}, "isError": isError}
}

func mcpJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	err := enc.Encode(v)
	return bytes.TrimSpace(b.Bytes()), err
}

func mcpArgs(raw json.RawMessage, into any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber() // integers stay integers
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("invalid arguments: %s", strings.TrimPrefix(err.Error(), "json: "))
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("invalid arguments")
	}
	return nil
}

// mcpRun executes a statement like the Cypher endpoint does.
func (s *Server) mcpRun(ctx context.Context, r *http.Request, cypher string, params map[string]any) (*graphdb.CypherResult, error) {
	q := s.track(r.WithContext(ctx), cypher)
	defer q.done()
	res, err := s.runCypher(q, cypher, params)
	if err != nil {
		if errors.Is(err, graphdb.ErrQueryPanic) {
			slog.Error("query panicked", "error", err)
			err = graphdb.ErrQueryPanic
		}
		return nil, q.explain(err)
	}
	return res, nil
}

// ---------------------------------------------------------------------------
// Graph
// ---------------------------------------------------------------------------

func (s *Server) mcpSchema(r *http.Request, args json.RawMessage) (any, error) {
	if err := mcpArgs(args, &struct{}{}); err != nil {
		return nil, err
	}
	return s.cachedSchema(r.Context(), false)
}

func (s *Server) mcpQuery(r *http.Request, args json.RawMessage) (any, error) {
	return s.mcpCypher(graphdb.WithReadOnly(r.Context()), r, args)
}

func (s *Server) mcpWrite(r *http.Request, args json.RawMessage) (any, error) {
	out, err := s.mcpCypher(r.Context(), r, args)
	if res, ok := out.(mcpRows); ok && err == nil && len(res.Columns) == 0 {
		return map[string]any{"status": "done"}, nil // no RETURN
	}
	return out, err
}

type mcpRows struct {
	Columns  []string          `json:"columns"`
	Rows     []json.RawMessage `json:"rows"`
	RowCount int               `json:"row_count"`
	Note     string            `json:"note,omitempty"`
}

func (s *Server) mcpCypher(ctx context.Context, r *http.Request, args json.RawMessage) (any, error) {
	var a struct {
		Cypher string         `json:"cypher"`
		Params map[string]any `json:"params"`
	}
	if err := mcpArgs(args, &a); err != nil {
		return nil, err
	}
	if strings.TrimSpace(a.Cypher) == "" {
		return nil, errors.New("cypher is required")
	}
	res, err := s.mcpRun(ctx, r, a.Cypher, a.Params)
	if errors.Is(err, graphdb.ErrWriteNotAllowed) {
		return nil, errors.New("this statement changes data: use the write tool")
	}
	if err != nil {
		return nil, err
	}
	out := mcpRows{Columns: res.Columns, Rows: []json.RawMessage{}, RowCount: len(res.Rows)}
	if res.Plan != nil {
		return map[string]any{"plan": res.Plan.String(), "row_count": len(res.Rows)}, nil
	}
	size := 0
	for i, row := range res.Rows {
		b, err := mcpJSON(row)
		if err != nil {
			return nil, err
		}
		if size += len(b); size > mcpMaxBytes || i == mcpMaxRows {
			if i == 0 {
				return nil, fmt.Errorf("the first row has %d KB, more than the limit of %d KB: return single properties instead of whole nodes", len(b)>>10, mcpMaxBytes>>10)
			}
			out.Note = fmt.Sprintf("Only the first %d of %d rows are shown. Use LIMIT, filters or an aggregate such as count().", i, len(res.Rows))
			break
		}
		out.Rows = append(out.Rows, b)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Memory
// ---------------------------------------------------------------------------

func scopeName(s string) (string, error) {
	if s = strings.TrimSpace(s); s == "" {
		return defaultScope, nil
	}
	if len(s) > 200 {
		return "", errors.New("scope is longer than 200 bytes")
	}
	return s, nil
}

func entityKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

func memoryKey(scope, text string) string {
	sum := sha256.Sum256([]byte(scope + "\x00" + text))
	return hex.EncodeToString(sum[:10])
}

func checkEmbedding(v []json.Number) ([]any, error) {
	out := make([]any, len(v))
	for i, n := range v {
		f, err := n.Float64()
		if err != nil {
			return nil, fmt.Errorf("embedding: element %d is not a number", i)
		}
		out[i] = f
	}
	return out, nil
}

// prepareMemory creates the constraints that make lookups fast and keep two
// callers from creating the same thing twice. They only concern the labels and
// properties of memories.
func (s *Server) prepareMemory() {
	for _, c := range [][2]string{{"MemoryScope", "name"}, {"MemoryEntity", "name_key"}, {"Memory", "memory_key"}} {
		if s.db.HasUniqueConstraint(c[0], c[1]) {
			continue
		}
		if err := s.db.CreateUniqueConstraint(c[0], c[1]); err != nil && !s.db.HasUniqueConstraint(c[0], c[1]) {
			slog.Warn("memories work without this constraint, but slower", "label", c[0], "property", c[1], "error", err)
		}
	}
}

func (s *Server) mcpRemember(r *http.Request, args json.RawMessage) (any, error) {
	var a struct {
		Text      string        `json:"text"`
		About     []string      `json:"about"`
		Scope     string        `json:"scope"`
		Embedding []json.Number `json:"embedding"`
	}
	if err := mcpArgs(args, &a); err != nil {
		return nil, err
	}
	text := strings.TrimSpace(a.Text)
	scope, err := scopeName(a.Scope)
	switch {
	case err != nil:
		return nil, err
	case text == "":
		return nil, errors.New("text is required")
	case len(text) > mcpMaxText:
		return nil, fmt.Errorf("text has %d bytes, more than the limit of %d: store single facts", len(text), mcpMaxText)
	case len(a.About) > mcpMaxAbout:
		return nil, fmt.Errorf("about has %d names, more than the limit of %d", len(a.About), mcpMaxAbout)
	}
	embedding, err := checkEmbedding(a.Embedding)
	if err != nil {
		return nil, err
	}
	about := []any{}
	seen := map[string]bool{}
	for _, name := range a.About {
		key := entityKey(name)
		if len(key) > 200 {
			return nil, errors.New("a name in about is longer than 200 bytes")
		}
		if key != "" && !seen[key] {
			seen[key] = true
			about = append(about, strings.TrimSpace(name))
		}
	}

	s.prepareMemory()
	key := memoryKey(scope, text)
	params := map[string]any{
		"scope": scope, "key": key, "text": text, "about": about,
		"now": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	run := func(cypher string, params map[string]any) (*graphdb.CypherResult, error) {
		return s.mcpRun(r.Context(), r, cypher, params)
	}
	// merge repeats a statement once: of two callers that create the same
	// thing at the same time, one is refused by the constraint.
	merge := func(cypher string, params map[string]any) error {
		_, err := run(cypher, params)
		if err != nil && r.Context().Err() == nil {
			_, err = run(cypher, params)
		}
		return err
	}
	const find = `MATCH (m:Memory {memory_key: $key}) RETURN m.about AS about`

	found, err := run(find, params)
	if err != nil {
		return nil, err
	}
	status := "already known"
	if len(found.Rows) == 0 {
		if err := merge(`MERGE (s:MemoryScope {name: $scope})`, params); err != nil {
			return nil, err
		}
		props := `memory_key: $key, text: $text, about: $about, created_at: $now`
		if len(embedding) > 0 {
			props += `, embedding: vector($embedding)`
			params["embedding"] = embedding
		}
		_, err := run(`MATCH (s:MemoryScope {name: $scope}) CREATE (s)-[:HAS]->(m:Memory {`+props+`})`, params)
		if err == nil {
			status = "stored"
		} else if found, err2 := run(find, params); err2 != nil || len(found.Rows) == 0 {
			return nil, err // not just stored by someone else
		}
	} else {
		// Known: add what is new.
		set := `m.about = $about`
		old, _ := found.Rows[0]["about"].([]any)
		merged := append([]any{}, old...)
		known := map[string]bool{}
		for _, x := range old {
			known[entityKey(fmt.Sprint(x))] = true
		}
		for _, x := range about {
			if !known[entityKey(x.(string))] {
				merged = append(merged, x)
			}
		}
		params["about"] = merged
		if len(embedding) > 0 {
			set += `, m.embedding = vector($embedding)`
			params["embedding"] = embedding
		}
		if len(merged) > len(old) || len(embedding) > 0 {
			if _, err := run(`MATCH (m:Memory {memory_key: $key}) SET `+set, params); err != nil {
				return nil, err
			}
		}
	}
	// Also for a known memory: an earlier call may have been interrupted here.
	for _, name := range about {
		p := map[string]any{"key": key, "name": name, "name_key": entityKey(name.(string))}
		if err := merge(`MERGE (e:MemoryEntity {name_key: $name_key}) ON CREATE SET e.name = $name`, p); err != nil {
			return nil, err
		}
		if err := merge(`MATCH (m:Memory {memory_key: $key}), (e:MemoryEntity {name_key: $name_key}) MERGE (m)-[:ABOUT]->(e)`, p); err != nil {
			return nil, err
		}
	}
	return map[string]any{"id": key, "status": status, "scope": scope}, nil
}

func (s *Server) mcpRecall(r *http.Request, args json.RawMessage) (any, error) {
	a := struct {
		Query     string        `json:"query"`
		About     string        `json:"about"`
		Scope     string        `json:"scope"`
		Limit     int           `json:"limit"`
		Embedding []json.Number `json:"embedding"`
	}{Limit: 10}
	if err := mcpArgs(args, &a); err != nil {
		return nil, err
	}
	if a.Limit < 1 || a.Limit > 50 {
		return nil, errors.New("limit must be between 1 and 50")
	}
	scope, err := scopeName(a.Scope)
	if err != nil {
		return nil, err
	}
	embedding, err := checkEmbedding(a.Embedding)
	if err != nil {
		return nil, err
	}

	params := map[string]any{"scope": scope, "words": a.Query, "limit": a.Limit}
	cypher := `MATCH (s:MemoryScope {name: $scope})-[:HAS]->(m:Memory)`
	if key := entityKey(a.About); key != "" {
		cypher += `-[:ABOUT]->(e:MemoryEntity {name_key: $about})`
		params["about"] = key
	}
	cypher += ` RETURN m.memory_key AS id, m.text AS text, m.about AS about, m.created_at AS created_at, `
	ranked := true
	switch {
	case len(embedding) > 0:
		cypher += `search.hybrid([m.text, m.about], $words, m.embedding, $embedding) AS score ORDER BY score DESC`
		params["embedding"] = embedding
	case strings.TrimSpace(a.Query) != "":
		cypher += `search.text([m.text, m.about], $words) AS score ORDER BY score DESC`
	default:
		cypher += `null AS score ORDER BY created_at DESC`
		ranked = false
	}
	res, err := s.mcpRun(graphdb.WithReadOnly(r.Context()), r, cypher+` LIMIT $limit`, params)
	if err != nil {
		return nil, err
	}
	memories := []map[string]any{}
	for _, row := range res.Rows {
		if ranked && row["score"] == nil {
			break // no match, and neither the ones after it
		}
		delete(row, "score") // means nothing outside this search
		memories = append(memories, row)
	}
	return map[string]any{"scope": scope, "memories": memories}, nil
}

func (s *Server) mcpForget(r *http.Request, args json.RawMessage) (any, error) {
	var a struct {
		ID string `json:"id"`
	}
	if err := mcpArgs(args, &a); err != nil {
		return nil, err
	}
	if a.ID == "" {
		return nil, errors.New("id is required")
	}
	res, err := s.mcpRun(r.Context(), r, `MATCH (m:Memory {memory_key: $id}) DETACH DELETE m RETURN m.text AS text`, map[string]any{"id": a.ID})
	if err != nil {
		return nil, err
	}
	if len(res.Rows) == 0 {
		return nil, fmt.Errorf("there is no memory with the id %q", clip(a.ID, 50))
	}
	return map[string]any{"status": "deleted", "text": res.Rows[0]["text"]}, nil
}
