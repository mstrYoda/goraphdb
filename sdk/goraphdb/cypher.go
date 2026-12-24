package goraphdb

import (
	"context"
	"net/http"
)

// ---------------------------------------------------------------------------
// Cypher Query Execution
// ---------------------------------------------------------------------------

// Query executes a Cypher query and returns the full result set.
//
// This loads the entire result into memory. For large result sets,
// use QueryStream() instead to process rows one at a time.
//
//	result, err := client.Query(ctx, `MATCH (n:Person) RETURN n.name, n.age LIMIT 100`)
//	for _, row := range result.Rows {
//	    fmt.Println(row["n.name"])
//	}
func (c *Client) Query(ctx context.Context, cypher string) (*CypherResult, error) {
	if c.cfg.binaryQueries {
		return c.QueryBinary(ctx, cypher)
	}
	return c.queryCypher(ctx, cypher, false)
}

// QueryWithParams executes a Cypher query, read or write, with $param
// placeholders bound to params. Prefer it over building query strings: values
// need no escaping and the server parses the query only once.
//
//	client.QueryWithParams(ctx, `CREATE (p:Person {name: $name})`, goraphdb.Props{"name": "Alice"})
func (c *Client) QueryWithParams(ctx context.Context, cypher string, params Props) (*CypherResult, error) {
	body := map[string]any{"query": cypher, "params": params}
	var result CypherResult
	var err error
	if c.cfg.binaryQueries {
		err = c.doMsgpack(ctx, http.MethodPost, "/api/cypher/binary", body, &result)
	} else {
		err = c.doJSON(ctx, http.MethodPost, "/api/cypher", body, &result)
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// QueryBinary executes a Cypher query and decodes the compact msgpack response
// from /api/cypher/binary.
func (c *Client) QueryBinary(ctx context.Context, cypher string) (*CypherResult, error) {
	body := map[string]string{"query": cypher}
	var result CypherResult
	if err := c.doMsgpack(ctx, http.MethodPost, "/api/cypher/binary", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// QueryWithGraph is like Query but opts into the server-computed visualization
// graph payload (nodes + edges between returned nodes).
func (c *Client) QueryWithGraph(ctx context.Context, cypher string) (*CypherResult, error) {
	if c.cfg.binaryQueries {
		body := map[string]string{"query": cypher}
		var result CypherResult
		if err := c.doMsgpack(ctx, http.MethodPost, "/api/cypher/binary?graph=true", body, &result); err != nil {
			return nil, err
		}
		return &result, nil
	}
	return c.queryCypher(ctx, cypher, true)
}

func (c *Client) queryCypher(ctx context.Context, cypher string, includeGraph bool) (*CypherResult, error) {
	path := "/api/cypher"
	if includeGraph {
		path += "?graph=true"
	}
	body := map[string]string{"query": cypher}
	var result CypherResult
	if err := c.doJSON(ctx, http.MethodPost, path, body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// QueryBatch executes multiple Cypher statements in one batch request.
// Standalone servers commit all mutations atomically in a single transaction;
// statements execute against the state at the start of the batch.
func (c *Client) QueryBatch(ctx context.Context, queries []string) ([]*CypherResult, error) {
	body := map[string]any{"queries": queries}
	var out struct {
		Results []CypherResult `json:"results" msgpack:"results"`
	}
	var err error
	if c.cfg.binaryQueries {
		err = c.doMsgpack(ctx, http.MethodPost, "/api/cypher/batch", body, &out)
	} else {
		err = c.doJSON(ctx, http.MethodPost, "/api/cypher/batch", body, &out)
	}
	if err != nil {
		return nil, err
	}
	results := make([]*CypherResult, len(out.Results))
	for i := range out.Results {
		results[i] = &out.Results[i]
	}
	return results, nil
}

// QueryStream executes a Cypher query and returns a streaming RowIterator.
//
// The iterator reads NDJSON rows from the server on demand, making it suitable
// for very large result sets that should not be loaded into memory all at once.
//
// The caller MUST close the iterator when done to release the HTTP connection:
//
//	iter, err := client.QueryStream(ctx, `MATCH (n) RETURN n.name`)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer iter.Close()
//
//	for iter.Next() {
//	    row := iter.Row()
//	    fmt.Println(row["n.name"])
//	}
//	if err := iter.Err(); err != nil {
//	    log.Fatal(err)
//	}
//
// Optional params are merged into a single parameter map. If provided,
// the query uses parameterized execution on the server.
func (c *Client) QueryStream(ctx context.Context, cypher string, params ...Props) (*RowIterator, error) {
	body := map[string]any{"query": cypher}

	// Merge params if provided.
	if len(params) > 0 {
		merged := make(Props)
		for _, p := range params {
			for k, v := range p {
				merged[k] = v
			}
		}
		if len(merged) > 0 {
			body["params"] = merged
		}
	}

	resp, err := c.doRaw(ctx, http.MethodPost, "/api/cypher/stream", body)
	if err != nil {
		return nil, err
	}

	if err := checkStatus(resp); err != nil {
		resp.Body.Close()
		return nil, err
	}

	return newRowIterator(resp), nil
}
