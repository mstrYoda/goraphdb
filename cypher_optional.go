package graphdb

import (
	"context"
)

// ---------------------------------------------------------------------------
// OPTIONAL MATCH — left-outer-join semantics.
//
// MATCH (n:Person) OPTIONAL MATCH (n)-[r:WROTE]->(b) RETURN n, b
//
// For each row from the main MATCH, the optional pattern is attempted.
// If the optional pattern matches, one row per match is emitted.
// If not, a single row is emitted with nil for unmatched bindings.
//
// Optional patterns can be multi-hop chains (e.g. (a)-[:KNOWS]->(b)-[:KNOWS]->(c))
// and may reference variables already bound by the main MATCH.
// ---------------------------------------------------------------------------

// execWithOptionalMatch handles queries that have an OPTIONAL MATCH clause.
// It executes the main MATCH stages first, then for each result row attempts
// the optional pattern expansion.
func (db *DB) execWithOptionalMatch(ctx context.Context, q *CypherQuery) (*CypherResult, error) {
	// Step 1: Execute the main MATCH stages to get primary bindings.
	mainBindings, err := db.collectMatchBindings(ctx, q)
	if err != nil {
		return nil, err
	}

	optPat := q.OptionalMatch.Pattern

	// Step 2: For each main binding, attempt the optional match.
	var allBindings []map[string]any

	for _, binding := range mainBindings {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		optRows, err := db.attemptOptionalMatch(ctx, binding, optPat, q.OptionalWhere)
		if err != nil {
			return nil, err
		}

		if len(optRows) == 0 {
			// No optional matches — emit the row with nil for optional bindings.
			nulled := db.nullifyOptionalBindings(binding, optPat)
			allBindings = append(allBindings, nulled)
		} else {
			if err := db.governor.checkRowCount(len(allBindings) + len(optRows)); err != nil {
				return nil, ErrResultTooLarge
			}
			allBindings = append(allBindings, optRows...)
		}
	}

	// Step 3: Project the combined bindings into the result.
	return db.projectBindings(q, allBindings)
}

// attemptOptionalMatch tries to match the optional pattern using the already-
// bound variables from the main MATCH. Returns expanded binding rows that
// satisfy the optional WHERE clause.
func (db *DB) attemptOptionalMatch(ctx context.Context, binding map[string]any, optPat Pattern, optWhere *Expression) ([]map[string]any, error) {
	var rows []map[string]any
	_, err := db.walkPatternFromBinding(ctx, binding, optPat, func(row map[string]any) (bool, error) {
		if optWhere != nil {
			ok, err := evalBool(optWhere, row)
			if err != nil {
				return true, err
			}
			if !ok {
				return false, nil
			}
		}
		rows = append(rows, row)
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// nullifyOptionalBindings creates a copy of the binding with nil for any
// variables introduced by the optional pattern.
func (db *DB) nullifyOptionalBindings(binding map[string]any, optPat Pattern) map[string]any {
	row := make(map[string]any, len(binding)+len(optPat.Nodes)+len(optPat.Rels))
	for k, v := range binding {
		row[k] = v
	}

	// Add nil for variables from the optional pattern.
	for _, np := range optPat.Nodes {
		if np.Variable != "" {
			if _, exists := row[np.Variable]; !exists {
				row[np.Variable] = nil
			}
		}
	}
	for _, rp := range optPat.Rels {
		if rp.Variable != "" {
			if _, exists := row[rp.Variable]; !exists {
				row[rp.Variable] = nil
			}
		}
	}

	return row
}

// projectBindings projects a list of binding maps into a CypherResult
// using the RETURN clause, ORDER BY, and LIMIT.
func (db *DB) projectBindings(q *CypherQuery, bindings []map[string]any) (*CypherResult, error) {
	return db.projectQueryRows(q, bindings)
}
