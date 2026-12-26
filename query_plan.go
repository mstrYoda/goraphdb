package graphdb

import (
	"fmt"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// Query Plan — tree of operators returned by EXPLAIN and PROFILE.
// ---------------------------------------------------------------------------

// PlanOperator identifies the type of a query plan node.
type PlanOperator string

const (
	OpAllNodesScan  PlanOperator = "AllNodesScan"
	OpLabelScan     PlanOperator = "NodeByLabelScan"
	OpIndexSeek     PlanOperator = "NodeIndexSeek"
	OpFilter        PlanOperator = "Filter"
	OpExpand        PlanOperator = "Expand(All)"
	OpExpandVarLen  PlanOperator = "VarLengthExpand"
	OpProject       PlanOperator = "Projection"
	OpSort          PlanOperator = "Sort"
	OpLimitOp       PlanOperator = "Limit"
	OpProduceResult PlanOperator = "ProduceResults"
)

// PlanNode is a single operator in the query plan tree.
type PlanNode struct {
	Operator    PlanOperator      // operator type
	Details     string            // human-readable detail (e.g. "n:Person", "n.name = $name")
	EstRows     int               // estimated rows (EXPLAIN) or actual rows (PROFILE)
	ActualRows  int               // actual rows produced (PROFILE only, 0 for EXPLAIN)
	ElapsedTime time.Duration     // wall-clock time in this operator (PROFILE only)
	Args        map[string]string // additional key-value details
	Children    []*PlanNode       // child operators (input sources)
}

// QueryPlan is returned by EXPLAIN and PROFILE queries.
type QueryPlan struct {
	Root    *PlanNode     // the plan tree root
	Profile bool          // true if this is a PROFILE (has actual timing/row data)
	Result  *CypherResult // non-nil only for PROFILE (the actual query result)
}

// String returns a human-readable multi-line representation of the plan.
func (qp *QueryPlan) String() string {
	var sb strings.Builder
	if qp.Profile {
		sb.WriteString("PROFILE:\n")
	} else {
		sb.WriteString("EXPLAIN:\n")
	}
	qp.Root.format(&sb, "", true)
	return sb.String()
}

func (n *PlanNode) format(sb *strings.Builder, prefix string, isLast bool) {
	connector := "├── "
	if isLast {
		connector = "└── "
	}
	if prefix == "" {
		connector = ""
	}

	sb.WriteString(prefix)
	sb.WriteString(connector)
	sb.WriteString(string(n.Operator))
	if n.Details != "" {
		sb.WriteString(" (")
		sb.WriteString(n.Details)
		sb.WriteString(")")
	}

	if n.ActualRows > 0 || n.ElapsedTime > 0 {
		sb.WriteString(fmt.Sprintf(" [rows=%d, time=%s]", n.ActualRows, n.ElapsedTime.Round(time.Microsecond)))
	} else if n.EstRows > 0 {
		sb.WriteString(fmt.Sprintf(" [est. rows=%d]", n.EstRows))
	}

	sb.WriteString("\n")

	childPrefix := prefix
	if prefix != "" {
		if isLast {
			childPrefix += "    "
		} else {
			childPrefix += "│   "
		}
	}

	for i, child := range n.Children {
		child.format(sb, childPrefix, i == len(n.Children)-1)
	}
}

// ---------------------------------------------------------------------------
// Plan builder — constructs a plan tree from a parsed AST.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Formatting helpers
// ---------------------------------------------------------------------------
