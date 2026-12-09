package router

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

type Destination int

const (
	Primary Destination = iota
	Replica
)

func (d Destination) String() string {
	if d == Primary {
		return "primary"
	}
	return "replica"
}

type Router struct {
	cache *routeCache
}

func NewRouter() *Router {
	return &Router{
		cache: newRouteCache(4096),
	}
}

func (r *Router) Route(query string, inTransaction bool) Destination {
	if inTransaction {
		return Primary
	}

	// Check cache by fingerprint
	fingerprint, fpErr := pg_query.Fingerprint(query)
	if fpErr == nil {
		if dest, ok := r.cache.Get(fingerprint); ok {
			return dest
		}
	}

	result, err := pg_query.Parse(query)
	if err != nil {
		return Primary // unparseable → safe default
	}

	dest := Replica
	for _, stmt := range result.Stmts {
		if isWriteStatement(stmt.Stmt) {
			dest = Primary
			break
		}
	}

	// Cache the result
	if fpErr == nil {
		r.cache.Put(fingerprint, dest)
	}

	return dest
}

func isWriteStatement(node *pg_query.Node) bool {
	switch n := node.Node.(type) {
	case *pg_query.Node_SelectStmt:
		sel := n.SelectStmt

		// SELECT FOR UPDATE/SHARE → Primary
		if len(sel.LockingClause) > 0 {
			return true
		}

		// Check CTEs for writes
		if sel.WithClause != nil {
			for _, cte := range sel.WithClause.GetCtes() {
				cteExpr := cte.GetCommonTableExpr()
				if cteExpr != nil && cteExpr.Ctequery != nil {
					if isWriteStatement(cteExpr.Ctequery) {
						return true
					}
				}
			}
		}

		return false

	case *pg_query.Node_InsertStmt,
		*pg_query.Node_UpdateStmt,
		*pg_query.Node_DeleteStmt,
		*pg_query.Node_CreateStmt,
		*pg_query.Node_DropStmt,
		*pg_query.Node_AlterTableStmt,
		*pg_query.Node_TransactionStmt,
		*pg_query.Node_TruncateStmt,
		*pg_query.Node_GrantStmt,
		*pg_query.Node_CallStmt,
		*pg_query.Node_DoStmt:
		return true

	case *pg_query.Node_ExplainStmt:
		// EXPLAIN on a write is still a write (EXPLAIN ANALYZE INSERT ...)
		if n.ExplainStmt.Query != nil {
			return isWriteStatement(n.ExplainStmt.Query)
		}
		return false

	case *pg_query.Node_VariableSetStmt:
		return true // SET → session modification, route to primary

	case *pg_query.Node_VariableShowStmt:
		return false // SHOW → read-only

	default:
		return true // unknown → Primary (safe)
	}
}

func IsSessionModification(query string) bool {
	result, err := pg_query.Parse(query)
	if err != nil {
		query = strings.TrimSpace(strings.ToUpper(query))
		return strings.HasPrefix(query, "SET") || strings.HasPrefix(query, "RESET")
	}

	for _, stmt := range result.Stmts {
		switch stmt.Stmt.Node.(type) {
		case *pg_query.Node_VariableSetStmt:
			return true
		}
	}
	return false
}

// VariableEvent describes how a SET/RESET statement affects session pinning.
type VariableEvent int

const (
	VarNone VariableEvent = iota
	// VarSet is a durable SET (e.g. SET search_path = ...) whose effect lasts
	// until a RESET; the session stays pinned to the primary meanwhile.
	VarSet
	// VarSetLocal is SET LOCAL, scoped to the current transaction; the
	// transaction pin covers it and it vanishes at COMMIT/ROLLBACK.
	VarSetLocal
	// VarReset is RESET / RESET ALL: session variables are no longer in
	// effect, so read traffic may return to replicas.
	VarReset
)

// ClassifyVariableEvent inspects a SET/RESET statement for the session state
// machine. It returns VarNone for statements that do not touch variables.
func ClassifyVariableEvent(query string) VariableEvent {
	result, err := pg_query.Parse(query)
	if err != nil {
		q := strings.TrimSpace(strings.ToUpper(query))
		switch {
		case strings.HasPrefix(q, "RESET"):
			return VarReset
		case strings.HasPrefix(q, "SET LOCAL"):
			return VarSetLocal
		case strings.HasPrefix(q, "SET"):
			return VarSet
		default:
			return VarNone
		}
	}

	for _, stmt := range result.Stmts {
		vs, ok := stmt.Stmt.Node.(*pg_query.Node_VariableSetStmt)
		if !ok || vs.VariableSetStmt == nil {
			continue
		}
		v := vs.VariableSetStmt
		switch v.Kind {
		case pg_query.VariableSetKind_VAR_RESET, pg_query.VariableSetKind_VAR_RESET_ALL:
			return VarReset
		case pg_query.VariableSetKind_VAR_SET_VALUE,
			pg_query.VariableSetKind_VAR_SET_DEFAULT,
			pg_query.VariableSetKind_VAR_SET_CURRENT,
			pg_query.VariableSetKind_VAR_SET_MULTI:
			if v.IsLocal {
				return VarSetLocal
			}
			return VarSet
		}
		if v.IsLocal {
			return VarSetLocal
		}
		return VarSet
	}
	return VarNone
}

// QueryState bundles the session-state facts the proxy needs from one query,
// extracted with a single pg_query parse (the hot path handles hundreds of
// thousands of queries per run).
type QueryState struct {
	TxnStart bool
	TxnEnd   bool
	Var      VariableEvent
}

// ClassifyQueryState returns transaction-boundary and session-variable
// events for a query.
func ClassifyQueryState(query string) QueryState {
	qs := QueryState{}
	result, err := pg_query.Parse(query)
	if err != nil {
		u := strings.TrimSpace(strings.ToUpper(query))
		qs.TxnStart = strings.HasPrefix(u, "BEGIN") || strings.HasPrefix(u, "START TRANSACTION")
		qs.TxnEnd = strings.HasPrefix(u, "COMMIT") || strings.HasPrefix(u, "ROLLBACK") || strings.HasPrefix(u, "ABORT")
		switch {
		case strings.HasPrefix(u, "RESET"):
			qs.Var = VarReset
		case strings.HasPrefix(u, "SET LOCAL"):
			qs.Var = VarSetLocal
		case strings.HasPrefix(u, "SET"):
			qs.Var = VarSet
		}
		return qs
	}

	for _, stmt := range result.Stmts {
		switch n := stmt.Stmt.Node.(type) {
		case *pg_query.Node_TransactionStmt:
			switch n.TransactionStmt.Kind {
			case pg_query.TransactionStmtKind_TRANS_STMT_BEGIN,
				pg_query.TransactionStmtKind_TRANS_STMT_START:
				qs.TxnStart = true
			case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT,
				pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK:
				qs.TxnEnd = true
			}
		case *pg_query.Node_VariableSetStmt:
			ev := variableEventFromStmt(n.VariableSetStmt)
			// RESET takes precedence if a multi-statement string mixes events.
			if qs.Var == VarNone || ev == VarReset {
				qs.Var = ev
			}
		}
	}
	return qs
}

func variableEventFromStmt(v *pg_query.VariableSetStmt) VariableEvent {
	if v == nil {
		return VarNone
	}
	switch v.Kind {
	case pg_query.VariableSetKind_VAR_RESET, pg_query.VariableSetKind_VAR_RESET_ALL:
		return VarReset
	case pg_query.VariableSetKind_VAR_SET_VALUE,
		pg_query.VariableSetKind_VAR_SET_DEFAULT,
		pg_query.VariableSetKind_VAR_SET_CURRENT,
		pg_query.VariableSetKind_VAR_SET_MULTI:
		if v.IsLocal {
			return VarSetLocal
		}
		return VarSet
	}
	if v.IsLocal {
		return VarSetLocal
	}
	return VarSet
}

func IsTransactionStart(query string) bool {
	result, err := pg_query.Parse(query)
	if err != nil {
		query = strings.TrimSpace(strings.ToUpper(query))
		return strings.HasPrefix(query, "BEGIN") || strings.HasPrefix(query, "START TRANSACTION")
	}

	for _, stmt := range result.Stmts {
		if ts, ok := stmt.Stmt.Node.(*pg_query.Node_TransactionStmt); ok {
			return ts.TransactionStmt.Kind == pg_query.TransactionStmtKind_TRANS_STMT_BEGIN ||
				ts.TransactionStmt.Kind == pg_query.TransactionStmtKind_TRANS_STMT_START
		}
	}
	return false
}

func IsTransactionEnd(query string) bool {
	result, err := pg_query.Parse(query)
	if err != nil {
		query = strings.TrimSpace(strings.ToUpper(query))
		return strings.HasPrefix(query, "COMMIT") || strings.HasPrefix(query, "ROLLBACK") || strings.HasPrefix(query, "ABORT")
	}

	for _, stmt := range result.Stmts {
		if ts, ok := stmt.Stmt.Node.(*pg_query.Node_TransactionStmt); ok {
			return ts.TransactionStmt.Kind == pg_query.TransactionStmtKind_TRANS_STMT_COMMIT ||
				ts.TransactionStmt.Kind == pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK
		}
	}
	return false
}
