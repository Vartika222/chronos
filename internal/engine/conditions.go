package engine

import (
	"context"
	"fmt"
	"strings"

	"chronos/spec"
)

// Branches (ADR 0010). A step whose dependencies have settled runs if at least one of them ran and its own
// condition holds; otherwise it is SKIPPED. So a skip carries on down its branch, and stops where the branch
// meets one that was taken.

// shouldRun decides between running and skipping a step whose dependencies have all settled.
func shouldRun(ctx context.Context, tx *txn, x *execution, s *spec.Step) (bool, error) {
	ran := len(s.DependsOn) == 0
	for _, d := range s.DependsOn {
		ran = ran || x.steps[d] == "COMPLETED"
	}
	if !ran || s.When == nil {
		return ran, nil
	}
	if s.When.Step != "" && x.steps[s.When.Step] != "COMPLETED" {
		return false, nil
	}
	return holds(ctx, tx, x, s.When)
}

var conditionOps = map[string]string{"": "=", "==": "=", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

// holds evaluates a condition in Postgres, whose jsonb compares numbers exactly and objects whatever their
// key order.
func holds(ctx context.Context, tx *txn, x *execution, c *spec.Condition) (ok bool, err error) {
	op, known := conditionOps[c.Op]
	if !known { // Validate refuses these; checked again because op goes into the SQL
		return false, fmt.Errorf("unknown op %q", c.Op)
	}
	test := `v.a ` + op + ` v.b`
	if op != "=" && op != "<>" {
		test += ` AND jsonb_typeof(v.a) = jsonb_typeof(v.b)`
	}
	path := []string{}
	if c.Path != "" {
		path = strings.Split(c.Path, ".")
	}
	doc, args := `SELECT input AS doc FROM workflow_execution WHERE id = $1`, []any{x.id, c.Value, path}
	if c.Step != "" { // a large output is stored as a blob (blob.go)
		doc = `SELECT coalesce(b.data, s.output) AS doc FROM step_execution s
			LEFT JOIN blob b ON b.execution_id = s.execution_id AND b.id::text = s.output->>'$blob'
			WHERE s.execution_id = $1 AND s.step_id = $4`
		args = append(args, c.Step)
	}
	_, err = tx.readRow(ctx, []any{&ok}, `SELECT `+test+`
		FROM (SELECT coalesce(doc #> $3::text[], 'null') AS a, $2::jsonb AS b FROM (`+doc+`) d) v`, args...)
	return ok, err
}
