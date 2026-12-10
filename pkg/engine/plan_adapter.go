package engine

import (
	"log"
	"strings"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
	"github.com/siqueiraa/KaflowSQL/pkg/pipeline"
)

// joinPlanFromPipeline converts the SQL-derived query plan and pipeline YAML
// into the transport-independent join.Plan consumed by pkg/join.
//
// The SQL planner may collapse several JOINs sharing the same left table into
// one JoinClause whose RightTable is a comma-separated list (see
// CollapseSameKeyClauses). Each right table is expanded into its own join
// clause; the equality key columns are shared (the common case is joining
// every dimension/fact table on the same user key).
func joinPlanFromPipeline(p pipeline.Pipeline, plan *pipeline.QueryPlan) join.Plan {
	jp := join.Plan{
		Name:        p.Name,
		OutputTopic: p.Output.Topic,
		OutputKey:   p.Output.Key,
	}
	if p.Emission != nil {
		jp.Require = append(jp.Require, p.Emission.Require...)
	}
	if strings.TrimSpace(p.Window) != "" {
		d, err := time.ParseDuration(p.Window)
		if err != nil {
			log.Printf("[Engine] invalid window %q for pipeline %s: %v (window disabled)", p.Window, p.Name, err)
		} else {
			jp.Window = d
		}
	}
	if plan != nil {
		for _, jc := range plan.JoinClauses {
			rights := strings.Split(jc.RightTable, ",")
			// When the planner collapsed several joins sharing one left table,
			// RightKeys was appended once per original clause. Align one key
			// set per expanded right table when the counts match; otherwise
			// (single right table with composite keys) share all keys.
			perRightKeys := make([][]string, len(rights))
			if len(rights) > 1 && len(jc.RightKeys) == len(rights) {
				for i, k := range jc.RightKeys {
					perRightKeys[i] = []string{k}
				}
			} else {
				for i := range rights {
					perRightKeys[i] = append([]string(nil), jc.RightKeys...)
				}
			}
			for i, right := range rights {
				right = strings.TrimSpace(right)
				if right == "" {
					continue
				}
				clauseID := edgeID(jc.LeftTable, right)
				jp.Clauses = append(jp.Clauses, join.Clause{
					ID:         clauseID,
					LeftTopic:  jc.LeftTable,
					RightTopic: right,
					LeftKeys:   append([]string(nil), jc.LeftKeys...),
					RightKeys:  perRightKeys[i],
				})
			}
		}
	}
	if len(jp.Clauses) == 0 {
		log.Printf("[Engine] warning: pipeline %s produced no join clauses", p.Name)
	}
	return jp
}
