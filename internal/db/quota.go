// SPDX-FileCopyrightText: Copyright 2025 SAP SE or an SAP affiliate company
//
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"net/http"

	sq "github.com/Masterminds/squirrel"
	log "github.com/sirupsen/logrus"

	"github.com/sapcc/archer/v2/internal/auth"
	"github.com/sapcc/archer/v2/internal/config"
	"github.com/sapcc/archer/v2/internal/errors"
	"github.com/sapcc/archer/v2/models"
)

// EndpointQuotaExcludedStatus is the only endpoint status that does not consume
// project endpoint quota. A PENDING_APPROVAL endpoint has not been admitted
// yet: it is counted only after the accept transition moves it to
// PENDING_CREATE. Every other status (including PENDING_DELETE) counts; a
// PENDING_DELETE row is removed by the backend agent only after cleanup, so the
// COUNT-based usage releases quota exactly at cleanup completion and can never
// be released twice by repeated DELETE calls.
const EndpointQuotaExcludedStatus = string(models.EndpointStatusPENDINGAPPROVAL)

// EndpointQuotaStatusPredicate returns the SQL predicate selecting the endpoint
// rows counted towards quota. column is the (possibly aliased) status column,
// e.g. "status" or "e.status". The status value is a compile-time enum
// constant, so inlining it is injection-safe.
func EndpointQuotaStatusPredicate(column string) string {
	return column + " <> '" + EndpointQuotaExcludedStatus + "'"
}

func CheckQuota(pool PgxIface, r *http.Request, resource string) error {
	if !config.Global.Quota.Enabled {
		return nil
	}

	// Get project scope
	project := auth.GetProjectID(r)

	// Check for quota
	var quotaAvailable, quotaUsed int

	// Insert quota if not exists
	sql, args, err := Insert("quota").
		Columns("project_id", "service", "endpoint").
		Values(
			project,
			config.Global.Quota.DefaultQuotaService,
			config.Global.Quota.DefaultQuotaEndpoint).
		Suffix("ON CONFLICT (project_id) DO NOTHING").
		ToSql()
	if err != nil {
		panic(err)
	}
	if _, err = pool.Exec(r.Context(), sql, args...); err != nil {
		panic(err)
	}

	// Usage is always derived from the live rows. For endpoints the count is
	// restricted to quota-bearing statuses (see EndpointQuotaExcludedStatus);
	// services keep counting every row.
	countQuery := Select("COUNT(id)").From(resource).Where("project_id = quota.project_id")
	if resource == "endpoint" {
		countQuery = countQuery.Where(EndpointQuotaStatusPredicate("status"))
	}

	sql, args, err = Select(resource).
		Column(sq.Alias(countQuery, "use")).
		From("quota").
		Where(sq.Eq{"project_id": project}).
		ToSql()
	if err != nil {
		panic(err)
	}

	if err := pool.QueryRow(r.Context(), sql, args...).
		Scan(&quotaAvailable, &quotaUsed); err != nil {
		panic(err)
	}

	log.Debugf("Quota %s of project %s is %d of %d", resource, project, quotaUsed, quotaAvailable)
	// A limit of -1 means unlimited (see models.Quota).
	if quotaAvailable < 0 {
		return nil
	}
	if quotaAvailable-quotaUsed < 1 {
		return errors.ErrQuotaExceeded
	}
	return nil
}
