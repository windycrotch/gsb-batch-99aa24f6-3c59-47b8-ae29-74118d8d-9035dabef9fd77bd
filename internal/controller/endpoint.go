// SPDX-FileCopyrightText: Copyright 2025 SAP SE or an SAP affiliate company
//
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"errors"
	"fmt"
	"net/http"

	sq "github.com/Masterminds/squirrel"
	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/go-openapi/runtime/middleware"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/sapcc/go-bits/gopherpolicy"
	log "github.com/sirupsen/logrus"

	"github.com/sapcc/archer/v2/internal"
	"github.com/sapcc/archer/v2/internal/auth"
	"github.com/sapcc/archer/v2/internal/db"
	aerr "github.com/sapcc/archer/v2/internal/errors"
	"github.com/sapcc/archer/v2/models"
	"github.com/sapcc/archer/v2/restapi/operations/endpoint"
)

func (c *Controller) GetEndpointHandler(params endpoint.GetEndpointParams, _ any) middleware.Responder {
	q := db.StmtBuilder
	if projectId := auth.GetProjectID(params.HTTPRequest); projectId != "" {
		q = q.Where("endpoint.project_id = ?", projectId)
	}

	pagination := db.NewPagination(params).
		WithFilter("endpoint.connection_mirroring", params.ConnectionMirroring).
		WithFilter("endpoint.project_id", params.ProjectID).
		WithFilter("endpoint.service_id", params.ServiceID).
		WithFilter("endpoint.status", params.Status).
		WithFilter("endpoint_port.network", params.NetworkID)
	sql, args, err := pagination.Query(c.pool, q.
		Select("endpoint.*",
			`endpoint_port.port_id AS "target.port"`,
			`endpoint_port.network AS "target.network"`,
			`endpoint_port.subnet AS "target.subnet"`,
			"host(endpoint_port.ip_address) AS ip_address").
		From("endpoint").
		Join("endpoint_port ON endpoint_port.endpoint_id = endpoint.id"))
	if err != nil {
		panic(err)
	}

	var items = make([]*models.Endpoint, 0)
	if err := pgxscan.Select(params.HTTPRequest.Context(), c.pool, &items, sql, args...); err != nil {
		if pe, ok := errors.AsType[*pgconn.PgError](err); ok && pe.Code == pgerrcode.UndefinedColumn {
			return endpoint.NewGetEndpointBadRequest().WithPayload(&models.Error{
				Code:    400,
				Message: "Unknown sort column.",
			})
		}
		panic(err)
	}
	links := pagination.GetLinks(items)
	return endpoint.NewGetEndpointOK().WithPayload(&endpoint.GetEndpointOKBody{Items: items, Links: links})
}

// endpointServiceQuery builds the service accessibility query used by endpoint
// creation. The OR covers public services, services in the caller's project
// and services shared via RBAC.
func endpointServiceQuery(serviceID strfmt.UUID, projectID models.Project) (string, []any) {
	q := db.Select("host", "require_approval", "network_id", "status").
		From("service").
		Where(sq.Or{
			sq.Eq{"visibility": "public"},  // public service?
			sq.Eq{"project_id": projectID}, // same project?
			db.Select("1").
				Prefix("EXISTS(").
				From("rbac").
				Where(sq.And{
					sq.Eq{"target_project": projectID},
					sq.Eq{"service_id": serviceID},
				}).
				Suffix(")"), // RBAC subquery
		}).
		Where("id = ?", serviceID)
	return q.MustSql()
}

func (c *Controller) PostEndpointHandler(params endpoint.PostEndpointParams, token any) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	var endpointResponse models.Endpoint

	if projectId := auth.GetProjectID(params.HTTPRequest); projectId != "" {
		params.Body.ProjectID = models.Project(projectId)
		if err := db.CheckQuota(c.pool, params.HTTPRequest, "endpoint"); err != nil {
			if errors.Is(err, aerr.ErrQuotaExceeded) {
				return endpoint.NewPostEndpointForbidden().WithPayload(&models.Error{
					Code:    http.StatusForbidden,
					Message: "Quota has been met for Resource: endpoint",
				})
			}
			panic(err)
		}
	}
	// Set default values
	if err := c.SetModelDefaults(params.Body); err != nil {
		panic(err)
	}

	target := params.Body.Target
	if target.Subnet == nil && target.Network == nil && target.Port == nil {
		return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
			Code:    400,
			Message: "At least one of target_network, target_subnet or target_port must be specified.",
		})
	}

	// Allocate the endpoint UUID up front: it names the owned Neutron port and
	// is used as device id. Generating it here lets the Neutron allocation and
	// segment lookups (external I/O) run before the short write transaction.
	endpointID := strfmt.UUID(uuid.NewString())
	endpointResponse.ID = endpointID

	// Read the service configuration without a row lock: obtains the agent host
	// for port binding and rejects inaccessible or deleting services before
	// touching Neutron. The endpoint/port rows are inserted atomically below.
	preSQL, preArgs := endpointServiceQuery(params.Body.ServiceID, params.Body.ProjectID)
	var preHost string
	var preRequireApproval bool
	var preServiceNetwork string
	var preServiceStatus models.ServiceStatus
	if err := c.pool.QueryRow(ctx, preSQL, preArgs...).
		Scan(&preHost, &preRequireApproval, &preServiceNetwork, &preServiceStatus); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    400,
				Message: fmt.Sprintf("Service '%s' is not accessible.", params.Body.ServiceID),
			})
		}
		panic(err)
	}
	if preServiceStatus == models.ServiceStatusPENDINGDELETE {
		return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
			Code:    400,
			Message: fmt.Sprintf("Service '%s' is being deleted.", params.Body.ServiceID),
		})
	}

	client := c.neutron.ServiceClient
	// Use user supplied ProviderClient to allocate port
	if t, ok := token.(*gopherpolicy.Token); ok {
		var err error
		client, err = openstack.NewNetworkV2(t.ProviderClient, gophercloud.EndpointOpts{})
		if err != nil {
			panic(err)
		}
	}
	port, err := c.neutron.AllocateNeutronEndpointPort(ctx, &target, &endpointResponse,
		string(params.Body.ProjectID), preHost, client)
	if err != nil {
		if errors.Is(err, aerr.ErrProjectMismatch) {
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    400,
				Message: "target_port needs to be in the same project.",
			})
		}
		if errors.Is(err, aerr.ErrMissingIPAddress) {
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    400,
				Message: "target_port needs at least one IP address.",
			})
		}
		if codeError, ok := errors.AsType[gophercloud.ErrUnexpectedResponseCode](err); ok {
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    int64(codeError.GetStatusCode()),
				Message: codeError.Error(),
			})
		}
		panic(err)
	}

	owned := params.Body.Target.Port == nil

	// cleanupOwnedPort best-effort deletes a port Archer allocated itself when
	// the create fails after allocation. User-supplied ports (owned=false) are
	// the tenant's own resources and must never be deleted here.
	cleanupOwnedPort := func() {
		if owned {
			log.Infof("Deallocating port %s: %+v", port.ID, c.neutron.DeletePort(ctx, port.ID))
		}
	}

	if preServiceNetwork == port.NetworkID {
		cleanupOwnedPort()
		return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
			Code:    400,
			Message: "target_port needs to be in a different network than the service.",
		})
	}

	// Resolve the agent physical network and the network segment before the
	// write transaction. The segment lookup is usually a cache hit because
	// port allocation already fetched the network.
	var physnet pgtype.Text
	physSQL, physArgs := db.Select("physnet").
		From("agents").
		Where("host = ?", preHost).
		MustSql()
	if err = c.pool.QueryRow(ctx, physSQL, physArgs...).Scan(&physnet); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			cleanupOwnedPort()
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    400,
				Message: fmt.Sprintf("No agent found for host '%s'.", preHost),
			})
		}
		log.WithError(err).Errorf("Failed to get physical network for host '%s'", preHost)
	}
	var endpointSegmentID pgtype.Int4
	if physnet.Valid {
		// Fetch segment ID from neutron
		var seg int
		seg, err = c.neutron.GetNetworkSegment(ctx, port.NetworkID, physnet.String)
		if err != nil {
			if errors.Is(err, aerr.ErrNoPhysNetFound) {
				log.WithError(err)
				cleanupOwnedPort()
				return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
					Code:    400,
					Message: fmt.Sprintf("No segment found for network '%s' on host '%s'.", port.NetworkID, preHost),
				})
			}
			log.WithError(err).Errorf("Failed to get segment for network '%s' on host '%s'", port.NetworkID, preHost)
		} else {
			_ = endpointSegmentID.Scan(int64(seg))
		}
	}

	// Short write transaction inserting the endpoint and its port binding
	// atomically. No service-row lock is taken here: the service configuration
	// was read above and all external Neutron I/O already completed, so the
	// transaction only holds a connection for the two inserts. This keeps
	// concurrent creates of one service from serializing on a service row lock.
	// The UNIQUE(port_id) index is the final guard for two requests racing on
	// the same Neutron port: the loser's endpoint insert is rolled back together
	// with its port binding, so no orphan endpoint or endpoint_port row remains.
	tx, err := db.BeginWithLockTimeout(ctx, c.pool, c.lockTimeout)
	if err != nil {
		panic(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	status := models.EndpointStatusPENDINGCREATE
	if preRequireApproval {
		status = models.EndpointStatusPENDINGAPPROVAL
	}

	// Insert endpoint with the pre-generated id.
	sql, args := db.Insert("endpoint").
		Columns("id", "service_id", "project_id", "tags", "name", "description", "status", "connection_mirroring").
		Values(endpointID, params.Body.ServiceID, params.Body.ProjectID, internal.Unique(params.Body.Tags),
			params.Body.Name, params.Body.Description, status, params.Body.ConnectionMirroring).
		Suffix("RETURNING id, name, description, service_id, project_id, tags, created_at, updated_at, status, connection_mirroring").
		MustSql()
	if err = pgxscan.Get(ctx, tx, &endpointResponse, sql, args...); err != nil {
		panic(err)
	}

	sql, args = db.Insert("endpoint_port").
		Columns("endpoint_id", "port_id", "subnet", "network", "ip_address", "owned", "segment_id").
		Values(endpointResponse.ID, port.ID, port.FixedIPs[0].SubnetID, port.NetworkID, port.FixedIPs[0].IPAddress,
			owned, endpointSegmentID).
		Suffix("RETURNING port_id, subnet, network").
		MustSql()
	row := tx.QueryRow(ctx, sql, args...)
	if err = row.Scan(&endpointResponse.Target.Port, &endpointResponse.Target.Subnet, &endpointResponse.Target.Network); err != nil {
		if pe, ok := errors.AsType[*pgconn.PgError](err); ok && pe.Code == pgerrcode.UniqueViolation {
			// The deferred rollback undoes the endpoint row as well; the
			// winning request owns the port binding. Return an explicit 400
			// conflict instead of a 500 or an orphaned endpoint.
			return endpoint.NewPostEndpointBadRequest().WithPayload(&models.Error{
				Code:    http.StatusBadRequest,
				Message: fmt.Sprintf("Port '%s' is already used by another endpoint.", port.ID),
			})
		}
		if owned {
			log.Errorf("Deallocating port %s: %+v", port.ID, c.neutron.DeletePort(ctx, port.ID))
		}
		panic(err)
	}

	// done and done
	if err := tx.Commit(ctx); err != nil {
		if owned {
			log.Errorf("Deallocating port %s: %+v", port.ID, c.neutron.DeletePort(ctx, port.ID))
		}
		panic(err)
	}

	db.NotifyEndpoint(c.pool, preHost, endpointResponse.ID)
	if preRequireApproval && c.notifier != nil {
		c.notifier.ScheduleImmediate(c.pool, params.Body.ServiceID, &endpointResponse)
	}
	return endpoint.NewPostEndpointCreated().WithXTargetID(endpointResponse.ID).WithPayload(&endpointResponse)
}

func (c *Controller) GetEndpointEndpointIDHandler(params endpoint.GetEndpointEndpointIDParams, _ any) middleware.Responder {
	q := db.Select("endpoint.*",
		`endpoint_port.port_id AS "target.port"`,
		`endpoint_port.network AS "target.network"`,
		`endpoint_port.subnet AS "target.subnet"`,
		"host(endpoint_port.ip_address) AS ip_address").
		From("endpoint").
		Join("endpoint_port ON endpoint_port.endpoint_id = endpoint.id").
		Where("endpoint.id = ?", params.EndpointID)

	if projectId := auth.GetProjectID(params.HTTPRequest); projectId != "" {
		q = q.Where("project_id = ?", projectId)
	}

	var endpointResponse models.Endpoint
	sql, args := q.MustSql()
	if err := pgxscan.Get(params.HTTPRequest.Context(), c.pool, &endpointResponse, sql, args...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return endpoint.NewGetEndpointEndpointIDNotFound()
		}
		panic(err)
	}

	return endpoint.NewGetEndpointEndpointIDOK().WithPayload(&endpointResponse)
}

func (c *Controller) PutEndpointEndpointIDHandler(params endpoint.PutEndpointEndpointIDParams, _ any) middleware.Responder {
	u := db.Update("endpoint").
		Prefix("WITH endpoint AS (").
		Set("tags", sq.Expr("COALESCE(?, tags)", internal.UniqueOrNil(params.Body.Tags))).
		Set("name", sq.Expr("COALESCE(?, name)", params.Body.Name)).
		Set("description", sq.Expr("COALESCE(?, description)", params.Body.Description)).
		Set("connection_mirroring", sq.Expr("COALESCE(?, connection_mirroring)", params.Body.ConnectionMirroring)).
		Set("updated_at", sq.Expr("NOW()")).
		Set("status", sq.Expr("CASE WHEN status = ? THEN ? ELSE status END",
			models.EndpointStatusAVAILABLE, models.EndpointStatusPENDINGUPDATE)).
		Where("id = ?", params.EndpointID).
		Suffix("RETURNING *)")

	if projectId := auth.GetProjectID(params.HTTPRequest); projectId != "" {
		u = u.Where("project_id = ?", projectId)
	}

	q := db.Select("endpoint.*",
		`endpoint_port.port_id AS "target.port"`,
		`endpoint_port.network AS "target.network"`,
		`endpoint_port.subnet AS "target.subnet"`,
		"host(endpoint_port.ip_address) AS ip_address").
		PrefixExpr(u).
		From("endpoint").
		Join("endpoint_port ON endpoint_port.endpoint_id = endpoint.id")

	sql, args := q.MustSql()
	var endpointResponse models.Endpoint
	if err := pgxscan.Get(params.HTTPRequest.Context(), c.pool, &endpointResponse, sql, args...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return endpoint.NewPutEndpointEndpointIDNotFound().WithPayload(&models.Error{
				Code:    404,
				Message: fmt.Sprintf("Endpoint with id '%s' not found.", params.EndpointID),
			})
		}
		panic(err)
	}

	sql, args = db.Select("host").
		From("service").
		Join("endpoint ON endpoint.service_id = service.id").
		Where("endpoint.id = ?", params.EndpointID).
		MustSql()
	var host string
	if err := pgxscan.Get(params.HTTPRequest.Context(), c.pool, &host, sql, args...); err == nil {
		db.NotifyEndpoint(c.pool, host, params.EndpointID)
	}
	return endpoint.NewPutEndpointEndpointIDOK().WithPayload(&endpointResponse)
}

func (c *Controller) DeleteEndpointEndpointIDHandler(params endpoint.DeleteEndpointEndpointIDParams, _ any) middleware.Responder {
	ctx := params.HTTPRequest.Context()
	var serviceID strfmt.UUID
	var host string

	// The UPDATE is the single state transition into PENDING_DELETE. It is
	// intentionally unconditional on the current status (any live status may
	// be deleted) but scoped by id and project. The concurrent accept path is
	// status-guarded (only PENDING_APPROVAL/REJECTED match), so row-lock
	// ordering guarantees the final state is PENDING_DELETE and a racing
	// accept updates zero rows. Repeated DELETEs hit the same row and return
	// 202 again; quota usage is derived from the rows and is released exactly
	// once, when the backend agent deletes the row after cleanup.
	q := db.Update("endpoint").
		Set("status", models.EndpointStatusPENDINGDELETE).
		Set("updated_at", sq.Expr("NOW()")).
		Where("id = ?", params.EndpointID).
		Suffix("RETURNING service_id")

	if projectId := auth.GetProjectID(params.HTTPRequest); projectId != "" {
		q = q.Where("project_id = ?", projectId)
	}

	sql, args := q.MustSql()

	tx, err := db.BeginWithLockTimeout(ctx, c.pool, c.lockTimeout)
	if err != nil {
		panic(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := tx.QueryRow(ctx, sql, args...).Scan(&serviceID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return endpoint.NewDeleteEndpointEndpointIDNotFound()
		}
		if db.IsLockTimeout(err) {
			db.LogLockBlockers(ctx, c.pool, "endpoint")
		}
		panic(err)
	}

	if err := tx.QueryRow(ctx, `SELECT host FROM service WHERE id = $1`, serviceID).
		Scan(&host); err != nil {
		panic(err)
	}
	if err := tx.Commit(ctx); err != nil {
		panic(err)
	}

	db.NotifyEndpoint(c.pool, host, params.EndpointID)
	return endpoint.NewDeleteEndpointEndpointIDAccepted()
}
