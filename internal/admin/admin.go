package admin

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/auth"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/pipeline"
)

const (
	adminPath  = "/api/v1/admin"
	tenantPath = adminPath + "/tenants/{tenant}"
)

type routeHandler func(http.ResponseWriter, *http.Request) error
type registerRoute func(string, routeHandler)

// Server handles catalog changes and tenant-scoped operational reads.
type Server struct {
	Catalog      catalog.Store
	Deliveries   delivery.Store
	Aggregates   aggregation.Store
	SystemTenant string
	Replay       func(context.Context, pipeline.Source, string, string) error
	Logger       *slog.Logger
}

func (server Server) Handler(adminToken, viewerToken string) http.Handler {
	mux := http.NewServeMux()
	isAdmin := auth.Bearer(adminToken)
	checkViewerToken := auth.Bearer(viewerToken)
	isViewer := func(r *http.Request) bool {
		return viewerToken != "" && checkViewerToken(r)
	}
	register := func(pattern string, action routeHandler) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			viewer := isViewer(r)
			if !viewer && !isAdmin(r) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				httpapi.WriteError(w, http.StatusUnauthorized, "unauthorized", "Supply a valid admin credential.")
				return
			}

			if viewer && r.Method != http.MethodGet && r.Method != http.MethodHead {
				httpapi.WriteError(w, http.StatusForbidden, "read_only", "This credential can view configuration and results.")
				return
			}

			for _, param := range []string{"tenant", "pipeline", "route"} {
				if value := r.PathValue(param); value != "" && !event.ValidID(value) {
					httpapi.WriteError(w, http.StatusBadRequest, "invalid_id", "Use a lowercase catalog identifier of up to 64 characters.")
					return
				}
			}
			if server.SystemTenant != "" && r.PathValue("tenant") == server.SystemTenant {
				httpapi.WriteError(w, http.StatusNotFound, "not_found", "Catalog entry not found.")
				return
			}

			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			switch err := action(w, r.WithContext(ctx)); {
			case errors.Is(err, errHandled):
			case err == nil:
				if r.Method != http.MethodGet && r.Method != http.MethodHead {
					server.Logger.Info("catalog change", "operation", pattern, "tenant", r.PathValue("tenant"), "pipeline", r.PathValue("pipeline"))
				}
			case errors.Is(err, pgx.ErrNoRows):
				httpapi.WriteError(w, http.StatusNotFound, "not_found", "Catalog entry not found.")
			case errors.Is(err, catalog.ErrConflict):
				httpapi.WriteError(w, http.StatusConflict, "conflict", "The catalog entry already exists, its dependency is missing, or its state prevents this change.")
			case errors.Is(err, kafka.ErrReplayUnavailable):
				httpapi.WriteError(w, http.StatusConflict, "replay_unavailable", "The original event is unavailable or has no published binding.")
			default:
				server.Logger.Error("catalog request failed", "operation", pattern, "error", err)
				httpapi.WriteError(w, http.StatusServiceUnavailable, "catalog_unavailable", "Could not complete the catalog operation.")
			}
		})
	}
	register("GET "+adminPath+"/access", func(w http.ResponseWriter, r *http.Request) error {
		role := "administrator"
		if isViewer(r) {
			role = "viewer"
		}

		httpapi.WriteJSON(w, http.StatusOK, map[string]string{"role": role})
		return nil
	})
	register("GET "+adminPath+"/tenants", func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Catalog.Tenants(r.Context(), server.SystemTenant)
		return writeResult(w, value, err)
	})
	register("PUT "+tenantPath, func(w http.ResponseWriter, r *http.Request) error {
		return writeNoContent(w, server.Catalog.PutTenant(r.Context(), r.PathValue("tenant")))
	})
	server.registerSchemaRoutes(register)
	server.registerPipelineRoutes(register)
	server.registerDeliveryRoutes(register)
	server.registerResultRoutes(register)
	return mux
}
