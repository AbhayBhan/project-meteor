package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/auth"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/local"
	"projectmeteor/internal/pipeline"
)

func Handler(store catalog.Store, token, viewerToken string, source kafka.Input, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	tenant := "/api/v1/admin/tenants/{tenant}"
	pipelines := tenant + "/pipelines"
	id := pipelines + "/{pipeline}"
	secure := auth.Bearer(token)
	view := auth.Bearer(viewerToken)
	register := func(pattern string, action func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			viewer := viewerToken != "" && view(r)
			if !viewer && !secure(r) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				reject(w, http.StatusUnauthorized, "unauthorized", "Supply a valid admin credential.")
				return
			}
			if viewer && r.Method != http.MethodGet && r.Method != http.MethodHead {
				reject(w, http.StatusForbidden, "read_only", "This credential can view configuration and results.")
				return
			}
			for _, param := range []string{"tenant", "pipeline", "route"} {
				if value := r.PathValue(param); value != "" && !event.ValidID(value) {
					reject(w, http.StatusBadRequest, "invalid_id", "Use a lowercase catalog identifier of up to 64 characters.")
					return
				}
			}
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			switch err := action(w, r.WithContext(ctx)); {
			case errors.Is(err, errHandled):
			case err == nil:
				if r.Method != http.MethodGet && r.Method != http.MethodHead {
					logger.Info("catalog change", "operation", pattern, "tenant", r.PathValue("tenant"), "pipeline", r.PathValue("pipeline"))
				}
			case errors.Is(err, pgx.ErrNoRows):
				reject(w, http.StatusNotFound, "not_found", "Catalog entry not found.")
			case errors.Is(err, catalog.ErrConflict):
				reject(w, http.StatusConflict, "conflict", "The catalog entry already exists, its dependency is missing, or its state prevents this change.")
			case errors.Is(err, kafka.ErrReplayUnavailable):
				reject(w, http.StatusConflict, "replay_unavailable", "The original event is unavailable or has no published binding.")
			default:
				logger.Error("catalog request failed", "operation", pattern, "error", err)
				reject(w, http.StatusServiceUnavailable, "catalog_unavailable", "Could not complete the catalog operation.")
			}
		})
	}
	register("GET /api/v1/admin/access", func(w http.ResponseWriter, r *http.Request) error {
		role := "administrator"
		if viewerToken != "" && view(r) {
			role = "viewer"
		}
		write(w, http.StatusOK, map[string]string{"role": role})
		return nil
	})
	register("GET /api/v1/admin/tenants", func(w http.ResponseWriter, r *http.Request) error {
		value, err := store.Tenants(r.Context())
		return result(w, value, err)
	})
	register("PUT "+tenant, func(w http.ResponseWriter, r *http.Request) error {
		return noContent(w, store.PutTenant(r.Context(), r.PathValue("tenant")))
	})
	register("GET "+tenant+"/schemas", func(w http.ResponseWriter, r *http.Request) error {
		value, err := store.Schemas(r.Context(), r.PathValue("tenant"))
		return result(w, value, err)
	})
	register("POST "+tenant+"/schemas", func(w http.ResponseWriter, r *http.Request) error {
		var schema catalog.Schema
		if err := decode(w, r, &schema); err != nil {
			deny(w, err)
			return errHandled
		}
		if !event.ValidID(schema.EventType) || schema.Version <= 0 || schema.Version > 2147483647 {
			reject(w, http.StatusUnprocessableEntity, "invalid_schema_key", "Supply a valid event type and positive schema version.")
			return errHandled
		}
		if _, err := event.CompileSchema(schema.Document); err != nil {
			reject(w, http.StatusUnprocessableEntity, "invalid_schema", "Supply a self-contained JSON Schema.")
			return errHandled
		}
		if err := store.PutSchema(r.Context(), r.PathValue("tenant"), schema); err != nil {
			return err
		}
		write(w, http.StatusCreated, schema)
		return nil
	})
	register("GET "+pipelines, func(w http.ResponseWriter, r *http.Request) error {
		value, err := store.Pipelines(r.Context(), r.PathValue("tenant"))
		return result(w, value, err)
	})
	register("GET "+id, func(w http.ResponseWriter, r *http.Request) error {
		value, err := store.Pipeline(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"))
		return result(w, value, err)
	})
	register("PUT "+id, func(w http.ResponseWriter, r *http.Request) error {
		var draft struct {
			EventType     string          `json:"event_type"`
			SchemaVersion int             `json:"schema_version"`
			Program       json.RawMessage `json:"program"`
		}
		if err := decode(w, r, &draft); err != nil {
			deny(w, err)
			return errHandled
		}
		if !event.ValidID(draft.EventType) || draft.SchemaVersion <= 0 || draft.SchemaVersion > 2147483647 {
			reject(w, http.StatusUnprocessableEntity, "invalid_schema_key", "Supply a valid event type and positive schema version.")
			return errHandled
		}
		if _, err := pipeline.Parse(draft.Program); err != nil {
			reject(w, http.StatusUnprocessableEntity, "invalid_program", err.Error())
			return errHandled
		}
		p := catalog.Pipeline{ID: r.PathValue("pipeline"), EventType: draft.EventType, SchemaVersion: draft.SchemaVersion, Draft: draft.Program}
		return noContent(w, store.PutPipeline(r.Context(), r.PathValue("tenant"), p))
	})
	register("DELETE "+id, func(w http.ResponseWriter, r *http.Request) error {
		return noContent(w, store.DeleteDraft(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline")))
	})
	register("POST "+id+"/publish", func(w http.ResponseWriter, r *http.Request) error {
		version, err := store.Publish(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"))
		if err != nil {
			return err
		}
		write(w, http.StatusCreated, map[string]int{"version": version})
		return nil
	})
	for operation, paused := range map[string]bool{"pause": true, "resume": false} {
		register("POST "+id+"/"+operation, func(w http.ResponseWriter, r *http.Request) error {
			return noContent(w, store.Pause(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"), paused))
		})
	}
	register("GET "+id+"/versions/{version}", func(w http.ResponseWriter, r *http.Request) error {
		version, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
		if err != nil || version < 1 {
			reject(w, http.StatusBadRequest, "invalid_version", "Supply a positive pipeline version.")
			return nil
		}
		value, err := store.Program(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"), int(version))
		return result(w, value, err)
	})
	deliveries := delivery.Store{DB: store.DB}
	register("GET "+tenant+"/destinations", func(w http.ResponseWriter, r *http.Request) error {
		value, err := deliveries.Destinations(r.Context(), r.PathValue("tenant"))
		return result(w, value, err)
	})
	register("PUT "+tenant+"/destinations/{route}", func(w http.ResponseWriter, r *http.Request) error {
		var settings delivery.Settings
		if err := decode(w, r, &settings); err != nil {
			deny(w, err)
			return errHandled
		}
		if err := settings.Validate(); err != nil {
			reject(w, http.StatusUnprocessableEntity, "invalid_destination", err.Error())
			return errHandled
		}
		value, err := deliveries.Put(r.Context(), r.PathValue("tenant"), r.PathValue("route"), settings)
		return result(w, value, err)
	})
	register("GET "+tenant+"/deliveries", func(w http.ResponseWriter, r *http.Request) error {
		eventID := r.URL.Query().Get("event_id")
		if eventID != "" && !event.ValidUUID(eventID) {
			reject(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}
		value, err := deliveries.Statuses(r.Context(), r.PathValue("tenant"), strings.ToLower(eventID))
		return result(w, value, err)
	})
	register("GET "+tenant+"/events/{event}", func(w http.ResponseWriter, r *http.Request) error {
		id := r.PathValue("event")
		if !event.ValidUUID(id) {
			reject(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}
		value, err := deliveries.History(r.Context(), r.PathValue("tenant"), strings.ToLower(id))
		return result(w, value, err)
	})
	register("GET "+tenant+"/failures", func(w http.ResponseWriter, r *http.Request) error {
		value, err := deliveries.Failures(r.Context(), r.PathValue("tenant"))
		return result(w, value, err)
	})
	replays := make(chan struct{}, 4)
	register("POST "+tenant+"/failures/{event}/replay", func(w http.ResponseWriter, r *http.Request) error {
		tenantID, id := r.PathValue("tenant"), strings.ToLower(r.PathValue("event"))
		if !event.ValidUUID(id) {
			reject(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}
		select {
		case replays <- struct{}{}:
			defer func() { <-replays }()
		default:
			reject(w, http.StatusTooManyRequests, "busy", "Too many replays are open.")
			return errHandled
		}
		position, err := deliveries.ReplaySource(r.Context(), tenantID, id)
		if err != nil {
			return err
		}
		broker, _ := local.Input()
		if err := source.Replay(r.Context(), broker, position, tenantID, id); err != nil {
			return err
		}
		logger.Info("processing replay acknowledged", "tenant", tenantID, "event_id", id,
			"partition", position.Partition, "offset", position.Offset)
		write(w, http.StatusAccepted, map[string]string{"event_id": id})
		return nil
	})
	windows := aggregation.Store{DB: store.DB, Group: local.AggregationGroup()}
	register("GET "+tenant+"/aggregates", func(w http.ResponseWriter, r *http.Request) error {
		pipelineID := r.URL.Query().Get("pipeline")
		if pipelineID != "" && !event.ValidID(pipelineID) {
			reject(w, http.StatusBadRequest, "invalid_pipeline_id", "Supply a valid pipeline ID.")
			return errHandled
		}
		value, err := windows.Windows(r.Context(), r.PathValue("tenant"), pipelineID)
		return result(w, value, err)
	})
	return mux
}

var errMediaType = errors.New("use application/json")
var errHandled = errors.New("validation response already sent")

func decode(w http.ResponseWriter, r *http.Request, target any) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return errMediaType
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 24<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("multiple JSON values")
	}
	return nil
}

func deny(w http.ResponseWriter, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.Is(err, errMediaType):
		reject(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Use application/json.")
	case errors.As(err, &tooBig):
		reject(w, http.StatusRequestEntityTooLarge, "body_too_large", "The admin request limit is 24576 bytes.")
	default:
		reject(w, http.StatusBadRequest, "invalid_json", "Supply one JSON object with the supported fields.")
	}
}

func noContent(w http.ResponseWriter, err error) error {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
	}
	return err
}

func result(w http.ResponseWriter, value any, err error) error {
	if err == nil {
		write(w, http.StatusOK, value)
	}
	return err
}

func reject(w http.ResponseWriter, status int, code, message string) {
	write(w, status, map[string]string{"code": code, "message": message})
}

func write(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
