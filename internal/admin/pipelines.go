package admin

import (
	"encoding/json"
	"net/http"
	"strconv"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
	"projectmeteor/internal/pipeline"
)

const (
	pipelinesPath = tenantPath + "/pipelines"
	pipelinePath  = pipelinesPath + "/{pipeline}"
)

func (server Server) registerPipelineRoutes(register registerRoute) {
	register("GET "+pipelinesPath, func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Catalog.Pipelines(r.Context(), r.PathValue("tenant"))
		return writeResult(w, value, err)
	})
	register("GET "+pipelinePath, func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Catalog.Pipeline(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"))
		return writeResult(w, value, err)
	})
	register("PUT "+pipelinePath, func(w http.ResponseWriter, r *http.Request) error {
		var draft struct {
			EventType     string          `json:"event_type"`
			SchemaVersion int             `json:"schema_version"`
			Program       json.RawMessage `json:"program"`
		}
		if err := decodeJSON(w, r, &draft); err != nil {
			writeDecodeError(w, err)
			return errHandled
		}

		if !event.ValidID(draft.EventType) || !event.ValidSchemaVersion(draft.SchemaVersion) {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, "invalid_schema_key", "Supply a valid event type and positive schema version.")
			return errHandled
		}

		if _, err := pipeline.Parse(draft.Program); err != nil {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, "invalid_program", err.Error())
			return errHandled
		}

		entry := catalog.Pipeline{
			ID:            r.PathValue("pipeline"),
			EventType:     draft.EventType,
			SchemaVersion: draft.SchemaVersion,
			Draft:         draft.Program,
		}
		return writeNoContent(w, server.Catalog.PutPipeline(r.Context(), r.PathValue("tenant"), entry))
	})
	register("DELETE "+pipelinePath, func(w http.ResponseWriter, r *http.Request) error {
		return writeNoContent(w, server.Catalog.DeleteDraft(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline")))
	})
	register("POST "+pipelinePath+"/publish", func(w http.ResponseWriter, r *http.Request) error {
		version, err := server.Catalog.Publish(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"))
		if err != nil {
			return err
		}

		httpapi.WriteJSON(w, http.StatusCreated, map[string]int{"version": version})
		return nil
	})
	for operation, paused := range map[string]bool{"pause": true, "resume": false} {
		register("POST "+pipelinePath+"/"+operation, func(w http.ResponseWriter, r *http.Request) error {
			return writeNoContent(w, server.Catalog.Pause(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"), paused))
		})
	}

	register("GET "+pipelinePath+"/versions/{version}", func(w http.ResponseWriter, r *http.Request) error {
		version, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
		if err != nil || version < 1 {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_version", "Supply a positive pipeline version.")
			return nil
		}

		value, err := server.Catalog.Program(r.Context(), r.PathValue("tenant"), r.PathValue("pipeline"), int(version))
		return writeResult(w, value, err)
	})
}
