package admin

import (
	"net/http"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
)

func (server Server) registerSchemaRoutes(register registerRoute) {
	register("GET "+tenantPath+"/schemas", func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Catalog.Schemas(r.Context(), r.PathValue("tenant"))
		return writeResult(w, value, err)
	})
	register("POST "+tenantPath+"/schemas", func(w http.ResponseWriter, r *http.Request) error {
		var schema catalog.Schema
		if err := decodeJSON(w, r, &schema); err != nil {
			writeDecodeError(w, err)
			return errHandled
		}

		if !event.ValidID(schema.EventType) || !event.ValidSchemaVersion(schema.Version) {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, "invalid_schema_key", "Supply a valid event type and positive schema version.")
			return errHandled
		}

		if _, err := event.CompileSchema(schema.Document); err != nil {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, "invalid_schema", "Supply a self-contained JSON Schema.")
			return errHandled
		}

		if err := server.Catalog.PutSchema(r.Context(), r.PathValue("tenant"), schema); err != nil {
			return err
		}

		httpapi.WriteJSON(w, http.StatusCreated, schema)
		return nil
	})
}
