package admin

import (
	"net/http"
	"strings"

	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
)

func (server Server) registerDeliveryRoutes(register registerRoute) {
	register("GET "+tenantPath+"/destinations", func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Deliveries.Destinations(r.Context(), r.PathValue("tenant"))
		return writeResult(w, value, err)
	})
	register("PUT "+tenantPath+"/destinations/{route}", func(w http.ResponseWriter, r *http.Request) error {
		var settings delivery.Settings
		if err := decodeJSON(w, r, &settings); err != nil {
			writeDecodeError(w, err)
			return errHandled
		}

		if err := settings.Validate(); err != nil {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, "invalid_destination", err.Error())
			return errHandled
		}

		value, err := server.Deliveries.Put(r.Context(), r.PathValue("tenant"), r.PathValue("route"), settings)
		return writeResult(w, value, err)
	})
	register("GET "+tenantPath+"/deliveries", func(w http.ResponseWriter, r *http.Request) error {
		eventID := r.URL.Query().Get("event_id")
		if eventID != "" && !event.ValidUUID(eventID) {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}

		value, err := server.Deliveries.Statuses(r.Context(), r.PathValue("tenant"), strings.ToLower(eventID))
		return writeResult(w, value, err)
	})
}
