package admin

import (
	"net/http"
	"strings"

	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
)

func (server Server) registerResultRoutes(register registerRoute) {
	register("GET "+tenantPath+"/events/{event}", func(w http.ResponseWriter, r *http.Request) error {
		eventID := r.PathValue("event")
		if !event.ValidUUID(eventID) {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}

		value, err := server.Deliveries.History(r.Context(), r.PathValue("tenant"), strings.ToLower(eventID))
		return writeResult(w, value, err)
	})
	register("GET "+tenantPath+"/failures", func(w http.ResponseWriter, r *http.Request) error {
		value, err := server.Deliveries.Failures(r.Context(), r.PathValue("tenant"))
		return writeResult(w, value, err)
	})
	replays := make(chan struct{}, 4)
	register("POST "+tenantPath+"/failures/{event}/replay", func(w http.ResponseWriter, r *http.Request) error {
		tenantID, eventID := r.PathValue("tenant"), strings.ToLower(r.PathValue("event"))
		if !event.ValidUUID(eventID) {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_event_id", "Supply a valid event UUID.")
			return errHandled
		}

		select {
		case replays <- struct{}{}:
			defer func() { <-replays }()
		default:
			httpapi.WriteError(w, http.StatusTooManyRequests, "busy", "Too many replays are open.")
			return errHandled
		}

		position, err := server.Deliveries.ReplaySource(r.Context(), tenantID, eventID)
		if err != nil {
			return err
		}

		if err := server.Replay(r.Context(), position, tenantID, eventID); err != nil {
			return err
		}

		server.Logger.Info("processing replay acknowledged", "tenant", tenantID, "event_id", eventID,
			"partition", position.Partition, "offset", position.Offset)
		httpapi.WriteJSON(w, http.StatusAccepted, map[string]string{"event_id": eventID})
		return nil
	})
	register("GET "+tenantPath+"/aggregates", func(w http.ResponseWriter, r *http.Request) error {
		pipelineID := r.URL.Query().Get("pipeline")
		if pipelineID != "" && !event.ValidID(pipelineID) {
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_pipeline_id", "Supply a valid pipeline ID.")
			return errHandled
		}

		value, err := server.Aggregates.Windows(r.Context(), r.PathValue("tenant"), pipelineID)
		return writeResult(w, value, err)
	})
}
