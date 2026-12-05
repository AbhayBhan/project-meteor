package admin

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"projectmeteor/internal/httpapi"
)

var errMediaType = errors.New("use application/json")
var errHandled = errors.New("validation response already sent")

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	if !httpapi.IsJSONRequest(r) {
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

func writeDecodeError(w http.ResponseWriter, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.Is(err, errMediaType):
		httpapi.WriteError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Use application/json.")
	case errors.As(err, &tooBig):
		httpapi.WriteError(w, http.StatusRequestEntityTooLarge, "body_too_large", "The admin request limit is 24576 bytes.")
	default:
		httpapi.WriteError(w, http.StatusBadRequest, "invalid_json", "Supply one JSON object with the supported fields.")
	}
}

func writeNoContent(w http.ResponseWriter, err error) error {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
	}
	return err
}

func writeResult(w http.ResponseWriter, value any, err error) error {
	if err == nil {
		httpapi.WriteJSON(w, http.StatusOK, value)
	}
	return err
}
