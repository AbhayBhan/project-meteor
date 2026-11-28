package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

func ValidToken(token string) bool {
	return len(token) >= 24 && !strings.ContainsAny(token, " \t\r\n")
}

func Bearer(token string) func(*http.Request) bool {
	expected := sha256.Sum256([]byte(token))
	return func(r *http.Request) bool {
		scheme, credential, found := strings.Cut(r.Header.Get("Authorization"), " ")
		provided := sha256.Sum256([]byte(credential))
		return found && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare(expected[:], provided[:]) == 1
	}
}
