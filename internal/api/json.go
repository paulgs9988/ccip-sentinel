package api

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"
)

const notice = "CCIP Sentinel is an independent open-source project and is not affiliated with Chainlink Labs."

type object = map[string]any

type problem struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Detail    string `json:"detail,omitempty"`
	Instance  string `json:"instance,omitempty"`
	RequestID string `json:"requestId"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeProblem(w http.ResponseWriter, r *http.Request, requestID string, status int, detail string) {
	title := http.StatusText(status)
	if title == "" {
		title = "Error"
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem{
		Type:      "about:blank",
		Title:     title,
		Status:    status,
		Detail:    detail,
		Instance:  r.URL.Path,
		RequestID: requestID,
	})
}

func timestamp(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }

func nullableTimestamp(value *time.Time) any {
	if value == nil {
		return nil
	}
	return timestamp(*value)
}

func hexBytes(value []byte) string { return "0x" + hex.EncodeToString(value) }

func nullableHex(value []byte) any {
	if value == nil {
		return nil
	}
	return hexBytes(value)
}
