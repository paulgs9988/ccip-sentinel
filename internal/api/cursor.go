package api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type cursor struct {
	Version  int      `json:"v"`
	Endpoint string   `json:"e"`
	Digest   string   `json:"d"`
	Key      []string `json:"k"`
}

func digestFilters(endpoint string, filters any) (string, error) {
	body, err := json.Marshal(struct {
		Endpoint string `json:"endpoint"`
		Filters  any    `json:"filters"`
	}{Endpoint: endpoint, Filters: filters})
	if err != nil {
		return "", fmt.Errorf("marshal cursor filters: %w", err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func encodeCursor(endpoint, digest string, key ...string) (string, error) {
	body, err := json.Marshal(cursor{Version: 1, Endpoint: endpoint, Digest: digest, Key: key})
	if err != nil {
		return "", fmt.Errorf("marshal cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(body), nil
}

func decodeCursor(value, endpoint, digest string) ([]string, error) {
	body, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("malformed cursor")
	}
	var decoded cursor
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("malformed cursor")
	}
	if decoded.Version != 1 || decoded.Endpoint != endpoint || len(decoded.Key) != 2 {
		return nil, fmt.Errorf("malformed cursor")
	}
	if decoded.Digest != digest {
		return nil, fmt.Errorf("cursor was issued for other filters")
	}
	return decoded.Key, nil
}
