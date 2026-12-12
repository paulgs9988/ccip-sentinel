package api

import (
	"encoding/hex"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var (
	decimalIDPattern       = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)
	positiveIntegerPattern = regexp.MustCompile(`^[1-9][0-9]*$`)
	timestampPattern       = regexp.MustCompile(
		`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$`,
	)
)

func rejectUnknownParameters(r *http.Request, allowed ...string) error {
	for name := range r.URL.Query() {
		if !slices.Contains(allowed, name) {
			return fmt.Errorf("unknown query parameter: %s", name)
		}
	}
	return nil
}

func singleParameter(r *http.Request, name string) (string, bool, error) {
	values, ok := r.URL.Query()[name]
	if !ok {
		return "", false, nil
	}
	if len(values) != 1 || values[0] == "" {
		return "", true, fmt.Errorf("malformed %s", name)
	}
	return values[0], true, nil
}

func pageParameters(r *http.Request) (int, string, error) {
	limit := defaultPageLimit
	value, present, err := singleParameter(r, "limit")
	if err != nil {
		return 0, "", err
	}
	if present {
		if !positiveIntegerPattern.MatchString(value) {
			return 0, "", fmt.Errorf("malformed limit")
		}
		parsed, parseErr := strconv.Atoi(value)
		if parseErr != nil || parsed < 1 || parsed > maximumPageLimit {
			return 0, "", fmt.Errorf("malformed limit")
		}
		limit = parsed
	}
	cursorValue, _, err := singleParameter(r, "cursor")
	if err != nil {
		return 0, "", err
	}
	return limit, cursorValue, nil
}

func windowParameter(r *http.Request) (int64, error) {
	value, present, err := singleParameter(r, "windowSeconds")
	if err != nil {
		return 0, err
	}
	if !present {
		return 86_400, nil
	}
	if !positiveIntegerPattern.MatchString(value) {
		return 0, fmt.Errorf("malformed windowSeconds")
	}
	parsed, parseErr := strconv.ParseInt(value, 10, 32)
	if parseErr != nil || parsed < 1 || parsed > maximumWindowSeconds {
		return 0, fmt.Errorf("malformed windowSeconds")
	}
	return parsed, nil
}

func parseSelector(value string) (core.ChainSelector, error) {
	if value == "" || value[0] == '0' || len(value) > 20 {
		return 0, fmt.Errorf("malformed chain selector")
	}
	selector, err := core.ParseChainSelector(value)
	if err != nil || selector == 0 || selector.String() != value {
		return 0, fmt.Errorf("malformed chain selector")
	}
	return selector, nil
}

func selectorParameter(r *http.Request, name string) (*core.ChainSelector, error) {
	value, present, err := singleParameter(r, name)
	if err != nil || !present {
		return nil, err
	}
	selector, err := parseSelector(value)
	if err != nil {
		return nil, fmt.Errorf("malformed %s", name)
	}
	return &selector, nil
}

func parseDecimalID(value string) (int64, error) {
	if !decimalIDPattern.MatchString(value) {
		return 0, fmt.Errorf("malformed decimal id")
	}
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("malformed decimal id")
	}
	return id, nil
}

func parseHash(value string) ([]byte, error) {
	if len(value) != 66 || !strings.HasPrefix(value, "0x") || strings.ToLower(value) != value {
		return nil, fmt.Errorf("malformed hash")
	}
	decoded, err := hex.DecodeString(value[2:])
	if err != nil || len(decoded) != 32 {
		return nil, fmt.Errorf("malformed hash")
	}
	return decoded, nil
}

func parseAddress(value string) ([]byte, error) {
	if len(value) != 42 || !strings.HasPrefix(value, "0x") || strings.ToLower(value) != value {
		return nil, fmt.Errorf("malformed address")
	}
	decoded, err := hex.DecodeString(value[2:])
	if err != nil || len(decoded) != 20 {
		return nil, fmt.Errorf("malformed address")
	}
	return decoded, nil
}

func parseHexBytes(value string) ([]byte, error) {
	if !strings.HasPrefix(value, "0x") || strings.ToLower(value) != value || len(value)%2 != 0 {
		return nil, fmt.Errorf("malformed hex bytes")
	}
	decoded, err := hex.DecodeString(value[2:])
	if err != nil {
		return nil, fmt.Errorf("malformed hex bytes")
	}
	return decoded, nil
}

func parseTimestamp(value string) (time.Time, error) {
	if !timestampPattern.MatchString(value) {
		return time.Time{}, fmt.Errorf("malformed timestamp")
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("malformed timestamp")
	}
	return parsed, nil
}

func repeatedEnum(r *http.Request, name string, allowed []string) ([]string, error) {
	values, ok := r.URL.Query()[name]
	if !ok {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" || !slices.Contains(allowed, value) {
			return nil, fmt.Errorf("malformed %s", name)
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	slices.Sort(result)
	return result, nil
}
