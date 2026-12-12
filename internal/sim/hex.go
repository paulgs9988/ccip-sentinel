package sim

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

func decodeHex(value string) ([]byte, error) {
	raw, ok := strings.CutPrefix(value, "0x")
	if !ok {
		return nil, fmt.Errorf("missing 0x prefix")
	}
	if len(raw)%2 != 0 {
		return nil, fmt.Errorf("odd hex length")
	}
	decoded, err := hex.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("decode hex: %w", err)
	}
	return decoded, nil
}

func encodeHex(value []byte) string { return "0x" + hex.EncodeToString(value) }

func parseQuantity(value string) (uint64, error) {
	raw, ok := strings.CutPrefix(value, "0x")
	if !ok || raw == "" {
		return 0, fmt.Errorf("invalid quantity %q", value)
	}
	parsed, err := strconv.ParseUint(raw, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid quantity %q: %w", value, err)
	}
	return parsed, nil
}

func quantity(value uint64) string { return fmt.Sprintf("0x%x", value) }
