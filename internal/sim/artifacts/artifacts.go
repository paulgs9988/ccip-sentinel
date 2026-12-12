// Package artifacts contains the creation code used by the local simulator.
package artifacts

import (
	"embed"
	"fmt"
	"strings"
)

//go:embed *.hex
var files embed.FS

// CreationCode returns the 0x-prefixed creation code for name.
func CreationCode(name string) (string, error) {
	raw, err := files.ReadFile(name + ".hex")
	if err != nil {
		return "", fmt.Errorf("sim artifact %q: %w", name, err)
	}
	code := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(code, "0x") || len(code) <= 2 {
		return "", fmt.Errorf("sim artifact %q is malformed", name)
	}
	return code, nil
}
