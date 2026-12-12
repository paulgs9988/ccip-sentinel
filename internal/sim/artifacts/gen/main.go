// Command gen extracts deterministic contract creation code from Foundry output.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var contracts = []string{
	"SimExecuteForwarder",
	"SimFeeQuoter",
	"SimOffRamp16",
	"SimOffRamp20",
	"SimOnRamp16",
	"SimOnRamp20",
	"SimRMN",
	"SimReceiver",
	"SimRouter",
}

type artifact struct {
	Bytecode struct {
		Object string `json:"object"`
	} `json:"bytecode"`
}

func main() {
	in := flag.String("in", "contracts/out", "Foundry output directory")
	out := flag.String("out", "internal/sim/artifacts", "artifact output directory")
	check := flag.Bool("check", false, "check generated files without writing")
	flag.Parse()
	if flag.NArg() != 0 {
		fatalf("unexpected arguments: %s", strings.Join(flag.Args(), " "))
	}
	for _, name := range contracts {
		if err := generate(*in, *out, name, *check); err != nil {
			fatalf("%v", err)
		}
	}
}

func generate(in, out, name string, check bool) error {
	source := filepath.Join(in, name+".sol", name+".json")
	raw, err := os.ReadFile(source) // #nosec G304 -- the operator explicitly supplies the Foundry output path.
	if err != nil {
		return fmt.Errorf("read %s: %w", source, err)
	}
	var found artifact
	if err := json.Unmarshal(raw, &found); err != nil {
		return fmt.Errorf("decode %s: %w", source, err)
	}
	code := strings.TrimPrefix(found.Bytecode.Object, "0x")
	if code == "" || len(code)%2 != 0 {
		return fmt.Errorf("%s has invalid creation code", source)
	}
	generated := []byte("0x" + strings.ToLower(code) + "\n")
	target := filepath.Join(out, name+".hex")
	if check {
		current, err := os.ReadFile(target) // #nosec G304 -- the operator explicitly supplies the generated output path.
		if err != nil {
			return fmt.Errorf("read generated %s: %w", target, err)
		}
		if !bytes.Equal(current, generated) {
			return fmt.Errorf("generated artifact differs: %s", target)
		}
		return nil
	}
	if err := os.MkdirAll(out, 0o750); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	if err := os.WriteFile(target, generated, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", target, err)
	}
	return nil
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "sim artifacts: "+format+"\n", args...)
	os.Exit(1)
}
