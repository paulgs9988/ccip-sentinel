package main

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"testing"
)

func TestGenerateAndCheck(t *testing.T) {
	t.Parallel()
	in := t.TempDir()
	out := t.TempDir()
	contractDir := filepath.Join(in, "Example.sol")
	if err := os.Mkdir(contractDir, 0o750); err != nil {
		t.Fatal(err)
	}
	artifactPath := filepath.Join(contractDir, "Example.json")
	if err := os.WriteFile(artifactPath, []byte(`{"bytecode":{"object":"0x6001"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := generate(in, out, "Example", false); err != nil {
		t.Fatal(err)
	}
	if err := generate(in, out, "Example", true); err != nil {
		t.Fatalf("check generated artifact: %v", err)
	}
	if err := os.WriteFile(artifactPath, []byte(`{"bytecode":{"object":"0x6002"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := generate(in, out, "Example", true); err == nil {
		t.Fatal("check accepted changed creation code")
	}
}

func TestContractListMatchesConcreteSources(t *testing.T) {
	root := filepath.Clean(filepath.Join("..", "..", "..", ".."))
	sources, err := filepath.Glob(filepath.Join(root, "contracts", "src", "*.sol"))
	if err != nil {
		t.Fatal(err)
	}
	declarations := regexp.MustCompile(`(?m)^contract[[:space:]]+([A-Za-z0-9_]+)[[:space:]]`)
	var found []string
	for _, source := range sources {
		raw, err := os.ReadFile(source) // #nosec G304 -- paths come from the repository source glob.
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range declarations.FindAllSubmatch(raw, -1) {
			found = append(found, string(match[1]))
		}
	}
	sort.Strings(found)
	want := append([]string(nil), contracts...)
	sort.Strings(want)
	if !reflect.DeepEqual(found, want) {
		t.Fatalf("generator contracts = %v, concrete source contracts = %v", want, found)
	}
}

func TestCheckedArtifactsMatchFoundryOutputWhenPresent(t *testing.T) {
	root := filepath.Clean(filepath.Join("..", "..", "..", ".."))
	in := filepath.Join(root, "contracts", "out")
	if _, err := os.Stat(in); os.IsNotExist(err) {
		return
	} else if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "internal", "sim", "artifacts")
	for _, name := range contracts {
		if err := generate(in, out, name, true); err != nil {
			t.Fatalf("check %s: %v", name, err)
		}
	}
}
