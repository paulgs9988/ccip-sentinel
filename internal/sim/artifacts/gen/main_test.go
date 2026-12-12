package main

import (
	"os"
	"path/filepath"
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
