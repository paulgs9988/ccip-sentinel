//go:build e2e

package sim_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	localsim "github.com/paulgs9988/ccip-sentinel/internal/sim"
)

type testNode struct {
	client *localsim.Client
	cmd    *exec.Cmd
	output bytes.Buffer
	url    string
}

func startNode(t *testing.T, chainID uint64, seed uint64) *testNode {
	t.Helper()
	binary := findAnvil(t)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	node := &testNode{}
	// #nosec G204 -- binary is resolved by the explicit ANVIL contract or trusted local installation.
	node.cmd = exec.CommandContext(t.Context(), binary, "--host", "127.0.0.1", "--port", strconv.Itoa(port), "--chain-id", strconv.FormatUint(chainID, 10), "--slots-in-an-epoch", "1", "--silent")
	node.cmd.Stdout = &node.output
	node.cmd.Stderr = &node.output
	if err := node.cmd.Start(); err != nil {
		t.Fatalf("start anvil: %v", err)
	}
	t.Cleanup(func() {
		if node.cmd.Process != nil {
			_ = node.cmd.Process.Kill()
			_ = node.cmd.Wait()
		}
	})
	clock := core.SystemClock{}
	node.url = fmt.Sprintf("http://127.0.0.1:%d", port)
	// #nosec G404 -- this test requires a deterministic source.
	node.client, err = localsim.NewClient(node.url, []uint64{chainID}, clock, rand.New(rand.NewPCG(seed, seed+1)))
	if err != nil {
		t.Fatal(err)
	}
	for range 300 {
		if _, err := node.client.Block(t.Context(), "latest"); err == nil {
			return node
		}
		if err := clock.Sleep(t.Context(), 10*time.Millisecond); err != nil {
			t.Fatalf("wait for anvil: %v", err)
		}
	}
	t.Fatalf("anvil did not become ready: %s", node.output.String())
	return nil
}

func findAnvil(t *testing.T) string {
	t.Helper()
	if configured := os.Getenv("ANVIL"); configured != "" {
		// #nosec G703 -- ANVIL explicitly names the executable the test must use.
		if info, err := os.Stat(configured); err != nil || info.IsDir() {
			t.Fatalf("ANVIL %q is not an executable file", configured)
		}
		return configured
	}
	if found, err := exec.LookPath("anvil"); err == nil {
		return found
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("locate anvil: %v", err)
	}
	fallback := filepath.Join(home, ".foundry", "bin", "anvil")
	if info, err := os.Stat(fallback); err != nil || info.IsDir() {
		t.Fatalf("anvil not found on PATH or at %s", fallback)
	}
	return fallback
}

func blockTag(number uint64) string { return fmt.Sprintf("0x%x", number) }

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func call(ctx context.Context, t *testing.T, client *localsim.Client, address core.Address, data []byte, block string) []byte {
	t.Helper()
	raw, err := client.Call(ctx, address, data, block)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
