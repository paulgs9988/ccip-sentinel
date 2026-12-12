package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Client is a guarded JSON-RPC connection to one local development node.
type Client struct {
	url     string
	allowed map[uint64]struct{}
	clock   core.Clock
	random  *rand.Rand
	http    *http.Client

	mu      sync.Mutex
	nextID  uint64
	guarded bool
	chainID uint64
	from    core.Address
}

// NewClient constructs a client. The chain id is deliberately checked at the
// first write, immediately before eth_accounts and eth_sendTransaction.
func NewClient(url string, developmentChainIDs []uint64, clock core.Clock, random *rand.Rand) (*Client, error) {
	if url == "" {
		return nil, errors.New("sim: node URL is empty")
	}
	if clock == nil {
		return nil, errors.New("sim: clock is nil")
	}
	if random == nil {
		return nil, errors.New("sim: random source is nil")
	}
	allowed := make(map[uint64]struct{}, len(developmentChainIDs))
	for _, id := range developmentChainIDs {
		allowed[id] = struct{}{}
	}
	return &Client{url: url, allowed: allowed, clock: clock, random: random, http: &http.Client{}}, nil
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      uint64          `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

func (e *rpcError) Error() string {
	if len(e.Data) == 0 {
		return fmt.Sprintf("JSON-RPC %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("JSON-RPC %d: %s (%s)", e.Code, e.Message, e.Data)
}

func (c *Client) rpc(ctx context.Context, method string, params any, result any) error {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	c.mu.Unlock()
	payload, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return fmt.Errorf("sim: encode %s: %w", method, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("sim: create %s request: %w", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("sim: %s: %w", method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return fmt.Errorf("sim: read %s response: %w", method, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("sim: %s HTTP %s: %s", method, resp.Status, body)
	}
	var decoded rpcResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return fmt.Errorf("sim: decode %s response: %w", method, err)
	}
	if decoded.Error != nil {
		return fmt.Errorf("sim: %s: %w", method, decoded.Error)
	}
	if result != nil {
		if err := json.Unmarshal(decoded.Result, result); err != nil {
			return fmt.Errorf("sim: decode %s result: %w", method, err)
		}
	}
	return nil
}

func (c *Client) guard(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.guarded {
		return nil
	}
	var chainHex string
	if err := c.rpcLocked(ctx, "eth_chainId", []any{}, &chainHex); err != nil {
		return err
	}
	chainID, err := parseQuantity(chainHex)
	if err != nil {
		return fmt.Errorf("sim: eth_chainId: %w", err)
	}
	if _, ok := c.allowed[chainID]; !ok {
		return fmt.Errorf("sim: refusing write to chain id %d: not in caller's development chain ids", chainID)
	}
	var accounts []string
	if err := c.rpcLocked(ctx, "eth_accounts", []any{}, &accounts); err != nil {
		return err
	}
	if len(accounts) == 0 {
		return errors.New("sim: development node has no unlocked account")
	}
	from, err := core.ParseAddress(accounts[0])
	if err != nil {
		return fmt.Errorf("sim: first eth_accounts entry: %w", err)
	}
	c.chainID = chainID
	c.from = from
	c.guarded = true
	return nil
}

// rpcLocked is rpc for callers holding c.mu.
func (c *Client) rpcLocked(ctx context.Context, method string, params any, result any) error {
	c.nextID++
	id := c.nextID
	payload, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return fmt.Errorf("sim: encode %s: %w", method, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("sim: create %s request: %w", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("sim: %s: %w", method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return fmt.Errorf("sim: read %s response: %w", method, err)
	}
	var decoded rpcResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return fmt.Errorf("sim: decode %s response: %w", method, err)
	}
	if decoded.Error != nil {
		return fmt.Errorf("sim: %s: %w", method, decoded.Error)
	}
	if result != nil {
		if err := json.Unmarshal(decoded.Result, result); err != nil {
			return fmt.Errorf("sim: decode %s result: %w", method, err)
		}
	}
	return nil
}

type transactionRequest struct {
	From  string `json:"from,omitempty"`
	To    string `json:"to,omitempty"`
	Data  string `json:"data"`
	Value string `json:"value,omitempty"`
	Gas   string `json:"gas,omitempty"`
}

func (c *Client) transact(ctx context.Context, to *core.Address, data []byte) (Receipt, error) {
	if err := c.guard(ctx); err != nil {
		return Receipt{}, err
	}
	tx := transactionRequest{From: c.from.Hex(), Data: encodeHex(data), Gas: quantity(30_000_000)}
	if to != nil {
		tx.To = to.Hex()
	}
	var hash string
	if err := c.rpc(ctx, "eth_sendTransaction", []any{tx}, &hash); err != nil {
		return Receipt{}, err
	}
	receipt, err := c.waitReceipt(ctx, hash)
	if err != nil && to != nil {
		var ignored string
		if callErr := c.rpc(ctx, "eth_call", []any{tx, "latest"}, &ignored); callErr != nil {
			return receipt, fmt.Errorf("sim: transaction and replayed call failed: %w", errors.Join(err, callErr))
		}
	}
	return receipt, err
}

// Call makes a read-only contract call at block, which may be a tag or hex quantity.
func (c *Client) Call(ctx context.Context, address core.Address, data []byte, block string) ([]byte, error) {
	var result string
	if err := c.rpc(ctx, "eth_call", []any{transactionRequest{To: address.Hex(), Data: encodeHex(data)}, block}, &result); err != nil {
		return nil, err
	}
	return decodeHex(result)
}
