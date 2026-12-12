package lifecycle

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestCommitRootCandidatePlanUsesBoundedSequenceIndex(t *testing.T) {
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 201, Selector: 2001, Name: "plan-source"})
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 202, Selector: 2002, Name: "plan-dest"})
	ctx := context.Background()
	const rows = 30_000
	if _, err := pool.Exec(ctx, `
INSERT INTO messages (
 message_id, state, version, source_selector, dest_selector, sequence_number,
 send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash,
 sent_at, onramp, finality_mode, ordering_time, created_at, updated_at
)
SELECT decode(lpad(to_hex(g),64,'0'),'hex'), 'sent', '1.6', 2001, 2002, g,
       201, g, decode(lpad(to_hex(g+100000),64,'0'),'hex'), 0,
       decode(lpad(to_hex(g+200000),64,'0'),'hex'), $1,
       decode(repeat('11',20),'hex'), 'finalized', $1, $1, $1
FROM generate_series(1,$2) AS g`, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), rows); err != nil {
		t.Fatal(err)
	}
	// Populate the historical event tables too. A regression to the old query
	// must not become attractive merely because those tables are empty.
	if _, err := pool.Exec(ctx, `
INSERT INTO message_sends (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, onramp,
 version, message_id, source_selector, dest_selector, body_decoded,
 sequence_number, sender, receiver, fee_token, fee_amount, finality_mode,
 token_transfers, payload_length, observed_at, observed_source
)
SELECT 201, decode(lpad(to_hex(g+100000),64,'0'),'hex'), 0, g, $1,
       decode(lpad(to_hex(g+200000),64,'0'),'hex'), decode(repeat('11',20),'hex'),
       '1.6', decode(lpad(to_hex(g),64,'0'),'hex'), 2001, 2002, TRUE, g,
       decode(repeat('22',20),'hex'), decode('33','hex'), decode(repeat('44',20),'hex'),
       0, 'finalized', '[]', 0, $1, 'live'
FROM generate_series(1,$2) AS g`, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), rows); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
 version, message_id, source_selector, dest_selector, sequence_number,
 success, return_data, observed_at, observed_source
)
SELECT 202, decode(lpad(to_hex(g+300000),64,'0'),'hex'), 0, g, $1,
       decode(lpad(to_hex(g+400000),64,'0'),'hex'), decode(repeat('55',20),'hex'),
       '1.6', decode(lpad(to_hex(g),64,'0'),'hex'), 2001, 2002, g,
       FALSE, ''::bytea, $1, 'live'
FROM generate_series(1,$2) AS g`, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), rows); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE messages; ANALYZE message_sends; ANALYZE message_executions`); err != nil {
		t.Fatal(err)
	}
	payload, err := marshalRows([]map[string]any{{
		"source_selector": decimal(2001), "dest_selector": decimal(2002),
		"onramp": bytea(testAddress(1).Bytes()), "offramp": bytea(testAddress(2).Bytes()),
		"min_seq_nr": uint64(rows / 2), "max_seq_nr": uint64(rows / 2),
	}})
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := pool.QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+collectRootMessagesSQL, payload).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var plan any
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	assertNoLifecycleTableSeqScan(t, plan)
}

func assertNoLifecycleTableSeqScan(t *testing.T, value any) {
	t.Helper()
	switch item := value.(type) {
	case []any:
		for _, child := range item {
			assertNoLifecycleTableSeqScan(t, child)
		}
	case map[string]any:
		node, _ := item["Node Type"].(string)
		relation, _ := item["Relation Name"].(string)
		if node == "Seq Scan" && (relation == "message_sends" || relation == "message_executions" || relation == "messages") {
			encoded, _ := json.Marshal(item)
			t.Fatalf("commit-root statement planned a sequential scan of %s: %s", relation, strings.TrimSpace(string(encoded)))
		}
		for _, child := range item {
			assertNoLifecycleTableSeqScan(t, child)
		}
	}
}
