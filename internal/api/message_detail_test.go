package api

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestMessageDetailVersion16AndReorganisedRows(t *testing.T) {
	pool, _, server, clock := newMessageTestServer(t)
	ctx := context.Background()
	messageID := fixedBytes(220)
	canonicalSendHash, oldSendHash := fixedBytes(221), fixedBytes(222)
	commitHash, executionHash, oldExecutionHash := fixedBytes(223), fixedBytes(224), fixedBytes(225)
	onRamp := append(make([]byte, 19), byte(0x31))
	paddedOnRamp := append(make([]byte, 12), onRamp...)
	offRamp := append(make([]byte, 19), byte(0x32))
	sender := append(make([]byte, 19), byte(0x33))
	receiver := append(make([]byte, 12), append(make([]byte, 19), byte(0x34))...)
	feeToken := append(make([]byte, 19), byte(0x35))
	sentAt := clock.Now().Add(-4 * time.Hour)
	readyAt := sentAt.Add(time.Hour)
	committedAt := sentAt.Add(2 * time.Hour)
	executedAt := sentAt.Add(3 * time.Hour)
	transfers := `[{
"sourcePool":"0x0000000000000000000000000000000000000036",
"destToken":"0x0000000000000000000000000000000000000037",
"amount":"7"}]`
	_, err := pool.Exec(ctx, `INSERT INTO message_sends (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, onramp, version,
message_id, source_selector, dest_selector, body_decoded, sequence_number, sender,
receiver, fee_token, fee_amount, finality_mode, finality_depth, token_transfers,
payload_length, canonical, orphaned_at, final, ready, ready_by, ready_block_number,
ready_head_time, ready_observed_at, ready_witnessed, observed_at, observed_source
) VALUES
(1, $1, 0, 10, $2, $3, $4, '1.6', $5, $6::numeric, $7::numeric, true, 10,
 $8, $9, $10, 9, 'finalized', 0, $11::jsonb, 4, true, NULL, true, true,
 'finalized', 10, $12, $12, false, $12, 'live'),
(1, $13, 0, 9, $2 - interval '1 minute', $14, $4, '1.6', $5, $6::numeric,
 $7::numeric, true, 10, $8, $9, $10, 9, 'finalized', 0, $11::jsonb, 4,
 false, $15, false, false, NULL, NULL, NULL, NULL, false, $15, 'live')`,
		canonicalSendHash, sentAt, fixedBytes(226), onRamp, messageID,
		testSourceSelector.String(), testDestSelector.String(), sender, receiver,
		feeToken, transfers, readyAt, oldSendHash, fixedBytes(227), clock.Now())
	if err != nil {
		t.Fatalf("insert sends: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO commit_roots (
chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
merkle_root, blessed, canonical, final, observed_at, observed_source
) VALUES (42161, $1, 0, 0, 20, $2, $3, $4, $5::numeric, $6::numeric,
$7, 1, 20, $8, true, true, true, $2, 'live')`, commitHash, committedAt,
		fixedBytes(228), offRamp, testDestSelector.String(), testSourceSelector.String(),
		paddedOnRamp, fixedBytes(229))
	if err != nil {
		t.Fatalf("insert commit root: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO commit_roots (
chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
merkle_root, blessed, canonical, orphaned_at, final, observed_at, observed_source
) VALUES (42161, $1, 0, 0, 19, $2, $3, $4, $5::numeric, $6::numeric,
$7, 1, 20, $8, true, false, $9, false, $9, 'live')`, fixedBytes(234),
		committedAt.Add(-time.Minute), fixedBytes(235), offRamp, testDestSelector.String(),
		testSourceSelector.String(), paddedOnRamp, fixedBytes(236), clock.Now())
	if err != nil {
		t.Fatalf("insert orphaned commit root: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO message_executions (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
version, message_id, source_selector, dest_selector, sequence_number, success,
return_data, message_hash, gas_used, enrichment, enriched_at, tx_from, tx_to,
tx_selector, manual, canonical, orphaned_at, final, observed_at, observed_source
) VALUES
(42161, $1, 0, 30, $2, $3, $4, '1.6', $5, $6::numeric, $7::numeric, 10,
 true, decode('abcd','hex'), $8, 1000, 'done', $2, $9, $4,
 decode('12345678','hex'), true, true, NULL, true, $2, 'live'),
(42161, $10, 0, 29, $2 - interval '1 minute', $11, $4, '1.6', $5,
 $6::numeric, $7::numeric, 10, false, decode('dead','hex'), $12, 900,
 'pending', NULL, NULL, NULL, NULL, NULL, false, $13, false, $13, 'live')`,
		executionHash, executedAt, fixedBytes(230), offRamp, messageID,
		testSourceSelector.String(), testDestSelector.String(), fixedBytes(231), sender,
		oldExecutionHash, fixedBytes(232), fixedBytes(233), clock.Now())
	if err != nil {
		t.Fatalf("insert executions: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number, sender, receiver,
send_chain_id, send_block_number, send_block_hash, send_log_index, send_tx_hash, sent_at,
onramp, finality_mode, finality_depth, source_final, source_ready, source_ready_head_time,
source_ready_observed_at, source_ready_witnessed,
commit_chain_id, commit_block_number, commit_block_hash, commit_log_index,
commit_root_index, commit_tx_hash, committed_at, commit_final,
exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash,
exec_time, exec_success, exec_final, offramp, attempts, failed_attempts,
first_attempt_at, last_attempt_at, reorged, anomalies, ordering_time, created_at, updated_at
) VALUES ($1, 'executed', '1.6', $2::numeric, $3::numeric, 10, $4, $5,
1, 10, $6, 0, $7, $8, $9, 'finalized', 0, true, true, $10, $10, false,
42161, 20, $11, 0, 0, $12, $13, true,
42161, 30, $14, 0, $15, $16, true, true, $17, 1, 0, $16, $16,
true, '{}', $8, $8, $16)`, messageID, testSourceSelector.String(),
		testDestSelector.String(), sender, receiver, canonicalSendHash, fixedBytes(226),
		sentAt, onRamp, readyAt, commitHash, fixedBytes(228), committedAt,
		executionHash, fixedBytes(230), executedAt, offRamp)
	if err != nil {
		t.Fatalf("insert message summary: %v", err)
	}

	detail := getObject(t, server.Client(), server.URL+"/api/v1/messages/"+hexBytes(messageID), http.StatusOK)
	if detail["version"] != "1.6" || detail["sendDetails"] == nil || detail["commit"] == nil || detail["execution"] == nil {
		t.Fatalf("1.6 field groups = %#v", detail)
	}
	flags := detail["flags"].([]any)
	if len(flags) != 1 || flags[0] != "reorged" {
		t.Fatalf("reorganised flags = %#v", flags)
	}
	latency := detail["latency"].(map[string]any)
	if latency["sourceFinality"] != nil || !latency["executionAfterReady"].(map[string]any)["lowerBound"].(bool) {
		t.Fatalf("unwitnessed readiness latency = %#v", latency)
	}
	events := detail["events"].([]any)
	canonical, noncanonical := 0, 0
	for _, raw := range events {
		if raw.(map[string]any)["canonical"].(bool) {
			canonical++
		} else {
			noncanonical++
		}
	}
	if canonical != 3 || noncanonical != 3 {
		t.Fatalf("event canonical groups = %d/%d: %#v", canonical, noncanonical, events)
	}
	seenCommit, seenManual := false, false
	for _, raw := range detail["timeline"].([]any) {
		entry := raw.(map[string]any)
		seenCommit = seenCommit || entry["kind"] == "commit"
		if entry["kind"] == "execution" && entry["canonical"] == true {
			execution := entry["execution"].(map[string]any)
			seenManual = execution["details"].(map[string]any)["manual"] == true
		}
	}
	if !seenCommit || !seenManual {
		t.Fatalf("1.6 timeline lacks commit/manual execution: %#v", detail["timeline"])
	}
}

func TestMessageDetailCommitRootLimitKeepsNewestOfEachKind(t *testing.T) {
	pool, _, server, clock := newMessageTestServerWithConfig(t, func(config *Config) {
		config.CommitRootLimit = 1
	})
	ctx := context.Background()
	messageID := fixedBytes(180)
	onRamp := append(make([]byte, 19), byte(0x31))
	offRamp := append(make([]byte, 19), byte(0x32))
	_, err := pool.Exec(ctx, `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number,
onramp, offramp, ordering_time, created_at, updated_at
) VALUES ($1, 'orphaned', '1.6', $2::numeric, $3::numeric, 10, $4, $5, $6, $6, $6)`,
		messageID, testSourceSelector.String(), testDestSelector.String(), onRamp, offRamp, clock.Now())
	if err != nil {
		t.Fatalf("insert message: %v", err)
	}
	for canonicalOffset, canonical := range []bool{true, false} {
		for block := int64(10); block <= 11; block++ {
			_, err = pool.Exec(ctx, `INSERT INTO commit_roots (
chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
merkle_root, blessed, canonical, orphaned_at, final, observed_at, observed_source
) VALUES (42161, $1, 0, 0, $2, $3, $4, $5, $6::numeric, $7::numeric,
$8, 1, 20, $9, true, $10, CASE WHEN $10 THEN NULL ELSE $3::timestamptz END, false, $3, 'live')`,
				fixedBytes(byte(int(block)+canonicalOffset*20)), block, clock.Now().Add(time.Duration(block)*time.Minute),
				fixedBytes(byte(int(block)+40+canonicalOffset*20)), offRamp, testDestSelector.String(),
				testSourceSelector.String(), onRamp, fixedBytes(byte(int(block)+80+canonicalOffset*20)), canonical)
			if err != nil {
				t.Fatalf("insert commit root: %v", err)
			}
		}
	}
	detail := getObject(t, server.Client(), server.URL+"/api/v1/messages/"+hexBytes(messageID), http.StatusOK)
	var roots []map[string]any
	for _, raw := range detail["events"].([]any) {
		event := raw.(map[string]any)
		if event["eventName"] == "CommitReportAccepted" {
			roots = append(roots, event)
		}
	}
	if len(roots) != 2 {
		t.Fatalf("commit roots = %d, want newest canonical and orphaned: %#v", len(roots), roots)
	}
	for _, root := range roots {
		if root["blockNumber"] != float64(11) {
			t.Fatalf("commit root block = %#v, want newest block 11", root["blockNumber"])
		}
	}
}

func TestMessageDetailWithoutObservedSend(t *testing.T) {
	pool, _, server, clock := newMessageTestServer(t)
	ctx := context.Background()
	messageID, blockHash := fixedBytes(240), fixedBytes(241)
	offRamp := append(make([]byte, 19), byte(0x41))
	executedAt := clock.Now().Add(-time.Hour)
	_, err := pool.Exec(ctx, `INSERT INTO message_executions (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
version, message_id, source_selector, dest_selector, sequence_number, success,
return_data, canonical, final, observed_at, observed_source
) VALUES (42161, $1, 0, 40, $2, $3, $4, '2.0', $5, $6::numeric,
$7::numeric, 40, false, decode('01','hex'), true, true, $2, 'live')`,
		blockHash, executedAt, fixedBytes(242), offRamp, messageID,
		testSourceSelector.String(), testDestSelector.String())
	if err != nil {
		t.Fatalf("insert destination-only execution: %v", err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO messages (
message_id, state, version, source_selector, dest_selector, sequence_number,
exec_chain_id, exec_block_number, exec_block_hash, exec_log_index, exec_tx_hash,
exec_time, exec_success, exec_final, offramp, attempts, failed_attempts,
first_attempt_at, last_attempt_at, ordering_time, created_at, updated_at
) VALUES ($1, 'failed', '2.0', $2::numeric, $3::numeric, 40,
42161, 40, $4, 0, $5, $6, false, true, $7, 1, 1, $6, $6, $6, $6, $6)`,
		messageID, testSourceSelector.String(), testDestSelector.String(), blockHash,
		fixedBytes(242), executedAt, offRamp)
	if err != nil {
		t.Fatalf("insert destination-only summary: %v", err)
	}
	detail := getObject(t, server.Client(), server.URL+"/api/v1/messages/"+hexBytes(messageID), http.StatusOK)
	if detail["send"] != nil || detail["sendDetails"] != nil || detail["sourceReady"] != nil || detail["sentAt"] != nil {
		t.Fatalf("unobserved send fields = %#v", detail)
	}
	assessment := detail["assessment"].(map[string]any)
	if assessment["reason"] != "send_not_observed" {
		t.Fatalf("unobserved send assessment = %#v", assessment)
	}
}
