#!/bin/sh

# Recompute every network-independent invariant over the golden tree.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"
ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
GOLDEN=$ROOT/fixtures/golden
ABI=$GOLDEN/abi.json
OBSERVATIONS=$GOLDEN/observations/receipt_logs.json
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT HUP INT TERM

fail() {
  check=$1
  shift
  echo "[check:$check] $*" >&2
  exit 1
}

[ -f "$ABI" ] || fail golden-layout "missing $ABI"
[ -d "$GOLDEN/scenarios" ] || fail golden-layout "missing $GOLDEN/scenarios"

for directory in \
  v2_0/ccip_message_sent v2_0/execution_state_changed \
  v1_6/ccip_message_sent v1_6/commit_report_accepted \
  v1_6/execution_state_changed; do
  [ -d "$GOLDEN/$directory" ] && \
    [ "$(find "$GOLDEN/$directory" -type f -name '*.json' | wc -l | tr -d ' ')" -gt 0 ] ||
    fail golden-layout "coverage directory is absent or empty: $directory"
done

jq -e '
  (.events|length)>0 and (.wireFormats|length)>0 and
  ([.events[] |
    (.family|length)>0 and (.contract|length)>0 and (.expectedTypeAndVersion|length)>0 and
    (.inputs|type)=="array" and (.inputs|length)>0 and
    ([.inputs[] | has("name") and has("type") and has("indexed")]|all) and
    (.license|length)>0 and (.source|length)>0] | all)' "$ABI" >/dev/null ||
  fail abi-schema "abi.json structure is invalid"

abi_events=$work/abi-events
jq -c '.events[]' "$ABI" > "$abi_events"
while IFS= read -r event; do
  signature=$(printf '%s' "$event" | jq -r '.signature')
  canonical_signature=$(printf '%s' "$event" | jq -r '
    def canonical:
      if (.type|startswith("tuple")) then
        "(" + ([.components[] | canonical] | join(",")) + ")" + (.type|ltrimstr("tuple"))
      else .type end;
    .name + "(" + ([.inputs[] | canonical] | join(",")) + ")"')
  [ "$signature" = "$canonical_signature" ] ||
    fail abi-input-signature "ABI inputs produce $canonical_signature, not $signature"
  topic=$(printf '%s' "$event" | jq -r '.topic0')
  derived_topic=$("$CAST" sig-event "$signature") ||
    fail abi-topic "could not hash ABI signature $signature"
  [ "$derived_topic" = "$topic" ] ||
    fail abi-topic "topic0 mismatch for $signature"
done < "$abi_events"

fixture_list=$work/fixtures
find "$GOLDEN/v1_6" "$GOLDEN/v2_0" -type f -name '*.json' | sort > "$fixture_list"
[ -s "$fixture_list" ] || fail golden-layout "no event fixtures found"

while IFS= read -r fixture; do
  jq -e '
    (.description|type)=="string" and
    (.network.name|type)=="string" and (.network.chainId|type)=="string" and
    (.network.chainSelector|type)=="string" and
    (.contract.address|test("^0x[0-9a-fA-F]{40}$")) and
    (.contract.typeAndVersion|type)=="string" and
    (.event.name|type)=="string" and (.event.signature|type)=="string" and
    (.event.topic0|test("^0x[0-9a-f]{64}$")) and
    (.log.address|test("^0x[0-9a-fA-F]{40}$")) and
    (.log.topics|type)=="array" and (.log.topics|length)>0 and
    (.log.data|test("^0x[0-9a-fA-F]*$")) and
    (.block.number|type)=="string" and (.block.timestamp|type)=="string" and
    (.transaction.selector|test("^0x[0-9a-fA-F]{8}$")) and
    (.decoded|type)=="object" and
    (has("checks")|not)' "$fixture" >/dev/null ||
    fail fixture-schema "$fixture: schema invalid or stored checks present"

  chain_id=$(jq -r '.network.chainId' "$fixture")
  if ! metadata=$(chain_metadata_for_id "$chain_id"); then
    fail network-map "$fixture: unsupported chainId $chain_id"
  fi
  expected_name=$(printf '%s\n' "$metadata" | cut -f 1)
  expected_selector=$(printf '%s\n' "$metadata" | cut -f 2)
  [ "$(jq -r '.network.name' "$fixture")" = "$expected_name" ] && \
    [ "$(jq -r '.network.chainSelector' "$fixture")" = "$expected_selector" ] ||
    fail network-map "$fixture: chainId, network name, and chain selector do not match"

  [ "$(jq -r '.log.address|ascii_downcase' "$fixture")" = \
    "$(jq -r '.contract.address|ascii_downcase' "$fixture")" ] ||
    fail emitter "$fixture: log emitter differs from contract address"

  case "$fixture" in
    */v2_0/*) family=v2_0 ;;
    */v1_6/*) family=v1_6 ;;
    *) fail fixture-family "$fixture: unexpected fixture directory" ;;
  esac
  event_name=$(jq -r '.event.name' "$fixture")
  version=$(jq -r '.contract.typeAndVersion' "$fixture")
  abi_event=$(jq -c --arg family "$family" --arg event "$event_name" --arg version "$version" \
    '[.events[] | select(.family==$family and .name==$event and .expectedTypeAndVersion==$version)]' "$ABI")
  [ "$(printf '%s' "$abi_event" | jq 'length')" -eq 1 ] ||
    fail fixture-version "$fixture: typeAndVersion is not expected for its directory and event"
  abi_event=$(printf '%s' "$abi_event" | jq -c '.[0]')
  signature=$(printf '%s' "$abi_event" | jq -r '.signature')
  topic0=$(printf '%s' "$abi_event" | jq -r '.topic0')
  source=$(printf '%s' "$abi_event" | jq -r '.source')
  [ "$(jq -r '.event.signature' "$fixture")" = "$signature" ] && \
    [ "$(jq -r '.event.topic0' "$fixture")" = "$topic0" ] && \
    [ "$(jq -r '.event.source' "$fixture")" = "$source" ] && \
    [ "$(jq -r '.log.topics[0]|ascii_downcase' "$fixture")" = "$topic0" ] ||
    fail fixture-signature "$fixture: fixture signature, source, or topic0 differs from abi.json"

  decode_error=$work/decode-error
  if ! raw_decode=$("$SCRIPT_DIR/decode-event.sh" "$ABI" "$fixture" 2> "$decode_error"); then
    cat "$decode_error" >&2
    fail event-decode "$fixture: cast could not decode the event from ABI inputs"
  fi
  live_decode=$(printf '%s' "$raw_decode" | jq -S -c .) ||
    fail event-decode "$fixture: decoded event was not valid JSON"
  stored_decode=$(jq -S -c '.decoded' "$fixture")
  [ "$live_decode" = "$stored_decode" ] ||
    fail event-decoded "$fixture: decoded fields differ from topics or data"

  if [ "$event_name" = CCIPMessageSent ] && [ "$version" = 'OnRamp 2.0.0' ]; then
    encoded=$(printf '%s' "$live_decode" | jq -r '.encodedMessage')
    message_id=$(printf '%s' "$live_decode" | jq -r '.messageId')
    topic_message_id=$(jq -r '.log.topics[3]|ascii_downcase' "$fixture")
    [ "$("$CAST" keccak "$encoded")" = "$topic_message_id" ] && \
      [ "$message_id" = "$topic_message_id" ] ||
      fail message-id "$fixture: encoded MessageV1 hash differs from topic 3"
    packed=$("$SCRIPT_DIR/decode-message-v1.sh" "$encoded" | jq -S -c .)
    [ "$packed" = "$(jq -S -c '.packedMessage' "$fixture")" ] ||
      fail packed-message "$fixture: packed MessageV1 decode differs"
    [ "$(printf '%s' "$packed" | jq -r '.sourceChainSelector')" = \
      "$(jq -r '.network.chainSelector' "$fixture")" ] ||
      fail source-selector "$fixture: packed source selector differs from fixture network"
    [ "$(printf '%s' "$live_decode" | jq -r '.tokenAmountBeforeTokenPoolFees')" = \
      "$(printf '%s' "$packed" | jq -r '.tokenTransfer.amount // "0"')" ] ||
      fail token-amount "$fixture: token amount differs between event and MessageV1"
  elif [ "$event_name" = CCIPMessageSent ] && [ "$version" = 'OnRamp 1.6.0' ]; then
    [ "$(printf '%s' "$live_decode" | jq -r '.message.header.sourceChainSelector')" = \
      "$(jq -r '.network.chainSelector' "$fixture")" ] ||
      fail source-selector "$fixture: message header source selector differs from fixture network"
  fi
  echo "ok ${fixture#$ROOT/}"
done < "$fixture_list"

scenario_list=$work/scenarios
find "$GOLDEN/scenarios" -type f -name scenario.json | sort > "$scenario_list"
[ -s "$scenario_list" ] || fail golden-layout "no scenarios found"
while IFS= read -r scenario; do
  jq -e '(.checks|type)=="array" and (.checks|length)>0' "$scenario" >/dev/null ||
    fail scenario-schema "$scenario: checks must be a non-empty list"
  if jq -e '.members.send and .members.execution' "$scenario" >/dev/null; then
    send=$GOLDEN/$(jq -r '.members.send' "$scenario")
    execution=$GOLDEN/$(jq -r '.members.execution' "$scenario")
    [ -f "$send" ] && [ -f "$execution" ] ||
      fail scenario-members "$scenario: member file missing"
    send_id=$(jq -r '.decoded.messageId' "$send")
    execution_id=$(jq -r '.decoded.messageId' "$execution")
    expected_id=$(jq -r '.links.messageId' "$scenario")
    send_number=$(jq -r '.packedMessage.messageNumber' "$send")
    execution_number=$(jq -r '.decoded.messageNumber' "$execution")
    expected_number=$(jq -r '.links.messageNumber' "$scenario")
    send_source=$(jq -r '.packedMessage.sourceChainSelector' "$send")
    execution_source=$(jq -r '.decoded.sourceChainSelector' "$execution")
    expected_source=$(jq -r '.links.sourceChainSelector' "$scenario")
    send_dest=$(jq -r '.packedMessage.destChainSelector' "$send")
    execution_chain=$(jq -r '.network.chainSelector' "$execution")
    expected_dest=$(jq -r '.links.destChainSelector' "$scenario")
    packed_onramp=$(jq -r '.packedMessage.onRampAddress' "$send")
    send_emitter=$(jq -r '.contract.address|ascii_downcase' "$send")
    packed_offramp=$(jq -r '.packedMessage.offRampAddress|ascii_downcase' "$send")
    execution_emitter=$(jq -r '.contract.address|ascii_downcase' "$execution")
    [ "$send_id" = "$execution_id" ] && [ "$send_id" = "$expected_id" ] && \
      [ "$send_number" = "$execution_number" ] && [ "$send_number" = "$expected_number" ] && \
      [ "$send_source" = "$execution_source" ] && [ "$send_source" = "$expected_source" ] && \
      [ "$send_dest" = "$execution_chain" ] && [ "$send_dest" = "$expected_dest" ] && \
      [ "${packed_onramp#0x000000000000000000000000}" = "${send_emitter#0x}" ] && \
      [ "$packed_offramp" = "$execution_emitter" ] && \
      [ "$(jq -r '.decoded.state' "$execution")" = 2 ] ||
      fail scenario-v2-links "$scenario: 2.0 link invariant failed"
  elif jq -e '.members.commit and .members.execution' "$scenario" >/dev/null; then
    commit=$GOLDEN/$(jq -r '.members.commit' "$scenario")
    execution=$GOLDEN/$(jq -r '.members.execution' "$scenario")
    [ -f "$commit" ] && [ -f "$execution" ] ||
      fail scenario-members "$scenario: member file missing"
    source=$(jq -r '.links.sourceChainSelector' "$scenario")
    sequence=$(jq -r '.links.sequenceNumber' "$scenario")
    expected_root=$(jq -r '.links.merkleRoot' "$scenario")
    matching_roots=$(jq -c --arg source "$source" --argjson sequence "$sequence" '
      [.decoded.blessedMerkleRoots[], .decoded.unblessedMerkleRoots[]] |
      map(select(.sourceChainSelector==$source and
        ((.minSeqNr|tonumber) <= $sequence) and ((.maxSeqNr|tonumber) >= $sequence)))' "$commit")
    [ "$(printf '%s' "$matching_roots" | jq 'length')" -eq 1 ] ||
      fail scenario-v1-links "$scenario: commit does not have exactly one covering root"
    matching_root=$(printf '%s' "$matching_roots" | jq -c '.[0]')
    commit_emitter=$(jq -r '.contract.address|ascii_downcase' "$commit")
    execution_emitter=$(jq -r '.contract.address|ascii_downcase' "$execution")
    [ "$(jq -S -c '.network' "$commit")" = "$(jq -S -c '.network' "$execution")" ] && \
      [ "$commit_emitter" = "$execution_emitter" ] && \
      [ "$(jq -r '.block.number' "$commit")" -le "$(jq -r '.block.number' "$execution")" ] && \
      [ "$(jq -r '.decoded.sourceChainSelector' "$execution")" = "$source" ] && \
      [ "$(jq -r '.decoded.sequenceNumber' "$execution")" = "$sequence" ] && \
      [ "$(printf '%s' "$matching_root" | jq -r '.merkleRoot')" = "$expected_root" ] ||
      fail scenario-v1-links "$scenario: 1.6 emitter, block order, network, or root link failed"
    min_seq=$(printf '%s' "$matching_root" | jq -r '.minSeqNr')
    max_seq=$(printf '%s' "$matching_root" | jq -r '.maxSeqNr')
    if [ "$min_seq" = "$max_seq" ]; then
      [ "$(jq -r '.decoded.messageHash' "$execution")" = "$expected_root" ] ||
        fail scenario-v1-single-root "$scenario: single-message root differs from execution messageHash"
    fi
  else
    fail scenario-members "$scenario: unsupported scenario members"
  fi
  echo "ok ${scenario#$ROOT/}"
done < "$scenario_list"

[ -f "$OBSERVATIONS" ] || fail receipt-observation-schema "missing $OBSERVATIONS"
jq -e '
  (.description|type)=="string" and
  (.fetchedAt|test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$")) and
  (.receipts|type)=="array" and (.receipts|length)>0 and
  ([.receipts[] |
    (.fixture|type)=="string" and
    (.network.name|type)=="string" and (.network.chainId|type)=="string" and
    (.network.chainSelector|type)=="string" and
    (.transactionHash|test("^0x[0-9a-f]{64}$")) and
    (.blockNumber|type)=="string" and (.logCount|type)=="number" and
    (.logs|type)=="array" and (.logCount==(.logs|length)) and
    (.rpcHost|type)=="string" and
    ([.logs[] |
      (.logIndex|test("^0x[0-9a-f]+$")) and
      (.address|test("^0x[0-9a-f]{40}$")) and
      ((.topic0==null) or (.topic0|test("^0x[0-9a-f]{64}$")))] | all)] | all)' "$OBSERVATIONS" >/dev/null ||
  fail receipt-observation-schema "$OBSERVATIONS: invalid receipt observation shape"

observed_receipts=$work/observed-receipts
jq -c '.receipts[]' "$OBSERVATIONS" > "$observed_receipts"
while IFS= read -r receipt; do
  relative=$(printf '%s' "$receipt" | jq -r '.fixture')
  fixture=$GOLDEN/$relative
  [ -f "$fixture" ] || fail receipt-observation-link "$relative: fixture is missing"
  [ "$(printf '%s' "$receipt" | jq -S -c '.network')" = "$(jq -S -c '.network' "$fixture")" ] && \
    [ "$(printf '%s' "$receipt" | jq -r '.transactionHash')" = "$(jq -r '.transaction.hash' "$fixture")" ] && \
    [ "$(printf '%s' "$receipt" | jq -r '.blockNumber')" = "$(jq -r '.block.number' "$fixture")" ] ||
    fail receipt-observation-link "$relative: receipt identity differs from fixture"
  fixture_index=$(jq -r '.log.logIndex' "$fixture")
  matching_log=$(printf '%s' "$receipt" | jq -c --arg index "$fixture_index" \
    '[.logs[] | select((.logIndex|ascii_downcase)==($index|ascii_downcase))]')
  [ "$(printf '%s' "$matching_log" | jq 'length')" -eq 1 ] && \
    [ "$(printf '%s' "$matching_log" | jq -r '.[0].address|ascii_downcase')" = \
      "$(jq -r '.log.address|ascii_downcase' "$fixture")" ] && \
    [ "$(printf '%s' "$matching_log" | jq -r '.[0].topic0|ascii_downcase')" = \
      "$(jq -r '.log.topics[0]|ascii_downcase' "$fixture")" ] ||
    fail receipt-observation-link "$relative: fixture event is absent at its recorded log index"
done < "$observed_receipts"
echo "ok fixtures/golden/observations/receipt_logs.json"
echo "ok fixtures/golden/abi.json"
