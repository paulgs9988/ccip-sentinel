#!/bin/sh

# Demonstrate that representative fixture corruptions reach their intended checks.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"
ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT HUP INT TERM

mkdir -p "$scratch/base/tools" "$scratch/base/fixtures"
cp -R "$ROOT/tools/fixtures" "$scratch/base/tools/fixtures"
cp -R "$ROOT/fixtures/golden" "$scratch/base/fixtures/golden"

baseline_error=$scratch/baseline-error
if ! "$scratch/base/tools/fixtures/check-offline.sh" > "$scratch/baseline-output" 2> "$baseline_error"; then
  echo "[selftest:baseline] unmutated fixture tree failed offline checks" >&2
  cat "$baseline_error" >&2
  exit 1
fi

case_number=0
reject_mutation() {
  name=$1
  relative=$2
  filter=$3
  expected_check=$4
  case_number=$((case_number + 1))
  case_root=$scratch/case-$case_number
  cp -R "$scratch/base" "$case_root"
  target=$case_root/fixtures/golden/$relative
  changed=$case_root/changed.json
  jq "$filter" "$target" > "$changed"
  mv "$changed" "$target"
  error=$case_root/check-error
  set +e
  "$case_root/tools/fixtures/check-offline.sh" > "$case_root/check-output" 2> "$error"
  status=$?
  set -e
  if [ "$status" -eq 0 ]; then
    echo "mutation was accepted: $name" >&2
    exit 1
  fi
  if ! grep -F "$expected_check" "$error" >/dev/null; then
    echo "mutation reached the wrong check: $name; expected $expected_check" >&2
    cat "$error" >&2
    exit 1
  fi
  echo "rejected $name: matched $expected_check"
}

reject_mutation decoded-state \
  v2_0/execution_state_changed/ethereum-1.json '.decoded.state="3"' \
  '[check:event-decoded]'
reject_mutation decoded-return-data \
  v2_0/execution_state_changed/ethereum-1.json '.decoded.returnData="0x01"' \
  '[check:event-decoded]'
reject_mutation decoded-token-amount \
  v2_0/ccip_message_sent/ethereum-1.json '.decoded.tokenAmountBeforeTokenPoolFees="1"' \
  '[check:event-decoded]'
reject_mutation decoded-sequence-number \
  v1_6/execution_state_changed/ethereum-1.json '.decoded.sequenceNumber="9802"' \
  '[check:event-decoded]'
reject_mutation decoded-sender \
  v1_6/ccip_message_sent/base-1.json '.decoded.message.sender="0x0000000000000000000000000000000000000000"' \
  '[check:event-decoded]'
reject_mutation decoded-receipt-fee \
  v2_0/ccip_message_sent/base-1.json '.decoded.receipts[0].feeTokenAmount="1"' \
  '[check:event-decoded]'
reject_mutation log-data \
  v2_0/execution_state_changed/ethereum-1.json '.log.data=(.log.data[0:65]+"3"+.log.data[66:])' \
  '[check:event-decoded]'
reject_mutation trailing-log-data \
  v2_0/execution_state_changed/ethereum-1.json '.log.data += "00"' \
  '[check:event-data-roundtrip]'
reject_mutation log-topic-3 \
  v2_0/ccip_message_sent/base-1.json '.log.topics[3]="0x0000000000000000000000000000000000000000000000000000000000000000"' \
  '[check:event-decoded]'
reject_mutation contract-address \
  v2_0/ccip_message_sent/base-1.json '.contract.address="0x0000000000000000000000000000000000000000"' \
  '[check:emitter]'
reject_mutation log-address \
  v2_0/ccip_message_sent/base-1.json '.log.address="0x0000000000000000000000000000000000000000"' \
  '[check:emitter]'
reject_mutation network-selector \
  v2_0/ccip_message_sent/bsc-1.json '.network.chainSelector="1"' \
  '[check:network-map]'
reject_mutation empty-checks \
  v2_0/ccip_message_sent/base-1.json '.checks=[]' \
  '[check:fixture-schema]'
reject_mutation scenario-message-number \
  scenarios/v2_data_base_ethereum/scenario.json '.links.messageNumber="3372"' \
  '[check:scenario-v2-links]'
reject_mutation decoded-message-id \
  v1_6/execution_state_changed/ethereum-1.json '.decoded.messageId="0x0000000000000000000000000000000000000000000000000000000000000000"' \
  '[check:event-decoded]'
reject_mutation packed-on-ramp \
  v2_0/ccip_message_sent/base-1.json '.packedMessage.onRampAddress="0x0000000000000000000000000000000000000000000000000000000000000000"' \
  '[check:packed-message]'

changed_signature='ExecutionStateChanged(uint64,uint64,bytes32,uint16,bytes)'
changed_topic=$("$CAST" sig-event "$changed_signature")
reject_mutation consistent-fixture-signature-and-topic \
  v2_0/execution_state_changed/ethereum-1.json \
  ".event.signature=\"$changed_signature\" | .event.topic0=\"$changed_topic\" | .log.topics[0]=\"$changed_topic\"" \
  '[check:fixture-signature]'
reject_mutation abi-input-type \
  abi.json \
  '(.events[] | select(.family=="v2_0" and .contract=="OffRamp" and .name=="ExecutionStateChanged") | .inputs[] | select(.name=="state") | .type)="uint256"' \
  '[check:abi-input-signature]'

if [ "${FIXTURE_SELFTEST_SKIP_META:-0}" != 1 ]; then
  broken_root=$scratch/broken-base
  cp -R "$scratch/base" "$broken_root"
  target=$broken_root/fixtures/golden/v2_0/ccip_message_sent/base-1.json
  changed=$broken_root/changed.json
  jq '.description=1' "$target" > "$changed"
  mv "$changed" "$target"
  set +e
  FIXTURE_SELFTEST_SKIP_META=1 "$broken_root/tools/fixtures/selftest.sh" \
    > "$broken_root/selftest-output" 2> "$broken_root/selftest-error"
  status=$?
  set -e
  if [ "$status" -eq 0 ]; then
    echo "broken baseline was accepted by selftest" >&2
    exit 1
  fi
  if ! grep -F '[selftest:baseline]' "$broken_root/selftest-error" >/dev/null; then
    echo "broken baseline failed for an unexpected reason" >&2
    cat "$broken_root/selftest-error" >&2
    exit 1
  fi
  echo "rejected broken-base: matched [selftest:baseline]"
fi
