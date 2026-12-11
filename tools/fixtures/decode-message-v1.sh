#!/bin/sh

# Decode the packed CCIP 2.0 MessageV1 format from MessageV1Codec.sol.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <encodedMessage>" >&2
  exit 2
fi

hex=${1#0x}
pos=0

take() {
  take_bytes=$1
  take_chars=$((take_bytes * 2))
  if [ $((pos + take_chars)) -gt ${#hex} ]; then
    echo "truncated MessageV1 at byte $((pos / 2))" >&2
    exit 1
  fi
  TAKEN=$(printf '%s' "$hex" | cut -c $((pos + 1))-$((pos + take_chars)))
  pos=$((pos + take_chars))
}

take_num() {
  take "$1"
  NUMBER=$(hex_to_dec "0x$TAKEN")
}

take_blob() {
  length_bytes=$1
  take_num "$length_bytes"
  blob_length=$NUMBER
  take "$blob_length"
  BLOB=0x$TAKEN
}

take_num 1; version=$NUMBER
take_num 8; source_chain_selector=$NUMBER
take_num 8; dest_chain_selector=$NUMBER
take_num 8; message_number=$NUMBER
take_num 4; execution_gas_limit=$NUMBER
take_num 4; ccip_receive_gas_limit=$NUMBER
take 4; finality=0x$TAKEN
take 32; ccv_and_executor_hash=0x$TAKEN
take_blob 1; on_ramp_address=$BLOB
take_blob 1; off_ramp_address=$BLOB
take_blob 1; sender=$BLOB
take_blob 1; receiver=$BLOB
take_blob 2; dest_blob=$BLOB
take_blob 2; token_transfer=$BLOB
take_blob 2; data=$BLOB

if [ "$pos" -ne "${#hex}" ]; then
  echo "MessageV1 has $(((${#hex} - pos) / 2)) trailing bytes" >&2
  exit 1
fi

token_json=null
if [ "$token_transfer" != 0x ]; then
  token_hex=${token_transfer#0x}
  saved_hex=$hex
  saved_pos=$pos
  hex=$token_hex
  pos=0
  take_num 1; token_version=$NUMBER
  take_num 32; token_amount=$NUMBER
  take_blob 1; source_pool_address=$BLOB
  take_blob 1; source_token_address=$BLOB
  take_blob 1; dest_token_address=$BLOB
  take_blob 1; token_receiver=$BLOB
  take_blob 2; extra_data=$BLOB
  if [ "$pos" -ne "${#hex}" ]; then
    echo "TokenTransferV1 has trailing bytes" >&2
    exit 1
  fi
  token_json=$(jq -nc \
    --arg version "$token_version" --arg amount "$token_amount" \
    --arg sourcePoolAddress "$source_pool_address" \
    --arg sourceTokenAddress "$source_token_address" \
    --arg destTokenAddress "$dest_token_address" \
    --arg tokenReceiver "$token_receiver" --arg extraData "$extra_data" \
    '{version:$version,amount:$amount,sourcePoolAddress:$sourcePoolAddress,
      sourceTokenAddress:$sourceTokenAddress,destTokenAddress:$destTokenAddress,
      tokenReceiver:$tokenReceiver,extraData:$extraData}')
  hex=$saved_hex
  pos=$saved_pos
fi

jq -n \
  --arg version "$version" --arg sourceChainSelector "$source_chain_selector" \
  --arg destChainSelector "$dest_chain_selector" --arg messageNumber "$message_number" \
  --arg executionGasLimit "$execution_gas_limit" \
  --arg ccipReceiveGasLimit "$ccip_receive_gas_limit" --arg finality "$finality" \
  --arg ccvAndExecutorHash "$ccv_and_executor_hash" \
  --arg onRampAddress "$on_ramp_address" --arg offRampAddress "$off_ramp_address" \
  --arg sender "$sender" --arg receiver "$receiver" --arg destBlob "$dest_blob" \
  --arg data "$data" --argjson tokenTransfer "$token_json" \
  '{version:$version,sourceChainSelector:$sourceChainSelector,
    destChainSelector:$destChainSelector,messageNumber:$messageNumber,
    executionGasLimit:$executionGasLimit,ccipReceiveGasLimit:$ccipReceiveGasLimit,
    finality:$finality,ccvAndExecutorHash:$ccvAndExecutorHash,
    onRampAddress:$onRampAddress,offRampAddress:$offRampAddress,sender:$sender,
    receiver:$receiver,destBlob:$destBlob,tokenTransfer:$tokenTransfer,data:$data}'

