#!/bin/sh

# Fetch one known transaction and produce a golden event fixture.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"

if [ "$#" -lt 7 ] || [ "$#" -gt 8 ]; then
  echo "usage: $0 <family> <event-key> <network> <tx-hash> <expected-emitter> <expected-typeAndVersion> <output.json> [log-index]" >&2
  exit 2
fi

family=$1
event_key=$2
network=$3
tx_hash=$4
expected_emitter=$(printf '%s' "$5" | tr '[:upper:]' '[:lower:]')
expected_version=$6
output=$7
expected_log_index=${8:-}
network_config "$network"

case "$event_key" in
  v2_send)
    event_name=CCIPMessageSent
    signature='CCIPMessageSent(uint64,address,bytes32,address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])'
    topic0=0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc
    citation='chainlink-ccip@c2c125c27f056db2e98d21501922b6eff5750f36:chains/evm/contracts/onRamp/OnRamp.sol:59'
    ;;
  v2_execution)
    event_name=ExecutionStateChanged
    signature='ExecutionStateChanged(uint64,uint64,bytes32,uint8,bytes)'
    topic0=0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2
    citation='chainlink-ccip@c2c125c27f056db2e98d21501922b6eff5750f36:chains/evm/contracts/offRamp/OffRamp.sol:58'
    ;;
  v2_dest_config)
    event_name=DestChainConfigSet
    signature='DestChainConfigSet(uint64,uint64,(uint64,address,uint8,bool,uint16,uint16,uint32,address[],address[],address,bytes))'
    topic0=0x99415f1fd5d7f97dec3730fd98d0161792f21251c2e963782304b609b288cb26
    citation='chainlink-ccip@c2c125c27f056db2e98d21501922b6eff5750f36:chains/evm/contracts/onRamp/OnRamp.sol:58'
    ;;
  v1_6_send)
    event_name=CCIPMessageSent
    signature='CCIPMessageSent(uint64,uint64,((bytes32,uint64,uint64,uint64,uint64),address,bytes,bytes,bytes,address,uint256,uint256,(address,bytes,bytes,uint256,bytes)[]))'
    topic0=0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32
    citation='chainlink-ccip@e9476e9948c5f84fd4e980484a520085bcc1b9d5:chains/evm/contracts/onRamp/OnRamp.sol:54'
    ;;
  v1_6_commit)
    event_name=CommitReportAccepted
    signature='CommitReportAccepted((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))'
    topic0=0xb967c9b9e1b7af9a61ca71ff00e9f5b89ec6f2e268de8dacf12f0de8e51f3e47
    citation='chainlink-ccip@e9476e9948c5f84fd4e980484a520085bcc1b9d5:chains/evm/contracts/offRamp/OffRamp.sol:88'
    ;;
  v1_6_execution)
    event_name=ExecutionStateChanged
    signature='ExecutionStateChanged(uint64,uint64,bytes32,bytes32,uint8,bytes,uint256)'
    topic0=0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b
    citation='chainlink-ccip@e9476e9948c5f84fd4e980484a520085bcc1b9d5:chains/evm/contracts/offRamp/OffRamp.sol:75'
    ;;
  *)
    echo "unsupported event key: $event_key" >&2
    exit 2
    ;;
esac

receipt=$(rpc eth_getTransactionReceipt "[\"$tx_hash\"]")
log_filter='[.logs[] | select((.topics[0]|ascii_downcase)==($topic|ascii_downcase) and (.address|ascii_downcase)==$emitter)'
if [ -n "$expected_log_index" ]; then
  log_filter="$log_filter | select((.logIndex|ascii_downcase)==(\$index|ascii_downcase))"
fi
log_filter="$log_filter]"
logs=$(printf '%s' "$receipt" | jq -c --arg topic "$topic0" --arg emitter "$expected_emitter" \
  --arg index "$expected_log_index" "$log_filter")
log_count=$(printf '%s' "$logs" | jq 'length')
if [ "$log_count" -ne 1 ]; then
  echo "expected exactly one $event_name log from $expected_emitter in $tx_hash, found $log_count" >&2
  exit 1
fi
log=$(printf '%s' "$logs" | jq -c '.[0]')
block_number_hex=$(printf '%s' "$log" | jq -r '.blockNumber')
block=$(rpc eth_getBlockByNumber "[\"$block_number_hex\",false]")
transaction=$(rpc eth_getTransactionByHash "[\"$tx_hash\"]")
contract_address=$(printf '%s' "$log" | jq -r '.address')
type_and_version=$(contract_type_and_version "$contract_address" "$block_number_hex")
[ "$type_and_version" = "$expected_version" ] || {
  echo "typeAndVersion mismatch: expected $expected_version, got $type_and_version" >&2
  exit 1
}

topic_actual=$("$CAST" sig-event "$signature")
if [ "$(printf '%s' "$topic_actual" | tr '[:upper:]' '[:lower:]')" != "$topic0" ]; then
  echo "signature topic mismatch for $event_key" >&2
  exit 1
fi

data=$(printf '%s' "$log" | jq -r '.data')
case "$event_key" in
  v2_send)
    cast_decoded=$("$CAST" abi-decode --json 'f()(address,uint256,bytes,(address,uint32,uint32,uint256,bytes)[],bytes[])' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq \
      --arg destChainSelector "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[1]')")" \
      --arg sender "0x$(printf '%s' "$log" | jq -r '.topics[2]' | tail -c 41)" \
      --arg messageId "$(printf '%s' "$log" | jq -r '.topics[3]')" \
      '{destChainSelector:$destChainSelector,sender:$sender,messageId:$messageId,
        feeToken:.[0],tokenAmountBeforeTokenPoolFees:(.[1]|tostring),encodedMessage:.[2],
        receipts:(.[3]|map({issuer:.[0],destGasLimit:(.[1]|tostring),
          destBytesOverhead:(.[2]|tostring),feeTokenAmount:(.[3]|tostring),extraArgs:.[4]})),
        verifierBlobs:.[4]}')
    encoded_message=$(printf '%s' "$decoded" | jq -r '.encodedMessage')
    packed_message=$("$SCRIPT_DIR/decode-message-v1.sh" "$encoded_message")
    message_hash=$("$CAST" keccak "$encoded_message")
    message_id=$(printf '%s' "$decoded" | jq -r '.messageId')
    [ "$message_hash" = "$message_id" ] || { echo "MessageV1 hash mismatch" >&2; exit 1; }
    ;;
  v2_execution)
    cast_decoded=$("$CAST" abi-decode --json 'f()(uint8,bytes)' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq \
      --arg sourceChainSelector "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[1]')")" \
      --arg messageNumber "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[2]')")" \
      --arg messageId "$(printf '%s' "$log" | jq -r '.topics[3]')" \
      '{sourceChainSelector:$sourceChainSelector,messageNumber:$messageNumber,
        messageId:$messageId,state:(.[0]|tostring),returnData:.[1]}')
    packed_message=null
    ;;
  v2_dest_config)
    cast_decoded=$("$CAST" abi-decode --json 'f()(uint64,(uint64,address,uint8,bool,uint16,uint16,uint32,address[],address[],address,bytes))' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq \
      --arg destChainSelector "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[1]')")" \
      '.[1] as $c | {destChainSelector:$destChainSelector,messageNumber:(.[0]|tostring),
        config:{destChainSelector:($c[0]|tostring),router:$c[1],addressBytesLength:($c[2]|tostring),
          tokenReceiverAllowed:$c[3],messageNetworkFeeUSDCents:($c[4]|tostring),
          tokenNetworkFeeUSDCents:($c[5]|tostring),baseExecutionGasCost:($c[6]|tostring),
          defaultCCVs:$c[7],laneMandatedCCVs:$c[8],defaultExecutor:$c[9],offRamp:$c[10]}}')
    packed_message=null
    ;;
  v1_6_send)
    cast_decoded=$("$CAST" abi-decode --json 'f()(((bytes32,uint64,uint64,uint64,uint64),address,bytes,bytes,bytes,address,uint256,uint256,(address,bytes,bytes,uint256,bytes)[]))' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq \
      --arg destChainSelector "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[1]')")" \
      --arg sequenceNumber "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[2]')")" \
      '.[0] as $m | {destChainSelector:$destChainSelector,sequenceNumber:$sequenceNumber,
        message:{header:{messageId:$m[0][0],sourceChainSelector:($m[0][1]|tostring),
          destChainSelector:($m[0][2]|tostring),sequenceNumber:($m[0][3]|tostring),nonce:($m[0][4]|tostring)},
          sender:$m[1],data:$m[2],receiver:$m[3],extraArgs:$m[4],feeToken:$m[5],
          feeTokenAmount:($m[6]|tostring),feeValueJuels:($m[7]|tostring),
          tokenAmounts:($m[8]|map({sourcePoolAddress:.[0],destTokenAddress:.[1],
            extraData:.[2],amount:(.[3]|tostring),destExecData:.[4]}))}}')
    packed_message=null
    ;;
  v1_6_commit)
    cast_decoded=$("$CAST" abi-decode --json 'f()((uint64,bytes,uint64,uint64,bytes32)[],(uint64,bytes,uint64,uint64,bytes32)[],((address,uint224)[],(uint64,uint224)[]))' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq '
      def roots: map({sourceChainSelector:(.[0]|tostring),onRampAddress:.[1],
        minSeqNr:(.[2]|tostring),maxSeqNr:(.[3]|tostring),merkleRoot:.[4]});
      {blessedMerkleRoots:(.[0]|roots),unblessedMerkleRoots:(.[1]|roots),
       priceUpdates:{tokenPriceUpdates:(.[2][0]|map({sourceToken:.[0],usdPerToken:(.[1]|tostring)})),
        gasPriceUpdates:(.[2][1]|map({destChainSelector:(.[0]|tostring),usdPerUnitGas:(.[1]|tostring)}))}}')
    packed_message=null
    ;;
  v1_6_execution)
    cast_decoded=$("$CAST" abi-decode --json 'f()(bytes32,uint8,bytes,uint256)' "$data")
    decoded=$(printf '%s' "$cast_decoded" | jq \
      --arg sourceChainSelector "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[1]')")" \
      --arg sequenceNumber "$(hex_to_dec "$(printf '%s' "$log" | jq -r '.topics[2]')")" \
      --arg messageId "$(printf '%s' "$log" | jq -r '.topics[3]')" \
      '{sourceChainSelector:$sourceChainSelector,sequenceNumber:$sequenceNumber,
        messageId:$messageId,messageHash:.[0],state:(.[1]|tostring),returnData:.[2],gasUsed:(.[3]|tostring)}')
    packed_message=null
    ;;
esac
decoded=$(printf '%s' "$decoded" | jq 'walk(if type=="string" and startswith("0x") then ascii_downcase else . end)')

block_number=$(hex_to_dec "$block_number_hex")
block_timestamp=$(hex_to_dec "$(printf '%s' "$block" | jq -r '.timestamp')")
tx_index=$(hex_to_dec "$(printf '%s' "$log" | jq -r '.transactionIndex')")
log_index=$(hex_to_dec "$(printf '%s' "$log" | jq -r '.logIndex')")
selector=$(printf '%s' "$transaction" | jq -r '.input[0:10]')
fetched_at=$(date -u +'%Y-%m-%dT%H:%M:%SZ')
cast_version=$("$CAST" --version | head -1)
curl_version=$(curl --version | head -1)
jq_version=$(jq --version)

mkdir -p "$(dirname "$output")"
jq -n \
  --arg description "$event_name emitted by $type_and_version on $NETWORK_NAME" \
  --arg networkName "$NETWORK_NAME" --arg chainId "$CHAIN_ID" \
  --arg chainSelector "$CHAIN_SELECTOR" --arg contractAddress "$contract_address" \
  --arg typeAndVersion "$type_and_version" --arg eventName "$event_name" \
  --arg signature "$signature" --arg topic0 "$topic0" --arg citation "$citation" \
  --argjson log "$log" --arg blockNumber "$block_number" \
  --arg blockHash "$(printf '%s' "$block" | jq -r '.hash')" \
  --arg blockTimestamp "$block_timestamp" \
  --arg txHash "$tx_hash" --arg txFrom "$(printf '%s' "$transaction" | jq -r '.from')" \
  --arg txTo "$(printf '%s' "$transaction" | jq -r '.to')" --arg selector "$selector" \
  --arg txIndex "$tx_index" --arg logIndex "$log_index" \
  --argjson decoded "$decoded" --argjson packedMessage "$packed_message" \
  --arg rpcHost "$(rpc_host)" --arg fetchedAt "$fetched_at" \
  --arg castVersion "$cast_version" \
  --arg curlVersion "$curl_version" --arg jqVersion "$jq_version" \
  '{description:$description,
    network:{name:$networkName,chainId:$chainId,chainSelector:$chainSelector},
    contract:{address:$contractAddress,typeAndVersion:$typeAndVersion},
    event:{name:$eventName,signature:$signature,topic0:$topic0,source:$citation},
    log:{address:$log.address,topics:$log.topics,data:$log.data,blockNumber:$log.blockNumber,
      blockHash:$log.blockHash,transactionHash:$log.transactionHash,
      transactionIndex:$log.transactionIndex,logIndex:$log.logIndex},
    block:{number:$blockNumber,hash:$blockHash,timestamp:$blockTimestamp},
    transaction:{hash:$txHash,from:$txFrom,to:$txTo,selector:$selector,index:$txIndex},
    decoded:$decoded,
    provenance:{rpcHost:$rpcHost,fetchedAt:$fetchedAt,
      tools:{cast:$castVersion,curl:$curlVersion,jq:$jqVersion}}}
    + (if $packedMessage==null then {} else {packedMessage:$packedMessage} end)' > "$output"

echo "$output"
