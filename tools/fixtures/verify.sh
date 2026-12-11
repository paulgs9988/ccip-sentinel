#!/bin/sh

# Re-fetch a fixture and compare every node-sourced field.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <fixture.json>" >&2
  exit 2
fi

fixture=$1

configure_network() {
  case "$1" in
    ethereum-mainnet) network_config ethereum ;;
    ethereum-mainnet-arbitrum-1) network_config arbitrum ;;
    ethereum-mainnet-base-1) network_config base ;;
    binance_smart_chain-mainnet) network_config bsc ;;
    ethereum-testnet-sepolia) network_config sepolia ;;
    *) echo "no public RPC configured for $1" >&2; return 1 ;;
  esac
}

if jq -e '(.receipts|type)=="array"' "$fixture" >/dev/null; then
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT HUP INT TERM
  jq -c '.receipts[]' "$fixture" > "$work/receipts"
  while IFS= read -r stored; do
    network=$(printf '%s' "$stored" | jq -r '.network.name')
    configure_network "$network"
    [ "$(printf '%s' "$stored" | jq -r '.rpcHost')" = "$(rpc_host)" ] || {
      echo "configured RPC host differs from receipt observation" >&2
      exit 1
    }
    tx_hash=$(printf '%s' "$stored" | jq -r '.transactionHash')
    receipt=$(rpc eth_getTransactionReceipt "[\"$tx_hash\"]")
    live=$(printf '%s' "$receipt" | jq -c \
      --arg blockNumber "$(hex_to_dec "$(printf '%s' "$receipt" | jq -r '.blockNumber')")" \
      '{transactionHash:.transactionHash,blockNumber:$blockNumber,logCount:(.logs|length),
        logs:[.logs[] | {logIndex,address,topic0:(.topics[0] // null)}]}')
    expected=$(printf '%s' "$stored" | jq -c \
      '{transactionHash,blockNumber,logCount,logs}')
    [ "$(printf '%s' "$live" | jq -S -c .)" = "$(printf '%s' "$expected" | jq -S -c .)" ] || {
      echo "receipt logs differ for $tx_hash" >&2
      exit 1
    }
    echo "verified receipt $tx_hash on $network"
  done < "$work/receipts"
  echo "verified $fixture"
  exit 0
fi

network=$(jq -r '.network.name' "$fixture")
configure_network "$network"
tx_hash=$(jq -r '.transaction.hash' "$fixture")
log_index=$(jq -r '.log.logIndex' "$fixture")
receipt=$(rpc eth_getTransactionReceipt "[\"$tx_hash\"]")
live_log=$(printf '%s' "$receipt" | jq -c --arg index "$log_index" \
  '.logs[] | select((.logIndex|ascii_downcase)==($index|ascii_downcase)) |
   {address,topics,data,blockNumber,blockHash,transactionHash,transactionIndex,logIndex}')
stored_log=$(jq -c '.log' "$fixture")
[ -n "$live_log" ] || { echo "log index $log_index is absent from $tx_hash" >&2; exit 1; }

if [ "$(printf '%s' "$live_log" | jq -S -c .)" != "$(printf '%s' "$stored_log" | jq -S -c .)" ]; then
  echo "log differs from fixture" >&2
  echo "stored: $(printf '%s' "$stored_log" | jq -S -c .)" >&2
  echo "live:   $(printf '%s' "$live_log" | jq -S -c .)" >&2
  exit 1
fi

block_hex=$(jq -r '.log.blockNumber' "$fixture")
block=$(rpc eth_getBlockByNumber "[\"$block_hex\",false]")
live_block=$(printf '%s' "$block" | jq -c \
  --arg number "$(hex_to_dec "$block_hex")" \
  --arg timestamp "$(hex_to_dec "$(printf '%s' "$block" | jq -r '.timestamp')")" \
  '{number:$number,hash:.hash,timestamp:$timestamp}')
stored_block=$(jq -c '.block' "$fixture")
[ "$(printf '%s' "$live_block" | jq -S -c .)" = "$(printf '%s' "$stored_block" | jq -S -c .)" ] || {
  echo "block fields differ from fixture" >&2; exit 1;
}

tx=$(rpc eth_getTransactionByHash "[\"$tx_hash\"]")
live_tx=$(printf '%s' "$tx" | jq -c \
  --arg index "$(hex_to_dec "$(printf '%s' "$tx" | jq -r '.transactionIndex')")" \
  '{hash:.hash,from:.from,to:.to,selector:.input[0:10],index:$index}')
stored_tx=$(jq -c '.transaction' "$fixture")
[ "$(printf '%s' "$live_tx" | jq -S -c .)" = "$(printf '%s' "$stored_tx" | jq -S -c .)" ] || {
  echo "transaction fields differ from fixture" >&2; exit 1;
}

contract=$(jq -r '.contract.address' "$fixture")
live_version=$(contract_type_and_version "$contract" "$block_hex")
stored_version=$(jq -r '.contract.typeAndVersion' "$fixture")
[ "$live_version" = "$stored_version" ] || {
  echo "typeAndVersion differs: stored=$stored_version live=$live_version" >&2; exit 1;
}

echo "verified $fixture"
