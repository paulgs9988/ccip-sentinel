#!/bin/sh

set -eu

CAST=${CAST:-cast}

chain_metadata_for_id() {
  case "$1" in
    1) printf '%s\t%s\n' ethereum-mainnet 5009297550715157269 ;;
    56) printf '%s\t%s\n' binance_smart_chain-mainnet 11344663589394136015 ;;
    8453) printf '%s\t%s\n' ethereum-mainnet-base-1 15971525489660198786 ;;
    42161) printf '%s\t%s\n' ethereum-mainnet-arbitrum-1 4949039107694359620 ;;
    11155111) printf '%s\t%s\n' ethereum-testnet-sepolia 16015286601757825753 ;;
    *) return 1 ;;
  esac
}

network_config() {
  case "$1" in
    ethereum)
      CHAIN_ID=1
      RPC_URL=https://eth.drpc.org
      ;;
    arbitrum)
      CHAIN_ID=42161
      RPC_URL=https://arb1.arbitrum.io/rpc
      ;;
    base)
      CHAIN_ID=8453
      RPC_URL=https://base-rpc.publicnode.com
      ;;
    bsc)
      CHAIN_ID=56
      RPC_URL=https://bsc-rpc.publicnode.com
      ;;
    sepolia)
      CHAIN_ID=11155111
      RPC_URL=https://ethereum-sepolia-rpc.publicnode.com
      ;;
    *)
      echo "unsupported network: $1" >&2
      return 1
      ;;
  esac
  metadata=$(chain_metadata_for_id "$CHAIN_ID")
  NETWORK_NAME=$(printf '%s\n' "$metadata" | cut -f 1)
  CHAIN_SELECTOR=$(printf '%s\n' "$metadata" | cut -f 2)
}

rpc() {
  method=$1
  params=$2
  body=$(jq -nc --arg method "$method" --argjson params "$params" \
    '{jsonrpc:"2.0",id:1,method:$method,params:$params}')
  response=$(curl -sS --retry 3 --retry-delay 2 \
    -H 'content-type: application/json' --data "$body" "$RPC_URL")
  sleep 1
  error=$(printf '%s' "$response" | jq -r '.error.message // empty')
  if [ -n "$error" ]; then
    echo "JSON-RPC $method failed: $error" >&2
    return 1
  fi
  printf '%s\n' "$response" | jq -r 'if (.result|type)=="string" then .result else (.result|tojson) end'
}

hex_to_dec() {
  "$CAST" to-dec "$1"
}

rpc_host() {
  printf '%s\n' "$RPC_URL" | sed -E 's#^https?://([^/]+).*#\1#'
}

contract_type_and_version() {
  contract_address=$1
  block_tag=$2
  if ! encoded_version=$(rpc eth_call "[{\"to\":\"$contract_address\",\"data\":\"0x181f5a77\"},\"$block_tag\"]"); then
    encoded_version=$(rpc eth_call "[{\"to\":\"$contract_address\",\"data\":\"0x181f5a77\"},\"latest\"]")
  fi
  "$CAST" abi-decode --json 'f()(string)' "$encoded_version" | jq -r '.[0]'
}
