#!/bin/sh

# Decode one fixture's topics and data from the ABI descriptors in abi.json.
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
. "$SCRIPT_DIR/common.sh"

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <abi.json> <fixture.json>" >&2
  exit 2
fi

abi=$1
fixture=$2
indexed_file=$(mktemp)
args_file=$(mktemp)
trap 'rm -f "$indexed_file" "$args_file"' EXIT HUP INT TERM
case "$fixture" in
  */v2_0/*) family=v2_0 ;;
  */v1_6/*) family=v1_6 ;;
  *) echo "$fixture: unsupported fixture family" >&2; exit 1 ;;
esac

event_name=$(jq -r '.event.name' "$fixture")
contract_version=$(jq -r '.contract.typeAndVersion' "$fixture")
descriptor=$(jq -c --arg family "$family" --arg event "$event_name" \
  --arg version "$contract_version" \
  '[.events[] | select(.family==$family and .name==$event and .expectedTypeAndVersion==$version)]' "$abi")
[ "$(printf '%s' "$descriptor" | jq 'length')" -eq 1 ] || {
  echo "$fixture: ABI lookup did not return exactly one event" >&2
  exit 1
}
descriptor=$(printf '%s' "$descriptor" | jq -c '.[0]')

indexed_count=$(printf '%s' "$descriptor" | jq '[.inputs[] | select(.indexed)] | length')
topic_count=$(jq '.log.topics | length' "$fixture")
[ "$topic_count" -eq $((indexed_count + 1)) ] || {
  echo "$fixture: topic count does not match ABI" >&2
  exit 1
}

indexed='{}'
topic_number=1
printf '%s' "$descriptor" | jq -c '.inputs[] | select(.indexed)' | while IFS= read -r input; do
  name=$(printf '%s' "$input" | jq -r '.name')
  type=$(printf '%s' "$input" | jq -r '.type')
  topic=$(jq -r --argjson index "$topic_number" '.log.topics[$index]' "$fixture")
  case "$type" in
    uint*|int*) value=$(hex_to_dec "$topic") ;;
    address) value="0x$(printf '%s' "$topic" | tail -c 40 | tr '[:upper:]' '[:lower:]')" ;;
    bytes32) value=$(printf '%s' "$topic" | tr '[:upper:]' '[:lower:]') ;;
    *) echo "$fixture: unsupported indexed ABI type $type" >&2; exit 1 ;;
  esac
  indexed=$(printf '%s' "$indexed" | jq -c --arg name "$name" --arg value "$value" '. + {($name):$value}')
  topic_number=$((topic_number + 1))
  printf '%s\n' "$indexed" > "$indexed_file"
done
if [ "$indexed_count" -eq 0 ]; then
  indexed='{}'
else
  indexed=$(cat "$indexed_file")
fi

nonindexed=$(printf '%s' "$descriptor" | jq -c '[.inputs[] | select(.indexed|not)]')
types=$(printf '%s' "$nonindexed" | jq -r '
  def canonical:
    if (.type|startswith("tuple")) then
      "(" + ([.components[] | canonical] | join(",")) + ")" + (.type|ltrimstr("tuple"))
    else .type end;
  [.[] | canonical] | join(",")')
data=$(jq -r '.log.data' "$fixture")
if [ -n "$types" ]; then
  values=$("$CAST" abi-decode --json "f()($types)" "$data")
else
  values='[]'
fi

jq -nr --argjson inputs "$nonindexed" --argjson values "$values" '
  def argument($d; $v):
    if ($d.type|endswith("[]")) then
      ($d + {type:($d.type|rtrimstr("[]"))}) as $element |
      "[" + ([$v[] | argument($element; .)] | join(",")) + "]"
    elif ($d.type|startswith("tuple")) then
      "(" + ([range(0; $d.components|length) as $i |
        argument($d.components[$i]; $v[$i])] | join(",")) + ")"
    else ($v|tostring) end;
  range(0; $inputs|length) as $i | argument($inputs[$i]; $values[$i])' > "$args_file"
set --
while IFS= read -r argument; do
  set -- "$@" "$argument"
done < "$args_file"
reencoded=$("$CAST" abi-encode "f($types)" "$@")
[ "$(printf '%s' "$reencoded" | tr '[:upper:]' '[:lower:]')" = \
  "$(printf '%s' "$data" | tr '[:upper:]' '[:lower:]')" ] || {
  echo "[check:event-data-roundtrip] $fixture: decoded ABI values do not consume exactly log.data" >&2
  exit 1
}

decoded_nonindexed=$(jq -nc --argjson inputs "$nonindexed" --argjson values "$values" '
  def scalar($d; $v):
    if ($d.type|test("^(u?int)[0-9]*$")) then ($v|tostring)
    elif $d.type == "address" or ($d.type|startswith("bytes")) then ($v|ascii_downcase)
    else $v end;
  def decode($d; $v):
    if ($d.type|endswith("[]")) then
      ($d + {type:($d.type|rtrimstr("[]"))}) as $element |
      [$v[] | decode($element; .)]
    elif ($d.type|startswith("tuple")) then
      reduce range(0; $d.components|length) as $i
        ({}; . + {($d.components[$i].name):decode($d.components[$i]; $v[$i])})
    else scalar($d; $v) end;
  reduce range(0; $inputs|length) as $i
    ({}; . + {($inputs[$i].name):decode($inputs[$i]; $values[$i])})')

jq -n --argjson indexed "$indexed" --argjson decoded "$decoded_nonindexed" '$indexed + $decoded'
