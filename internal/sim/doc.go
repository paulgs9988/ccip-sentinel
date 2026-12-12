// Package sim drives the local Solidity harness described by
// docs/spec/ARCHITECTURE.md section 32.
//
// Anvil 1.5.1 was measured with its default 32 slots per epoch. Its safe tag
// stayed at genesis through block 32 and then followed head-32; finalized
// stayed at genesis through block 64 and then followed head-64. anvil_reorg
// replaced the requested newest blocks at the same heights. Logs from the old
// blocks disappeared from both range-filtered and old-block-hash-filtered
// eth_getLogs, eth_getBlockByHash returned null for an old hash, and blocks
// below the replaced range retained their hashes. A selected raw transaction
// placed in a chosen replacement block kept its message id while acquiring a
// different block hash. A reorganization whose oldest replacement is one
// above finalized was accepted; one that replaced finalized was refused.
// AdvanceFinalizedTo lets tests put the finalized tag at an exact height
// without depending on the node's configured epoch length.
package sim
