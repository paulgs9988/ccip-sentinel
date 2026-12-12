// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimTypes } from "./SimTypes.sol";

// Test stand-in codec for 1.6 event payloads and message identifiers.
library SimMessage16 {
  bytes32 internal constant MESSAGE_HASH_TYPE = keccak256("EVM2AnyMessageHashV1");
  bytes32 internal constant ANY_2_EVM_MESSAGE_HASH = keccak256("Any2EVMMessageHashV1");

  function messageId(SimTypes.EVM2AnyRampMessage memory message, address onRamp) internal pure returns (bytes32) {
    bytes32 metadata = keccak256(
      abi.encode(MESSAGE_HASH_TYPE, message.header.sourceChainSelector, message.header.destChainSelector, onRamp)
    );
    bytes32 fixedFields = keccak256(
      abi.encode(
        message.sender, message.header.sequenceNumber, message.header.nonce, message.feeToken, message.feeTokenAmount
      )
    );
    return keccak256(
      abi.encode(
        bytes32(0),
        metadata,
        fixedFields,
        keccak256(message.receiver),
        keccak256(message.data),
        keccak256(abi.encode(message.tokenAmounts)),
        keccak256(message.extraArgs)
      )
    );
  }

  function messageHash(SimTypes.Any2EVMRampMessage memory message, bytes memory onRampAddress)
    internal
    pure
    returns (bytes32)
  {
    bytes32 metadataHash = keccak256(
      abi.encode(
        ANY_2_EVM_MESSAGE_HASH,
        message.header.sourceChainSelector,
        message.header.destChainSelector,
        keccak256(onRampAddress)
      )
    );
    bytes32 fixedFields = keccak256(
      abi.encode(
        message.header.messageId,
        message.receiver,
        message.header.sequenceNumber,
        message.gasLimit,
        message.header.nonce
      )
    );
    return keccak256(
      abi.encode(
        bytes32(0),
        metadataHash,
        fixedFields,
        keccak256(message.sender),
        keccak256(message.data),
        keccak256(abi.encode(message.tokenAmounts))
      )
    );
  }
}
