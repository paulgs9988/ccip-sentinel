// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

// Test stand-in data layouts shared by the local harness.
library SimTypes {
  struct EVMTokenAmount {
    address token;
    uint256 amount;
  }

  struct EVM2AnyMessage {
    bytes receiver;
    bytes data;
    EVMTokenAmount[] tokenAmounts;
    address feeToken;
    bytes extraArgs;
  }

  struct Receipt {
    address issuer;
    uint32 destGasLimit;
    uint32 destBytesOverhead;
    uint256 feeTokenAmount;
    bytes extraArgs;
  }

  struct RampMessageHeader {
    bytes32 messageId;
    uint64 sourceChainSelector;
    uint64 destChainSelector;
    uint64 sequenceNumber;
    uint64 nonce;
  }

  struct EVM2AnyTokenTransfer {
    address sourcePoolAddress;
    bytes destTokenAddress;
    bytes extraData;
    uint256 amount;
    bytes destExecData;
  }

  struct EVM2AnyRampMessage {
    RampMessageHeader header;
    address sender;
    bytes data;
    bytes receiver;
    bytes extraArgs;
    address feeToken;
    uint256 feeTokenAmount;
    uint256 feeValueJuels;
    EVM2AnyTokenTransfer[] tokenAmounts;
  }

  struct Any2EVMTokenTransfer {
    bytes sourcePoolAddress;
    address destTokenAddress;
    uint32 destGasAmount;
    bytes extraData;
    uint256 amount;
  }

  struct Any2EVMRampMessage {
    RampMessageHeader header;
    bytes sender;
    bytes data;
    address receiver;
    uint256 gasLimit;
    Any2EVMTokenTransfer[] tokenAmounts;
  }

  struct ExecutionReport {
    uint64 sourceChainSelector;
    Any2EVMRampMessage[] messages;
    bytes[][] offchainTokenData;
    bytes32[] proofs;
    uint256 proofFlagBits;
  }

  struct GasLimitOverride {
    uint256 receiverExecutionGasLimit;
    uint32[] tokenGasOverrides;
  }

  struct MerkleRoot {
    uint64 sourceChainSelector;
    bytes onRampAddress;
    uint64 minSeqNr;
    uint64 maxSeqNr;
    bytes32 merkleRoot;
  }

  struct TokenPriceUpdate {
    address sourceToken;
    uint224 usdPerToken;
  }

  struct GasPriceUpdate {
    uint64 destChainSelector;
    uint224 usdPerUnitGas;
  }

  struct PriceUpdates {
    TokenPriceUpdate[] tokenPriceUpdates;
    GasPriceUpdate[] gasPriceUpdates;
  }
}

