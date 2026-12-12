// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { TestBase } from "./TestBase.sol";
import { SimMessageV1 } from "../src/SimMessageV1.sol";
import { SimMessage16 } from "../src/SimMessage16.sol";
import { SimTypes } from "../src/SimTypes.sol";

// Test stand-in wrapper that exposes the local codecs to fixture tests.
contract CodecHarness {
  function encodeV1(SimMessageV1.Message calldata message) external pure returns (bytes memory) {
    return SimMessageV1.encode(message);
  }

  function decodeV1(bytes calldata encoded) external pure returns (SimMessageV1.Message memory) {
    return SimMessageV1.decode(encoded);
  }

  function encodeToken(SimMessageV1.TokenTransfer calldata transfer) external pure returns (bytes memory) {
    return SimMessageV1.encodeTokenTransfer(transfer);
  }

  function messageId16(SimTypes.EVM2AnyRampMessage calldata message, address onRamp) external pure returns (bytes32) {
    return SimMessage16.messageId(message, onRamp);
  }
}

// Test stand-in fixture checks against public-log bytes preserved by the project.
contract CodecFixturesTest is TestBase {
  struct DestChainConfig20 {
    uint64 destChainSelector;
    address router;
    uint8 addressBytesLength;
    bool tokenReceiverAllowed;
    uint16 messageNetworkFeeUSDCents;
    uint16 tokenNetworkFeeUSDCents;
    uint32 baseExecutionGasCost;
    address[] defaultCCVs;
    address[] laneMandatedCCVs;
    address defaultExecutor;
    bytes offRamp;
  }

  CodecHarness private immutable i_codec = new CodecHarness();

  function testAllV20PackedSendFixtures() external view {
    _checkV20("../fixtures/golden/v2_0/ccip_message_sent/ethereum-1.json", true);
    _checkV20("../fixtures/golden/v2_0/ccip_message_sent/bsc-1.json", true);
    _checkV20("../fixtures/golden/v2_0/ccip_message_sent/base-1.json", false);
  }

  function testAllV16SendFixtures() external view {
    _checkV16Send("../fixtures/golden/v1_6/ccip_message_sent/sepolia-1.json", 0);
    _checkV16Send("../fixtures/golden/v1_6/ccip_message_sent/sepolia-2.json", 1);
    _checkV16Send("../fixtures/golden/v1_6/ccip_message_sent/base-1.json", 1);
  }

  function testAllV16CommitFixtures() external view {
    _checkV16Commit("../fixtures/golden/v1_6/commit_report_accepted/ethereum-1.json", 0, 0, 0, 1);
    _checkV16Commit("../fixtures/golden/v1_6/commit_report_accepted/ethereum-2.json", 0, 1, 0, 0);
    _checkV16Commit("../fixtures/golden/v1_6/commit_report_accepted/sepolia-1.json", 0, 0, 2, 0);
    _checkV16Commit("../fixtures/golden/v1_6/commit_report_accepted/base-1.json", 0, 0, 0, 1);
  }

  function testAllV16ExecutionFixtures() external view {
    _checkV16Execution("../fixtures/golden/v1_6/execution_state_changed/ethereum-1.json");
    _checkV16Execution("../fixtures/golden/v1_6/execution_state_changed/ethereum-2.json");
    _checkV16Execution("../fixtures/golden/v1_6/execution_state_changed/base-1.json");
  }

  function testAllV20ExecutionFixtures() external view {
    _checkV20Execution("../fixtures/golden/v2_0/execution_state_changed/arbitrum-1.json");
    _checkV20Execution("../fixtures/golden/v2_0/execution_state_changed/ethereum-1.json");
    _checkV20Execution("../fixtures/golden/v2_0/execution_state_changed/ethereum-2.json");
  }

  function testV20DestinationConfigFixture() external view {
    string memory json = vm.readFile("../fixtures/golden/v2_0/dest_chain_config_set/ethereum-1.json");
    address[] memory defaults = new address[](1);
    defaults[0] = _address(json, ".decoded.config.defaultCCVs[0]");
    DestChainConfig20 memory config = DestChainConfig20({
      destChainSelector: uint64(_uint(json, ".decoded.config.destChainSelector")),
      router: _address(json, ".decoded.config.router"),
      addressBytesLength: uint8(_uint(json, ".decoded.config.addressBytesLength")),
      tokenReceiverAllowed: false,
      messageNetworkFeeUSDCents: uint16(_uint(json, ".decoded.config.messageNetworkFeeUSDCents")),
      tokenNetworkFeeUSDCents: uint16(_uint(json, ".decoded.config.tokenNetworkFeeUSDCents")),
      baseExecutionGasCost: uint32(_uint(json, ".decoded.config.baseExecutionGasCost")),
      defaultCCVs: defaults,
      laneMandatedCCVs: new address[](0),
      defaultExecutor: _address(json, ".decoded.config.defaultExecutor"),
      offRamp: _bytes(json, ".decoded.config.offRamp")
    });
    bytes memory encoded = abi.encode(uint64(_uint(json, ".decoded.messageNumber")), config);
    assertEq(encoded, _bytes(json, ".log.data"), "2.0 destination config data differs");
  }

  function _checkV20(string memory path, bool hasToken) private view {
    string memory json = vm.readFile(path);
    SimMessageV1.Message memory message = SimMessageV1.Message({
      sourceChainSelector: uint64(_uint(json, ".packedMessage.sourceChainSelector")),
      destChainSelector: uint64(_uint(json, ".packedMessage.destChainSelector")),
      messageNumber: uint64(_uint(json, ".packedMessage.messageNumber")),
      executionGasLimit: uint32(_uint(json, ".packedMessage.executionGasLimit")),
      ccipReceiveGasLimit: uint32(_uint(json, ".packedMessage.ccipReceiveGasLimit")),
      finality: _bytes4(json, ".packedMessage.finality"),
      ccvAndExecutorHash: _bytes32(json, ".packedMessage.ccvAndExecutorHash"),
      onRampAddress: _bytes(json, ".packedMessage.onRampAddress"),
      offRampAddress: _bytes(json, ".packedMessage.offRampAddress"),
      sender: _bytes(json, ".packedMessage.sender"),
      receiver: _bytes(json, ".packedMessage.receiver"),
      destBlob: _bytes(json, ".packedMessage.destBlob"),
      tokenTransfer: bytes(""),
      data: _bytes(json, ".packedMessage.data")
    });
    if (hasToken) {
      SimMessageV1.TokenTransfer memory transfer = SimMessageV1.TokenTransfer({
        amount: _uint(json, ".packedMessage.tokenTransfer.amount"),
        sourcePoolAddress: _bytes(json, ".packedMessage.tokenTransfer.sourcePoolAddress"),
        sourceTokenAddress: _bytes(json, ".packedMessage.tokenTransfer.sourceTokenAddress"),
        destTokenAddress: _bytes(json, ".packedMessage.tokenTransfer.destTokenAddress"),
        tokenReceiver: _bytes(json, ".packedMessage.tokenTransfer.tokenReceiver"),
        extraData: _bytes(json, ".packedMessage.tokenTransfer.extraData")
      });
      message.tokenTransfer = i_codec.encodeToken(transfer);
    }
    bytes memory expected = _bytes(json, ".decoded.encodedMessage");
    bytes memory encoded = i_codec.encodeV1(message);
    assertEq(encoded, expected, "packed message differs from fixture");
    assertEq(keccak256(encoded), _bytes32(json, ".decoded.messageId"), "2.0 message id differs");
    SimMessageV1.Message memory decoded = i_codec.decodeV1(encoded);
    assertEq(decoded.messageNumber, message.messageNumber, "message number round trip");
    assertEq(decoded.receiver, message.receiver, "receiver round trip");
    assertEq(decoded.data, message.data, "data round trip");
  }

  function _checkV16Send(string memory path, uint256 tokenCount) private view {
    string memory json = vm.readFile(path);
    SimTypes.EVM2AnyRampMessage memory message = _v16SendMessage(json, tokenCount);
    assertEq(abi.encode(message), _bytes(json, ".log.data"), "1.6 send data differs from fixture");
    assertEq(
      i_codec.messageId16(message, _address(json, ".log.address")), message.header.messageId, "1.6 message id differs"
    );
  }

  function _v16SendMessage(string memory json, uint256 tokenCount)
    private
    pure
    returns (SimTypes.EVM2AnyRampMessage memory message)
  {
    SimTypes.EVM2AnyTokenTransfer[] memory tokens = new SimTypes.EVM2AnyTokenTransfer[](tokenCount);
    for (uint256 i; i < tokenCount; ++i) {
      string memory base = string.concat(".decoded.message.tokenAmounts[", _digit(i), "]");
      tokens[i] = SimTypes.EVM2AnyTokenTransfer({
        sourcePoolAddress: _address(json, string.concat(base, ".sourcePoolAddress")),
        destTokenAddress: _bytes(json, string.concat(base, ".destTokenAddress")),
        extraData: _bytes(json, string.concat(base, ".extraData")),
        amount: _uint(json, string.concat(base, ".amount")),
        destExecData: _bytes(json, string.concat(base, ".destExecData"))
      });
    }
    message = SimTypes.EVM2AnyRampMessage({
      header: SimTypes.RampMessageHeader({
        messageId: _bytes32(json, ".decoded.message.header.messageId"),
        sourceChainSelector: uint64(_uint(json, ".decoded.message.header.sourceChainSelector")),
        destChainSelector: uint64(_uint(json, ".decoded.message.header.destChainSelector")),
        sequenceNumber: uint64(_uint(json, ".decoded.message.header.sequenceNumber")),
        nonce: uint64(_uint(json, ".decoded.message.header.nonce"))
      }),
      sender: _address(json, ".decoded.message.sender"),
      data: _bytes(json, ".decoded.message.data"),
      receiver: _bytes(json, ".decoded.message.receiver"),
      extraArgs: _bytes(json, ".decoded.message.extraArgs"),
      feeToken: _address(json, ".decoded.message.feeToken"),
      feeTokenAmount: _uint(json, ".decoded.message.feeTokenAmount"),
      feeValueJuels: _uint(json, ".decoded.message.feeValueJuels"),
      tokenAmounts: tokens
    });
  }

  function _checkV16Commit(
    string memory path,
    uint256 blessedCount,
    uint256 unblessedCount,
    uint256 tokenPriceCount,
    uint256 gasPriceCount
  ) private view {
    string memory json = vm.readFile(path);
    SimTypes.MerkleRoot[] memory blessed = _roots(json, ".decoded.blessedMerkleRoots", blessedCount);
    SimTypes.MerkleRoot[] memory unblessed = _roots(json, ".decoded.unblessedMerkleRoots", unblessedCount);
    SimTypes.TokenPriceUpdate[] memory tokenPrices = new SimTypes.TokenPriceUpdate[](tokenPriceCount);
    for (uint256 i; i < tokenPriceCount; ++i) {
      string memory base = string.concat(".decoded.priceUpdates.tokenPriceUpdates[", _digit(i), "]");
      tokenPrices[i] = SimTypes.TokenPriceUpdate({
        sourceToken: _address(json, string.concat(base, ".sourceToken")),
        usdPerToken: uint224(_uint(json, string.concat(base, ".usdPerToken")))
      });
    }
    SimTypes.GasPriceUpdate[] memory gasPrices = new SimTypes.GasPriceUpdate[](gasPriceCount);
    for (uint256 i; i < gasPriceCount; ++i) {
      string memory base = string.concat(".decoded.priceUpdates.gasPriceUpdates[", _digit(i), "]");
      gasPrices[i] = SimTypes.GasPriceUpdate({
        destChainSelector: uint64(_uint(json, string.concat(base, ".destChainSelector"))),
        usdPerUnitGas: uint224(_uint(json, string.concat(base, ".usdPerUnitGas")))
      });
    }
    SimTypes.PriceUpdates memory prices =
      SimTypes.PriceUpdates({ tokenPriceUpdates: tokenPrices, gasPriceUpdates: gasPrices });
    assertEq(abi.encode(blessed, unblessed, prices), _bytes(json, ".log.data"), "1.6 commit data differs");
  }

  function _roots(string memory json, string memory path, uint256 count)
    private
    pure
    returns (SimTypes.MerkleRoot[] memory roots)
  {
    roots = new SimTypes.MerkleRoot[](count);
    for (uint256 i; i < count; ++i) {
      string memory base = string.concat(path, "[", _digit(i), "]");
      roots[i] = SimTypes.MerkleRoot({
        sourceChainSelector: uint64(_uint(json, string.concat(base, ".sourceChainSelector"))),
        onRampAddress: _bytes(json, string.concat(base, ".onRampAddress")),
        minSeqNr: uint64(_uint(json, string.concat(base, ".minSeqNr"))),
        maxSeqNr: uint64(_uint(json, string.concat(base, ".maxSeqNr"))),
        merkleRoot: _bytes32(json, string.concat(base, ".merkleRoot"))
      });
    }
  }

  function _checkV16Execution(string memory path) private view {
    string memory json = vm.readFile(path);
    bytes memory encoded = abi.encode(
      _bytes32(json, ".decoded.messageHash"),
      uint8(_uint(json, ".decoded.state")),
      _bytes(json, ".decoded.returnData"),
      _uint(json, ".decoded.gasUsed")
    );
    assertEq(encoded, _bytes(json, ".log.data"), "1.6 execution data differs");
  }

  function _checkV20Execution(string memory path) private view {
    string memory json = vm.readFile(path);
    bytes memory encoded = abi.encode(uint8(_uint(json, ".decoded.state")), _bytes(json, ".decoded.returnData"));
    assertEq(encoded, _bytes(json, ".log.data"), "2.0 execution data differs");
  }

  function _digit(uint256 value) private pure returns (string memory) {
    if (value > 9) revert AssertionFailed("fixture index too large");
    bytes memory result = new bytes(1);
    result[0] = bytes("0123456789")[value];
    return string(result);
  }
}
