// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { TestBase, Vm } from "./TestBase.sol";
import { SimFeeQuoter } from "../src/SimFeeQuoter.sol";
import { SimMessage16 } from "../src/SimMessage16.sol";
import { SimMessageV1 } from "../src/SimMessageV1.sol";
import { SimOffRamp16 } from "../src/SimOffRamp16.sol";
import { SimOffRamp20 } from "../src/SimOffRamp20.sol";
import { SimOnRamp16 } from "../src/SimOnRamp16.sol";
import { SimOnRamp20 } from "../src/SimOnRamp20.sol";
import { SimReceiver } from "../src/SimReceiver.sol";
import { SimRMN } from "../src/SimRMN.sol";
import { SimRouter } from "../src/SimRouter.sol";
import { SimTypes } from "../src/SimTypes.sol";

// Test stand-in emitted-log checks covering every field consumed by the decoders.
contract EmittedEventsTest is TestBase {
  uint64 private constant SOURCE = 100;
  uint64 private constant DESTINATION = 200;
  address private constant WRAPPED_NATIVE = address(0xBEEF);

  SimRMN private s_rmn;
  SimFeeQuoter private s_feeQuoter;
  SimRouter private s_router;
  SimOnRamp20 private s_onRamp20;
  SimOffRamp20 private s_offRamp20;
  SimOnRamp16 private s_onRamp16;
  SimOffRamp16 private s_offRamp16;
  SimReceiver private s_receiver;

  function setUp() external {
    s_rmn = new SimRMN();
    s_feeQuoter = new SimFeeQuoter("FeeQuoter 2.0.0");
    s_router = new SimRouter(address(new SimRMN()), WRAPPED_NATIVE);
    s_receiver = new SimReceiver();
    s_onRamp20 = new SimOnRamp20(SOURCE, address(s_rmn), address(s_feeQuoter));
    s_offRamp20 = new SimOffRamp20(DESTINATION, address(s_rmn));
    s_onRamp16 = new SimOnRamp16(SOURCE, address(s_rmn), address(s_feeQuoter));
    s_offRamp16 = new SimOffRamp16(DESTINATION, address(s_rmn), address(s_feeQuoter), 100);
    s_feeQuoter.setDestinationEnabled(DESTINATION, true);
    s_onRamp20.setDestChainConfig(DESTINATION, address(s_router), abi.encodePacked(address(s_offRamp20)));
    s_onRamp16.setDestChainConfig(DESTINATION, address(s_router), false);
    bytes[] memory onRamps = new bytes[](1);
    onRamps[0] = abi.encode(address(s_onRamp20));
    s_offRamp20.setSourceChainConfig(SOURCE, address(s_router), true, onRamps);
    s_offRamp16.setSourceChainConfig(SOURCE, address(s_router), true, true, abi.encode(address(s_onRamp16)));
  }

  function testEmittedV20CCIPMessageSentMatchesDecoderChecks() external {
    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    vm.recordLogs();
    bytes32 returnedId = s_router.ccipSend(DESTINATION, _outbound());
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    assertEq(log.topics[0], _goldenTopic(0), "2.0 send signature");
    assertEq(log.topics[1], bytes32(uint256(DESTINATION)), "2.0 destination topic");
    assertEq(log.topics[2], bytes32(uint256(uint160(address(this)))), "2.0 sender topic");
    assertEq(log.topics[3], returnedId, "2.0 message id topic");
    (address feeToken,, bytes memory encoded, SimTypes.Receipt[] memory receipts, bytes[] memory verifierBlobs) =
      abi.decode(log.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    SimMessageV1.Message memory message = SimMessageV1.decode(encoded);
    assertEq(keccak256(encoded), returnedId, "2.0 packed id");
    assertEq(message.sourceChainSelector, SOURCE, "2.0 packed source");
    assertEq(message.destChainSelector, DESTINATION, "2.0 packed destination");
    assertEq(message.messageNumber, 1, "2.0 packed number");
    assertEq(message.onRampAddress, abi.encode(log.emitter), "2.0 packed onramp");
    assertEq(message.sender, abi.encode(address(this)), "2.0 packed sender");
    assertEq(message.offRampAddress, abi.encodePacked(address(s_offRamp20)), "2.0 packed offramp");
    assertEq(message.receiver, abi.encodePacked(address(s_receiver)), "2.0 shortened receiver");
    assertEq(feeToken, WRAPPED_NATIVE, "2.0 wrapped fee token");
    assertEq(receipts.length, 1, "2.0 receipt count");
    assertTrue(receipts[0].feeTokenAmount > 0, "2.0 nonzero receipt fee");
    assertEq(verifierBlobs.length, 1, "2.0 verifier blob count");
  }

  function testEmittedV20ExecutionStateChangedMatchesDecoderChecks() external {
    bytes memory encoded = _send20();
    SimMessageV1.Message memory message = SimMessageV1.decode(encoded);
    vm.recordLogs();
    s_offRamp20.execute(encoded, new address[](0), new bytes[](0), 0);
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_offRamp20));
    assertEq(log.topics[0], _goldenTopic(1), "2.0 execution signature");
    assertEq(log.topics[1], bytes32(uint256(SOURCE)), "2.0 execution source topic");
    assertEq(log.topics[2], bytes32(uint256(message.messageNumber)), "2.0 execution number topic");
    assertEq(log.topics[3], keccak256(encoded), "2.0 execution id topic");
    (uint8 state, bytes memory returnData) = abi.decode(log.data, (uint8, bytes));
    assertEq(state, 2, "2.0 execution state");
    assertEq(returnData, bytes(""), "2.0 execution return data");
  }

  function testEmittedV16CCIPMessageSentMatchesDecoderChecks() external {
    s_router.setOnRamp(DESTINATION, address(s_onRamp16));
    vm.recordLogs();
    bytes32 returnedId = s_router.ccipSend(DESTINATION, _outbound());
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_onRamp16));
    assertEq(log.topics[0], _goldenTopic(3), "1.6 send signature");
    assertEq(log.topics[1], bytes32(uint256(DESTINATION)), "1.6 destination topic");
    assertEq(log.topics[2], bytes32(uint256(1)), "1.6 sequence topic");
    SimTypes.EVM2AnyRampMessage memory message = abi.decode(log.data, (SimTypes.EVM2AnyRampMessage));
    assertEq(message.header.destChainSelector, DESTINATION, "1.6 data destination");
    assertEq(message.header.sequenceNumber, 1, "1.6 data sequence");
    assertEq(message.header.messageId, returnedId, "1.6 data message id");
    assertEq(SimMessage16.messageId(message, log.emitter), returnedId, "1.6 emitter-derived id");
    assertEq(message.receiver, abi.encode(address(s_receiver)), "1.6 padded receiver");
  }

  function testEmittedV16CommitReportAcceptedPreservesRootLists() external {
    s_offRamp16.setCommitValidationEnabled(false);
    SimTypes.MerkleRoot[] memory blessed = new SimTypes.MerkleRoot[](1);
    SimTypes.MerkleRoot[] memory unblessed = new SimTypes.MerkleRoot[](1);
    blessed[0] = _root(1, 1, keccak256("blessed"));
    unblessed[0] = _root(2, 2, keccak256("unblessed"));
    SimTypes.PriceUpdates memory prices = _emptyPrices();
    vm.recordLogs();
    s_offRamp16.commitReport(blessed, unblessed, prices);
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_offRamp16));
    assertEq(log.topics[0], _goldenTopic(4), "1.6 commit signature");
    (SimTypes.MerkleRoot[] memory actualBlessed, SimTypes.MerkleRoot[] memory actualUnblessed,) =
      abi.decode(log.data, (SimTypes.MerkleRoot[], SimTypes.MerkleRoot[], SimTypes.PriceUpdates));
    assertEq(actualBlessed.length, 1, "blessed root count");
    assertEq(actualUnblessed.length, 1, "unblessed root count");
    assertEq(actualBlessed[0].merkleRoot, keccak256("blessed"), "blessed root position");
    assertEq(actualUnblessed[0].merkleRoot, keccak256("unblessed"), "unblessed root position");

    _assertCommitRootList(true, 3, keccak256("commitRoot blessed"));
    _assertCommitRootList(false, 4, keccak256("commitRoot unblessed"));
  }

  function testEmittedV16ExecutionStateChangedMatchesDecoderChecks() external {
    SimTypes.Any2EVMRampMessage memory message = _inbound(1, keccak256("message"));
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, keccak256("root"), false);
    vm.recordLogs();
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(_reports(message)));
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_offRamp16));
    assertEq(log.topics[0], _goldenTopic(5), "1.6 execution signature");
    assertEq(log.topics[1], bytes32(uint256(SOURCE)), "1.6 execution source topic");
    assertEq(log.topics[2], bytes32(uint256(1)), "1.6 execution sequence topic");
    assertEq(log.topics[3], message.header.messageId, "1.6 execution id topic");
    (bytes32 messageHash, uint8 state, bytes memory returnData, uint256 gasUsed) =
      abi.decode(log.data, (bytes32, uint8, bytes, uint256));
    assertEq(messageHash, SimMessage16.messageHash(message, abi.encode(address(s_onRamp16))), "1.6 message leaf");
    assertTrue(messageHash != keccak256("root"), "1.6 leaf differs from committed root");
    assertEq(state, 2, "1.6 execution state");
    assertEq(returnData, bytes(""), "1.6 execution return data");
    assertTrue(gasUsed > 0, "1.6 gas used");
  }

  function _outbound() private view returns (SimTypes.EVM2AnyMessage memory) {
    return SimTypes.EVM2AnyMessage({
      receiver: abi.encode(address(s_receiver)),
      data: hex"010203",
      tokenAmounts: new SimTypes.EVMTokenAmount[](0),
      feeToken: address(0),
      extraArgs: bytes("")
    });
  }

  function _send20() private returns (bytes memory encoded) {
    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, _outbound());
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, encoded,,) = abi.decode(log.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
  }

  function _root(uint64 minSeqNr, uint64 maxSeqNr, bytes32 root) private view returns (SimTypes.MerkleRoot memory) {
    return SimTypes.MerkleRoot({
      sourceChainSelector: SOURCE,
      onRampAddress: abi.encode(address(s_onRamp16)),
      minSeqNr: minSeqNr,
      maxSeqNr: maxSeqNr,
      merkleRoot: root
    });
  }

  function _assertCommitRootList(bool blessed, uint64 sequenceNumber, bytes32 root) private {
    vm.recordLogs();
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), sequenceNumber, sequenceNumber, root, blessed);
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_offRamp16));
    (SimTypes.MerkleRoot[] memory actualBlessed, SimTypes.MerkleRoot[] memory actualUnblessed,) =
      abi.decode(log.data, (SimTypes.MerkleRoot[], SimTypes.MerkleRoot[], SimTypes.PriceUpdates));
    if (blessed) {
      assertEq(actualBlessed.length, 1, "commitRoot blessed count");
      assertEq(actualUnblessed.length, 0, "commitRoot unblessed empty");
      assertEq(actualBlessed[0].merkleRoot, root, "commitRoot blessed position");
    } else {
      assertEq(actualBlessed.length, 0, "commitRoot blessed empty");
      assertEq(actualUnblessed.length, 1, "commitRoot unblessed count");
      assertEq(actualUnblessed[0].merkleRoot, root, "commitRoot unblessed position");
    }
  }

  function _inbound(uint64 sequenceNumber, bytes32 messageId)
    private
    view
    returns (SimTypes.Any2EVMRampMessage memory)
  {
    return SimTypes.Any2EVMRampMessage({
      header: SimTypes.RampMessageHeader({
        messageId: messageId,
        sourceChainSelector: SOURCE,
        destChainSelector: DESTINATION,
        sequenceNumber: sequenceNumber,
        nonce: 0
      }),
      sender: abi.encode(address(0x1234)),
      data: hex"010203",
      receiver: address(s_receiver),
      gasLimit: 0,
      tokenAmounts: new SimTypes.Any2EVMTokenTransfer[](0)
    });
  }

  function _reports(SimTypes.Any2EVMRampMessage memory message)
    private
    pure
    returns (SimTypes.ExecutionReport[] memory reports)
  {
    reports = new SimTypes.ExecutionReport[](1);
    SimTypes.Any2EVMRampMessage[] memory messages = new SimTypes.Any2EVMRampMessage[](1);
    messages[0] = message;
    bytes[][] memory tokenData = new bytes[][](1);
    tokenData[0] = new bytes[](0);
    reports[0] = SimTypes.ExecutionReport({
      sourceChainSelector: SOURCE,
      messages: messages,
      offchainTokenData: tokenData,
      proofs: new bytes32[](0),
      proofFlagBits: 0
    });
  }

  function _emptyPrices() private pure returns (SimTypes.PriceUpdates memory) {
    return SimTypes.PriceUpdates({
      tokenPriceUpdates: new SimTypes.TokenPriceUpdate[](0), gasPriceUpdates: new SimTypes.GasPriceUpdate[](0)
    });
  }

  function _goldenTopic(uint256 index) private view returns (bytes32) {
    string memory json = vm.readFile("../fixtures/golden/abi.json");
    string memory path = string.concat(".events[", _digit(index), "].signature");
    return keccak256(bytes(vm.parseJsonString(json, path)));
  }

  function _logFrom(Vm.Log[] memory logs, address emitter) private pure returns (Vm.Log memory) {
    for (uint256 i; i < logs.length; ++i) {
      if (logs[i].emitter == emitter) return logs[i];
    }
    revert AssertionFailed("emitter log not found");
  }

  function _digit(uint256 value) private pure returns (string memory) {
    bytes memory result = new bytes(1);
    result[0] = bytes("0123456789")[value];
    return string(result);
  }
}
