// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { TestBase, Vm } from "./TestBase.sol";
import { SimFeeQuoter } from "../src/SimFeeQuoter.sol";
import { SimExecuteForwarder, ISimOffRamp20Execute } from "../src/SimExecuteForwarder.sol";
import { SimMessageV1 } from "../src/SimMessageV1.sol";
import { SimOffRamp16 } from "../src/SimOffRamp16.sol";
import { SimOffRamp20 } from "../src/SimOffRamp20.sol";
import { SimOnRamp16 } from "../src/SimOnRamp16.sol";
import { SimOnRamp20 } from "../src/SimOnRamp20.sol";
import { SimReceiver } from "../src/SimReceiver.sol";
import { SimRMN } from "../src/SimRMN.sol";
import { SimRouter } from "../src/SimRouter.sol";
import { SimTypes } from "../src/SimTypes.sol";

// Test stand-in receiver that attempts to re-enter a 2.0 execution.
contract SimReentrantReceiver {
  address private s_offRamp;
  bytes private s_encodedMessage;
  bool public reentrySucceeded;

  function configure(address offRamp, bytes calldata encodedMessage) external {
    s_offRamp = offRamp;
    s_encodedMessage = encodedMessage;
  }

  function receiveMessage(bytes32, bytes calldata) external {
    address[] memory addresses = new address[](0);
    bytes[] memory tokenData = new bytes[](0);
    (reentrySucceeded,) = s_offRamp.call(
      abi.encodeWithSelector(SimOffRamp20.execute.selector, s_encodedMessage, addresses, tokenData, uint32(0))
    );
  }
}

// Test stand-in behavioral checks for local discovery, status, and execution scenarios.
contract HarnessBehaviorTest is TestBase {
  uint64 private constant SOURCE = 100;
  uint64 private constant DESTINATION = 200;

  SimRMN private s_rampRmn;
  SimRMN private s_routerRmn;
  SimFeeQuoter private s_feeQuoter;
  SimRouter private s_router;
  SimOnRamp20 private s_onRamp20;
  SimOffRamp20 private s_offRamp20;
  SimOnRamp16 private s_onRamp16;
  SimOffRamp16 private s_offRamp16;
  SimReceiver private s_receiver;

  function setUp() external {
    s_rampRmn = new SimRMN();
    s_routerRmn = new SimRMN();
    s_feeQuoter = new SimFeeQuoter("FeeQuoter 2.0.0");
    s_router = new SimRouter(address(s_routerRmn), address(0xBEEF));
    s_receiver = new SimReceiver();
    s_onRamp20 = new SimOnRamp20(SOURCE, address(s_rampRmn), address(s_feeQuoter));
    s_offRamp20 = new SimOffRamp20(DESTINATION, address(s_rampRmn));
    s_onRamp16 = new SimOnRamp16(SOURCE, address(s_rampRmn), address(s_feeQuoter));
    s_offRamp16 = new SimOffRamp16(DESTINATION, address(s_rampRmn), address(s_feeQuoter), 100);

    s_feeQuoter.setDestinationEnabled(DESTINATION, true);
    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    s_router.addOffRamp(SOURCE, address(s_offRamp20));
    s_onRamp20.setDestChainConfig(DESTINATION, address(s_router), abi.encodePacked(address(s_offRamp20)));
    bytes[] memory onRamps = new bytes[](1);
    onRamps[0] = abi.encode(address(s_onRamp20));
    s_offRamp20.setSourceChainConfig(SOURCE, address(s_router), true, onRamps);
    s_onRamp16.setDestChainConfig(DESTINATION, address(s_router), false);
    s_offRamp16.setSourceChainConfig(SOURCE, address(s_router), true, true, abi.encode(address(s_onRamp16)));
  }

  function testFiveEventTopicsMatchGoldenAbi() external {
    string memory abiJson = vm.readFile("../fixtures/golden/abi.json");

    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    vm.recordLogs();
    bytes32 messageId20 = s_router.ccipSend(DESTINATION, _routerMessage());
    Vm.Log memory sent20 = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    assertEq(sent20.topics[0], _eventTopic(abiJson, 0), "2.0 send topic");

    (,, bytes memory encodedMessage,,) = abi.decode(sent20.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    vm.recordLogs();
    s_offRamp20.execute(encodedMessage, new address[](0), new bytes[](0), 0);
    Vm.Log memory executed20 = _logFrom(vm.getRecordedLogs(), address(s_offRamp20));
    assertEq(executed20.topics[0], _eventTopic(abiJson, 1), "2.0 execution topic");
    assertEq(executed20.topics[3], messageId20, "2.0 execution id topic");

    s_router.setOnRamp(DESTINATION, address(s_onRamp16));
    vm.recordLogs();
    bytes32 messageId16 = s_router.ccipSend(DESTINATION, _routerMessage());
    Vm.Log memory sent16 = _logFrom(vm.getRecordedLogs(), address(s_onRamp16));
    assertEq(sent16.topics[0], _eventTopic(abiJson, 3), "1.6 send topic");
    SimTypes.EVM2AnyRampMessage memory outbound = abi.decode(sent16.data, (SimTypes.EVM2AnyRampMessage));

    bytes32 root = keccak256("root");
    vm.recordLogs();
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, root, false);
    Vm.Log memory committed = _logFrom(vm.getRecordedLogs(), address(s_offRamp16));
    assertEq(committed.topics[0], _eventTopic(abiJson, 4), "1.6 commit topic");

    SimTypes.Any2EVMRampMessage memory inbound = _inbound(outbound);
    SimTypes.ExecutionReport[] memory reports = _reports(inbound);
    vm.recordLogs();
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(reports));
    Vm.Log[] memory executionLogs = vm.getRecordedLogs();
    Vm.Log memory executed16 = _logFrom(executionLogs, address(s_offRamp16));
    assertEq(executed16.topics[0], _eventTopic(abiJson, 5), "1.6 execution topic");
    assertEq(executed16.topics[3], messageId16, "1.6 execution id topic");
  }

  function testV20SendRoundTripAndSequenceNumbers() external {
    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, _routerMessage());
    Vm.Log memory firstLog = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, bytes memory firstEncoded,,) = abi.decode(firstLog.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    SimMessageV1.Message memory first = SimMessageV1.decode(firstEncoded);
    assertEq(first.messageNumber, 1, "first message number");
    assertEq(first.receiver, abi.encodePacked(address(s_receiver)), "sent receiver round trip");

    vm.recordLogs();
    s_router.ccipSend(DESTINATION, _routerMessage());
    Vm.Log memory secondLog = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, bytes memory secondEncoded,,) =
      abi.decode(secondLog.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    assertEq(SimMessageV1.decode(secondEncoded).messageNumber, 2, "second message number");
  }

  function testV20ExecutionStateRules() external {
    s_router.setOnRamp(DESTINATION, address(s_onRamp20));
    bytes memory successMessage = _send20AndGetEncoded();
    bytes32 successId = keccak256(successMessage);
    s_offRamp20.execute(successMessage, new address[](0), new bytes[](0), 0);
    assertEq(s_offRamp20.getExecutionState(successId), 2, "success state");
    vm.expectRevert();
    s_offRamp20.execute(successMessage, new address[](0), new bytes[](0), 0);

    bytes memory failedMessage = _send20AndGetEncoded();
    bytes32 failedId = keccak256(failedMessage);
    s_receiver.setShouldRevert(true);
    s_offRamp20.execute(failedMessage, new address[](0), new bytes[](0), 0);
    assertEq(s_offRamp20.getExecutionState(failedId), 3, "failure state");
    vm.expectRevert();
    s_offRamp20.execute(failedMessage, new address[](0), new bytes[](0), 0);
    assertEq(s_offRamp20.getExecutionState(failedId), 3, "failed retry leaves state");
    s_receiver.setShouldRevert(false);
    s_offRamp20.execute(failedMessage, new address[](0), new bytes[](0), 0);
    assertEq(s_offRamp20.getExecutionState(failedId), 2, "successful retry state");
  }

  function testV16CommitAndManualExecutionRules() external {
    SimTypes.Any2EVMRampMessage memory message = _inboundMessage(1, keccak256("one"));
    SimTypes.ExecutionReport[] memory reports = _reports(message);
    vm.expectRevert();
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(reports));

    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 2, keccak256("range"), false);
    SimTypes.GasLimitOverride[][] memory overrides = _overrides();
    vm.expectRevert();
    s_offRamp16.manuallyExecute(reports, overrides);
    vm.warp(block.timestamp + 101);
    s_offRamp16.manuallyExecute(reports, overrides);
    assertEq(s_offRamp16.getExecutionState(SOURCE, 1), 2, "manual execution after threshold");

    SimTypes.Any2EVMRampMessage memory failed = _inboundMessage(2, keccak256("two"));
    SimTypes.ExecutionReport[] memory failedReports = _reports(failed);
    s_receiver.setShouldRevert(true);
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(failedReports));
    assertEq(s_offRamp16.getExecutionState(SOURCE, 2), 3, "1.6 failure state");
    vm.expectRevert();
    s_offRamp16.manuallyExecute(failedReports, overrides);
    s_receiver.setShouldRevert(false);
    s_offRamp16.manuallyExecute(failedReports, overrides);
    assertEq(s_offRamp16.getExecutionState(SOURCE, 2), 2, "1.6 successful retry");
  }

  function testViewSelectorsAndRawWordOffsets() external view {
    assertEq(uint32(SimRouter.getOnRamp.selector), uint32(0xa8d87a3b), "getOnRamp selector");
    assertEq(uint32(SimRouter.getOffRamps.selector), uint32(0xa40e69c7), "getOffRamps selector");
    assertEq(uint32(SimRouter.getArmProxy.selector), uint32(0x5246492f), "getArmProxy selector");
    assertEq(uint32(bytes4(keccak256("typeAndVersion()"))), uint32(0x181f5a77), "version selector");
    assertEq(uint32(SimOnRamp20.getStaticConfig.selector), uint32(0x06285c69), "static selector");
    assertEq(uint32(SimOnRamp20.getDynamicConfig.selector), uint32(0x7437ff9f), "dynamic selector");
    assertEq(uint32(SimOnRamp20.getDestChainConfig.selector), uint32(0x6def4ce7), "destination selector");
    assertEq(uint32(SimOffRamp20.getSourceChainConfig.selector), uint32(0xe9d68a8e), "source selector");
    assertEq(uint32(SimOffRamp20.execute.selector), uint32(0x3b81ab9b), "2.0 execute selector");
    assertEq(uint32(SimOffRamp16.execute.selector), uint32(0xf58e03fc), "1.6 execute selector");
    assertEq(uint32(SimOffRamp16.manuallyExecute.selector), uint32(0x5e7bb008), "manual selector");

    bytes memory raw = _static(address(s_router), abi.encodeWithSelector(SimRouter.getOnRamp.selector, DESTINATION));
    assertEq(address(uint160(_word(raw, 0))), address(s_onRamp20), "router onramp word");
    raw = _static(address(s_router), abi.encodeWithSelector(SimRouter.getOffRamps.selector));
    assertEq(_word(raw, 0), 32, "offramp list offset");
    assertEq(_word(raw, 1), 1, "offramp list length");
    assertEq(_word(raw, 2), SOURCE, "offramp source word");
    assertEq(address(uint160(_word(raw, 3))), address(s_offRamp20), "offramp address word");
    raw = _static(address(s_router), abi.encodeWithSelector(SimRouter.getArmProxy.selector));
    assertEq(address(uint160(_word(raw, 0))), address(s_routerRmn), "router ARM word");

    raw = _static(address(s_onRamp20), abi.encodeWithSelector(SimOnRamp20.getStaticConfig.selector));
    assertEq(_word(raw, 0), SOURCE, "2.0 onramp local selector word");
    assertEq(address(uint160(_word(raw, 1))), address(s_rampRmn), "2.0 onramp RMN word");
    raw = _static(address(s_onRamp20), abi.encodeWithSelector(SimOnRamp20.getDynamicConfig.selector));
    assertEq(address(uint160(_word(raw, 0))), address(s_feeQuoter), "2.0 fee quoter word");
    raw = _static(address(s_onRamp20), abi.encodeWithSelector(SimOnRamp20.getDestChainConfig.selector, DESTINATION));
    assertEq(_word(raw, 0), 32, "2.0 destination struct offset");
    assertEq(address(uint160(_word(raw, 1))), address(s_router), "2.0 router word");

    raw = _static(address(s_onRamp16), abi.encodeWithSelector(SimOnRamp16.getDestChainConfig.selector, DESTINATION));
    assertEq(address(uint160(_word(raw, 2))), address(s_router), "1.6 router third word");
    raw = _static(address(s_onRamp16), abi.encodeWithSelector(SimOnRamp16.getStaticConfig.selector));
    assertEq(_word(raw, 0), SOURCE, "1.6 onramp local selector word");
    assertEq(address(uint160(_word(raw, 1))), address(s_rampRmn), "1.6 onramp RMN word");
    raw = _static(address(s_onRamp16), abi.encodeWithSelector(SimOnRamp16.getDynamicConfig.selector));
    assertEq(address(uint160(_word(raw, 0))), address(s_feeQuoter), "1.6 fee quoter word");
    raw = _static(address(s_offRamp20), abi.encodeWithSelector(SimOffRamp20.getStaticConfig.selector));
    assertEq(_word(raw, 0), DESTINATION, "2.0 offramp local selector word");
    assertEq(address(uint160(_word(raw, 2))), address(s_rampRmn), "2.0 offramp RMN word");
    raw = _static(address(s_offRamp20), abi.encodeWithSelector(SimOffRamp20.getSourceChainConfig.selector, SOURCE));
    assertEq(_word(raw, 0), 32, "2.0 source struct offset");
    assertEq(address(uint160(_word(raw, 1))), address(s_router), "2.0 source router word");
    assertEq(_word(raw, 2), 1, "2.0 source enabled word");
    assertTrue(_word(raw, 3) >= 32 * 5, "2.0 onramps dynamic offset");
    assertEq(_word(raw, 6), 1, "2.0 onramps list length");

    raw = _static(address(s_offRamp16), abi.encodeWithSelector(SimOffRamp16.getStaticConfig.selector));
    assertEq(_word(raw, 0), DESTINATION, "1.6 offramp local selector word");
    assertEq(address(uint160(_word(raw, 2))), address(s_rampRmn), "1.6 offramp RMN word");
    raw = _static(address(s_offRamp16), abi.encodeWithSelector(SimOffRamp16.getSourceChainConfig.selector, SOURCE));
    assertEq(_word(raw, 0), 32, "1.6 source struct offset");
    assertEq(_word(raw, 2), 1, "1.6 source enabled word");
    assertEq(_word(raw, 3), 1, "1.6 source minimum sequence word");
    raw = _static(address(s_offRamp16), abi.encodeWithSelector(SimOffRamp16.getDynamicConfig.selector));
    assertEq(_word(raw, 1), 100, "manual threshold second word");

    raw = _static(address(s_feeQuoter), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, DESTINATION));
    assertEq(_word(raw, 0), 1, "fee destination first word");

    assertEq(keccak256(bytes(s_router.typeAndVersion())), keccak256(bytes("Router 1.2.0")), "router version");
    assertEq(keccak256(bytes(s_onRamp20.typeAndVersion())), keccak256(bytes("OnRamp 2.0.0")), "2.0 onramp version");
    assertEq(keccak256(bytes(s_offRamp20.typeAndVersion())), keccak256(bytes("OffRamp 2.0.0")), "2.0 offramp version");
    assertEq(keccak256(bytes(s_onRamp16.typeAndVersion())), keccak256(bytes("OnRamp 1.6.0")), "1.6 onramp version");
    assertEq(keccak256(bytes(s_offRamp16.typeAndVersion())), keccak256(bytes("OffRamp 1.6.0")), "1.6 offramp version");
    assertEq(keccak256(bytes(s_feeQuoter.typeAndVersion())), keccak256(bytes("FeeQuoter 2.0.0")), "fee quoter version");
  }

  function testCursesAndSeparateRouterInstance() external {
    bytes16 subject = bytes16(uint128(DESTINATION));
    assertTrue(!s_rampRmn.isCursed(subject), "subject initially clear");
    s_rampRmn.curse(subject);
    assertTrue(s_rampRmn.isCursed(subject), "subject curse");
    assertTrue(!s_rampRmn.isCursed(), "subject curse is not global");
    assertTrue(!s_routerRmn.isCursed(subject), "router RMN differs");
    s_rampRmn.liftCurse(subject);
    s_rampRmn.curseGlobally();
    assertTrue(s_rampRmn.isCursed(subject), "global applies to subject");
    assertTrue(s_rampRmn.isCursed(), "global no-argument view");
    assertEq(s_router.getArmProxy(), address(s_routerRmn), "router ARM instance");
    (, address onRampRmn,,) = s_onRamp20.getStaticConfig();
    assertEq(onRampRmn, address(s_rampRmn), "ramp RMN instance");
  }

  function testOwnerCanDisableAndRestoreLaneAndFeeDestination() external {
    s_onRamp20.setDestinationEnabled(DESTINATION, false);
    SimOnRamp20.DestChainConfig memory config = s_onRamp20.getDestChainConfig(DESTINATION);
    assertEq(config.router, address(0), "disabled lane router");
    s_onRamp20.setDestinationEnabled(DESTINATION, true);
    config = s_onRamp20.getDestChainConfig(DESTINATION);
    assertEq(config.router, address(s_router), "restored lane router");
    s_feeQuoter.setDestinationEnabled(DESTINATION, false);
    bytes memory raw =
      _static(address(s_feeQuoter), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, DESTINATION));
    assertEq(_word(raw, 0), 0, "fee destination disabled");
    s_onRamp20.setTypeAndVersion("OnRamp 9.9.9-test");
    assertEq(
      keccak256(bytes(s_onRamp20.typeAndVersion())), keccak256(bytes("OnRamp 9.9.9-test")), "mutable type and version"
    );
  }

  function testV20ReceiverAndTokenReceiverAreShortenedAndInvalidEncodingReverts() external {
    SimTypes.EVM2AnyMessage memory message = _routerMessage();
    SimTypes.EVMTokenAmount[] memory tokens = new SimTypes.EVMTokenAmount[](1);
    tokens[0] = SimTypes.EVMTokenAmount({ token: address(0xCAFE), amount: 7 });
    message.tokenAmounts = tokens;
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, message);
    Vm.Log memory log = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, bytes memory encoded,,) = abi.decode(log.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    SimMessageV1.Message memory packed = SimMessageV1.decode(encoded);
    assertEq(packed.receiver, abi.encodePacked(address(s_receiver)), "2.0 receiver shortened");
    bytes memory expectedTransfer = SimMessageV1.encodeTokenTransfer(
      SimMessageV1.TokenTransfer({
        amount: 7,
        sourcePoolAddress: abi.encode(address(0xCAFE)),
        sourceTokenAddress: abi.encode(address(0xCAFE)),
        destTokenAddress: abi.encodePacked(address(0xCAFE)),
        tokenReceiver: abi.encodePacked(address(s_receiver)),
        extraData: bytes("")
      })
    );
    assertEq(packed.tokenTransfer, expectedTransfer, "2.0 token receiver shortened");
    message.receiver = new bytes(31);
    vm.expectRevert(SimOnRamp20.InvalidReceiver.selector);
    s_router.ccipSend(DESTINATION, message);
  }

  function testV16ReceiverRequiresZeroPaddedEVMAddress() external {
    s_router.setOnRamp(DESTINATION, address(s_onRamp16));
    s_router.ccipSend(DESTINATION, _routerMessage());
    SimTypes.EVM2AnyMessage memory invalid = _routerMessage();
    invalid.receiver = abi.encodePacked(address(s_receiver));
    vm.expectRevert(SimOnRamp16.InvalidReceiver.selector);
    s_router.ccipSend(DESTINATION, invalid);
    invalid.receiver = bytes.concat(bytes12(uint96(1)), abi.encodePacked(address(s_receiver)));
    vm.expectRevert(SimOnRamp16.InvalidReceiver.selector);
    s_router.ccipSend(DESTINATION, invalid);
  }

  function testV20OffRampRequiresTwentyByteReceiverAndItsOwnAddress() external {
    bytes memory encoded = _send20AndGetEncoded();
    SimMessageV1.Message memory message = SimMessageV1.decode(encoded);
    message.receiver = abi.encode(address(s_receiver));
    vm.expectRevert(SimOffRamp20.ReceiverAddressInvalid.selector);
    s_offRamp20.execute(SimMessageV1.encode(message), new address[](0), new bytes[](0), 0);
    message.receiver = abi.encodePacked(address(s_receiver));
    message.offRampAddress = abi.encodePacked(address(0x1234));
    vm.expectRevert(SimOffRamp20.InvalidOffRamp.selector);
    s_offRamp20.execute(SimMessageV1.encode(message), new address[](0), new bytes[](0), 0);
  }

  function testV20ReentrantReceiverCannotProduceSecondSuccess() external {
    SimReentrantReceiver receiver = new SimReentrantReceiver();
    bytes memory encoded = _send20AndGetEncodedFor(address(receiver), bytes(""));
    receiver.configure(address(s_offRamp20), encoded);
    vm.recordLogs();
    s_offRamp20.execute(encoded, new address[](0), new bytes[](0), 0);
    Vm.Log[] memory logs = vm.getRecordedLogs();
    uint256 executionLogs;
    for (uint256 i; i < logs.length; ++i) {
      if (logs[i].emitter == address(s_offRamp20)) ++executionLogs;
    }
    assertEq(executionLogs, 1, "only one execution log");
    assertTrue(!receiver.reentrySucceeded(), "reentry rejected");
    assertEq(s_offRamp20.getExecutionState(keccak256(encoded)), 2, "outer execution succeeded");
  }

  function testV20OnRampFeeGateRejectsDisabledDestination() external {
    s_feeQuoter.setDestinationEnabled(DESTINATION, false);
    vm.expectRevert(SimOnRamp20.DestinationFeeDisabled.selector);
    s_router.ccipSend(DESTINATION, _routerMessage());
  }

  function testV20OnRampCurseGateRejectsDestination() external {
    s_rampRmn.curse(bytes16(uint128(DESTINATION)));
    vm.expectRevert(SimOnRamp20.DestinationCursed.selector);
    s_router.ccipSend(DESTINATION, _routerMessage());
  }

  function testRouterGlobalCurseGateRejectsSend() external {
    s_routerRmn.curseGlobally();
    vm.expectRevert(SimRouter.RouterCursed.selector);
    s_router.ccipSend(DESTINATION, _routerMessage());
  }

  function testV20OffRampCurseGateRejectsExecution() external {
    bytes memory encoded = _send20AndGetEncoded();
    s_rampRmn.curse(bytes16(uint128(SOURCE)));
    vm.expectRevert(SimOffRamp20.SourceCursed.selector);
    s_offRamp20.execute(encoded, new address[](0), new bytes[](0), 0);
  }

  function testV20FinalizedSafeAndDepthFinalityWithWrappedFeeReceipt() external {
    _assertV20Finality(bytes4(0), 10);
    _assertV20Finality(bytes4(0x00010000), 20);
    _assertV20Finality(bytes4(0x00020000), 30);
    _assertV20Finality(bytes4(uint32(1)), 40);
    _assertV20Finality(bytes4(uint32(type(uint16).max)), 50);
  }

  function testV20FinalityRejectsMixedModesMultipleFlagsAndReservedBytes() external {
    _expectInvalidExtraArgs(bytes4(0x00010005), bytes7(0));
    _expectInvalidExtraArgs(bytes4(0x00030000), bytes7(0));
    _expectInvalidExtraArgs(bytes4(0x00010000), bytes7(uint56(1)));
  }

  function testV20ExecutionCanBeCalledThroughDifferentContract() external {
    assertEq(uint32(ISimOffRamp20Execute.execute.selector), uint32(0x3b81ab9b), "forwarded execute selector");
    bytes memory encoded = _send20AndGetEncoded();
    SimExecuteForwarder forwarder = new SimExecuteForwarder();
    forwarder.execute(address(s_offRamp20), encoded, new address[](0), new bytes[](0), 0);
    assertEq(s_offRamp20.getExecutionState(keccak256(encoded)), 2, "forwarded execution succeeded");
  }

  function testV16CommitValidationDefaultsOnAndOwnerCanDisableAllFiveChecks() external {
    vm.expectRevert(SimOffRamp16.CommitOnRampMismatch.selector);
    s_offRamp16.commitRoot(SOURCE, hex"1234", 1, 1, keccak256("wrong ramp"), false);
    vm.expectRevert(SimOffRamp16.CommitSequenceMismatch.selector);
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 2, 2, keccak256("gap"), false);
    vm.expectRevert(SimOffRamp16.RootBlessingMismatch.selector);
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, keccak256("blessed"), true);
    vm.expectRevert(SimOffRamp16.RootIsZero.selector);
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, bytes32(0), false);
    bytes32 duplicate = keccak256("duplicate");
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, duplicate, false);
    vm.expectRevert(SimOffRamp16.RootAlreadyCommitted.selector);
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 2, 2, duplicate, false);

    s_offRamp16.setCommitValidationEnabled(false);
    s_offRamp16.commitRoot(SOURCE, hex"1234", 50, 50, bytes32(0), true);
    assertEq(s_offRamp16.getMerkleRoot(SOURCE, bytes32(0)), block.timestamp, "disabled validation committed root");
  }

  function testV16ManualThresholdIsStrictAndFailureBypassesIt() external {
    SimTypes.Any2EVMRampMessage memory first = _inboundMessage(1, keccak256("threshold"));
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 2, keccak256("range"), false);
    SimTypes.GasLimitOverride[][] memory overrides = _overrides();
    SimTypes.Any2EVMRampMessage memory second = _inboundMessage(2, keccak256("failed retry"));
    s_receiver.setShouldRevert(true);
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(_reports(second)));
    s_receiver.setShouldRevert(false);
    s_offRamp16.manuallyExecute(_reports(second), overrides);
    assertEq(s_offRamp16.getExecutionState(SOURCE, 2), 2, "failure bypassed threshold");
    vm.warp(block.timestamp + 100);
    vm.expectRevert(SimOffRamp16.ManualExecutionNotYetEnabled.selector);
    s_offRamp16.manuallyExecute(_reports(first), overrides);
    vm.warp(block.timestamp + 1);
    s_offRamp16.manuallyExecute(_reports(first), overrides);
  }

  function testV16AlreadySucceededSkipsAndBatchContinues() external {
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 2, keccak256("range"), false);
    SimTypes.Any2EVMRampMessage memory first = _inboundMessage(1, keccak256("first"));
    SimTypes.Any2EVMRampMessage memory second = _inboundMessage(2, keccak256("second"));
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(_reports(first)));
    SimTypes.ExecutionReport[] memory batch = _twoMessageReport(first, second);
    vm.recordLogs();
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(batch));
    Vm.Log[] memory logs = vm.getRecordedLogs();
    assertTrue(
      _hasTopic(logs, address(s_offRamp16), keccak256("SkippedAlreadyExecutedMessage(uint64,uint64)")),
      "already executed skip event"
    );
    assertEq(s_offRamp16.getExecutionState(SOURCE, 2), 2, "later batch message executed");
  }

  function testV16CursedDONExecutionEmitsSkippedReportExecution() external {
    s_rampRmn.curse(bytes16(uint128(SOURCE)));
    vm.recordLogs();
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(_reports(_inboundMessage(1, keccak256("skip")))));
    assertTrue(
      _hasTopic(vm.getRecordedLogs(), address(s_offRamp16), keccak256("SkippedReportExecution(uint64)")),
      "cursed report skip event"
    );
  }

  function testV16DestinationMismatchReverts() external {
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 1, keccak256("root"), false);
    SimTypes.Any2EVMRampMessage memory message = _inboundMessage(1, keccak256("wrong destination"));
    message.header.destChainSelector = DESTINATION + 1;
    vm.expectRevert(SimOffRamp16.InvalidDestination.selector);
    s_offRamp16.execute([bytes32(0), bytes32(0)], abi.encode(_reports(message)));
  }

  function testReceiverFailureLogsWrapErrorBytesAndTruncate() external {
    // Receiver revert length, then the expected return data length for 2.0 and for 1.6.
    // 2.0: ReceiverError(revert data cut to 132), then the whole encoding cut to 132.
    // 1.6: ReceiverError(revert data cut to 132), whole: 4 + 32 + 32 + the padded length of the cut data.
    uint256[3][6] memory cases = [
      [uint256(0), 68, 68],
      [uint256(4), 100, 100],
      [uint256(64), 132, 132],
      [uint256(65), 132, 164],
      [uint256(132), 132, 228],
      [uint256(200), 132, 228]
    ];
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 6, keccak256("root"), false);
    uint64 sequenceNumber;
    for (uint256 i; i < cases.length; ++i) {
      ++sequenceNumber;
      bytes memory revertData = _distinctRevertData(cases[i][0]);
      s_receiver.setRevertData(revertData);

      bytes memory encoded = _send20AndGetEncoded();
      vm.recordLogs();
      s_offRamp20.execute(encoded, new address[](0), new bytes[](0), 0);
      Vm.Log memory log20 = _logFrom(vm.getRecordedLogs(), address(s_offRamp20));
      (uint8 state20, bytes memory error20) = abi.decode(log20.data, (uint8, bytes));
      assertEq(state20, 3, "2.0 failure state log");
      _assertReceiverError(error20, revertData, cases[i][1], "2.0");

      vm.recordLogs();
      s_offRamp16.execute(
        [bytes32(0), bytes32(0)], abi.encode(_reports(_inboundMessage(sequenceNumber, keccak256(revertData))))
      );
      Vm.Log memory log16 = _logFrom(vm.getRecordedLogs(), address(s_offRamp16));
      (, uint8 state16, bytes memory error16,) = abi.decode(log16.data, (bytes32, uint8, bytes, uint256));
      assertEq(state16, 3, "1.6 failure state log");
      _assertReceiverError(error16, revertData, cases[i][2], "1.6");
    }
  }

  function testReceiverDefaultRevertIsFourBytesAndChosenDataCanBeCleared() external {
    s_receiver.setShouldRevert(true);
    s_receiver.setRevertDataLength(0);
    vm.expectRevert(SimReceiver.RequestedFailure.selector);
    s_receiver.receiveMessage(bytes32(0), "");

    s_receiver.setRevertData("");
    vm.expectRevert(bytes(""));
    s_receiver.receiveMessage(bytes32(0), "");

    s_receiver.clearRevertData();
    s_receiver.setShouldRevert(false);
    s_receiver.receiveMessage(bytes32(0), "");
  }

  function testViewRevertControlsAndOnRampFeeQuoterSetter() external {
    SimFeeQuoter replacement = new SimFeeQuoter("FeeQuoter 1.6.0");
    s_onRamp20.setFeeQuoter(address(replacement));
    s_onRamp16.setFeeQuoter(address(replacement));
    bytes memory raw = _static(address(s_onRamp20), abi.encodeWithSelector(SimOnRamp20.getDynamicConfig.selector));
    assertEq(address(uint160(_word(raw, 0))), address(replacement), "2.0 dynamic fee quoter");
    raw = _static(address(s_onRamp16), abi.encodeWithSelector(SimOnRamp16.getDynamicConfig.selector));
    assertEq(address(uint160(_word(raw, 0))), address(replacement), "1.6 dynamic fee quoter");
    assertEq(_word(raw, 2), 0, "1.6 message interceptor remains third word");

    s_rampRmn.setIsCursedReverts(true);
    _assertStaticReverts(address(s_rampRmn), abi.encodeWithSignature("isCursed(bytes16)", bytes16(0)));
    s_router.setTypeAndVersionReverts(true);
    _assertStaticReverts(address(s_router), abi.encodeWithSignature("typeAndVersion()"));
    s_onRamp20.setStaticConfigReverts(true);
    _assertStaticReverts(address(s_onRamp20), abi.encodeWithSelector(SimOnRamp20.getStaticConfig.selector));
    s_offRamp20.setStaticConfigReverts(true);
    _assertStaticReverts(address(s_offRamp20), abi.encodeWithSelector(SimOffRamp20.getStaticConfig.selector));
    s_onRamp16.setStaticConfigReverts(true);
    _assertStaticReverts(address(s_onRamp16), abi.encodeWithSelector(SimOnRamp16.getStaticConfig.selector));
    s_offRamp16.setStaticConfigReverts(true);
    _assertStaticReverts(address(s_offRamp16), abi.encodeWithSelector(SimOffRamp16.getStaticConfig.selector));
    replacement.setDestinationConfigReverts(true);
    _assertStaticReverts(
      address(replacement), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, DESTINATION)
    );
  }

  function testFeeQuoterLayoutFollowsVersionSwitchBothDirections() external {
    bytes memory raw20 =
      _static(address(s_feeQuoter), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, DESTINATION));
    assertEq(raw20.length, 11 * 32, "2.0 fee config word count");
    s_feeQuoter.setTypeAndVersion("FeeQuoter 1.6.0");
    raw20 = _static(address(s_feeQuoter), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, DESTINATION));
    assertEq(raw20.length, 19 * 32, "2.0 deployment switched to 1.6 layout");

    SimFeeQuoter fee16 = new SimFeeQuoter("FeeQuoter 1.6.0");
    bytes memory raw16 = _static(address(fee16), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, 1));
    assertEq(raw16.length, 19 * 32, "1.6 fee config word count");
    fee16.setTypeAndVersion("FeeQuoter 2.0.0");
    raw16 = _static(address(fee16), abi.encodeWithSelector(SimFeeQuoter.getDestChainConfig.selector, 1));
    assertEq(raw16.length, 11 * 32, "1.6 deployment switched to 2.0 layout");
  }

  function testV16SourceConfigEnabledAndMinSequenceUseDistinctWords() external {
    s_offRamp16.commitRoot(SOURCE, abi.encode(address(s_onRamp16)), 1, 7, keccak256("advance minimum"), false);
    bytes memory raw =
      _static(address(s_offRamp16), abi.encodeWithSelector(SimOffRamp16.getSourceChainConfig.selector, SOURCE));
    assertEq(_word(raw, 2), 1, "1.6 source enabled word remains true");
    assertEq(_word(raw, 3), 8, "1.6 source minimum sequence advances");
  }

  function _routerMessage() private view returns (SimTypes.EVM2AnyMessage memory message) {
    SimTypes.EVMTokenAmount[] memory tokens = new SimTypes.EVMTokenAmount[](0);
    message = SimTypes.EVM2AnyMessage({
      receiver: abi.encode(address(s_receiver)),
      data: hex"010203",
      tokenAmounts: tokens,
      feeToken: address(0xFEE),
      extraArgs: bytes("")
    });
  }

  function _send20AndGetEncoded() private returns (bytes memory encoded) {
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, _routerMessage());
    Vm.Log memory sent = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, encoded,,) = abi.decode(sent.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
  }

  function _send20AndGetEncodedFor(address receiver, bytes memory extraArgs) private returns (bytes memory encoded) {
    SimTypes.EVM2AnyMessage memory message = _routerMessage();
    message.receiver = abi.encode(receiver);
    message.extraArgs = extraArgs;
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, message);
    Vm.Log memory sent = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (,, encoded,,) = abi.decode(sent.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
  }

  function _assertV20Finality(bytes4 finality, uint32 gasLimit) private {
    SimTypes.EVM2AnyMessage memory message = _routerMessage();
    message.feeToken = address(0);
    message.extraArgs = abi.encodePacked(bytes4(0xa69dd4aa), gasLimit, finality, bytes7(0));
    vm.recordLogs();
    s_router.ccipSend(DESTINATION, message);
    Vm.Log memory sent = _logFrom(vm.getRecordedLogs(), address(s_onRamp20));
    (address feeToken,, bytes memory encoded, SimTypes.Receipt[] memory receipts,) =
      abi.decode(sent.data, (address, uint256, bytes, SimTypes.Receipt[], bytes[]));
    SimMessageV1.Message memory packed = SimMessageV1.decode(encoded);
    assertEq(uint32(packed.finality), uint32(finality), "requested finality");
    assertEq(packed.ccipReceiveGasLimit, gasLimit, "requested receive gas");
    assertEq(feeToken, address(0xBEEF), "native fee represented by wrapped token");
    assertEq(receipts.length, 1, "receipt present");
    assertTrue(receipts[0].feeTokenAmount > 0, "receipt fee nonzero");
    assertEq(receipts[0].destGasLimit, gasLimit, "receipt gas limit");
  }

  function _expectInvalidExtraArgs(bytes4 finality, bytes7 reserved) private {
    SimTypes.EVM2AnyMessage memory message = _routerMessage();
    message.extraArgs = abi.encodePacked(bytes4(0xa69dd4aa), uint32(1), finality, reserved);
    vm.expectRevert(SimOnRamp20.InvalidExtraArgs.selector);
    s_router.ccipSend(DESTINATION, message);
  }

  function _inbound(SimTypes.EVM2AnyRampMessage memory outbound)
    private
    pure
    returns (SimTypes.Any2EVMRampMessage memory)
  {
    return _inboundMessageFrom(outbound.header, outbound.data, outbound.receiver);
  }

  function _inboundMessage(uint64 sequenceNumber, bytes32 messageId)
    private
    view
    returns (SimTypes.Any2EVMRampMessage memory)
  {
    SimTypes.RampMessageHeader memory header = SimTypes.RampMessageHeader({
      messageId: messageId,
      sourceChainSelector: SOURCE,
      destChainSelector: DESTINATION,
      sequenceNumber: sequenceNumber,
      nonce: 0
    });
    return _inboundMessageFrom(header, hex"010203", abi.encodePacked(address(s_receiver)));
  }

  function _inboundMessageFrom(SimTypes.RampMessageHeader memory header, bytes memory data, bytes memory receiverBytes)
    private
    pure
    returns (SimTypes.Any2EVMRampMessage memory)
  {
    SimTypes.Any2EVMTokenTransfer[] memory tokens = new SimTypes.Any2EVMTokenTransfer[](0);
    return SimTypes.Any2EVMRampMessage({
      header: header,
      sender: abi.encode(address(0x1234)),
      data: data,
      receiver: _toAddress(receiverBytes),
      gasLimit: 0,
      tokenAmounts: tokens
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

  function _twoMessageReport(SimTypes.Any2EVMRampMessage memory first, SimTypes.Any2EVMRampMessage memory second)
    private
    pure
    returns (SimTypes.ExecutionReport[] memory reports)
  {
    reports = new SimTypes.ExecutionReport[](1);
    SimTypes.Any2EVMRampMessage[] memory messages = new SimTypes.Any2EVMRampMessage[](2);
    messages[0] = first;
    messages[1] = second;
    bytes[][] memory tokenData = new bytes[][](2);
    tokenData[0] = new bytes[](0);
    tokenData[1] = new bytes[](0);
    reports[0] = SimTypes.ExecutionReport({
      sourceChainSelector: SOURCE,
      messages: messages,
      offchainTokenData: tokenData,
      proofs: new bytes32[](0),
      proofFlagBits: 0
    });
  }

  function _overrides() private pure returns (SimTypes.GasLimitOverride[][] memory overrides) {
    overrides = new SimTypes.GasLimitOverride[][](1);
    overrides[0] = new SimTypes.GasLimitOverride[](1);
    overrides[0][0] = SimTypes.GasLimitOverride({ receiverExecutionGasLimit: 0, tokenGasOverrides: new uint32[](0) });
  }

  function _eventTopic(string memory abiJson, uint256 index) private pure returns (bytes32) {
    string memory path = string.concat(".events[", _digit(index), "].signature");
    return keccak256(bytes(vm.parseJsonString(abiJson, path)));
  }

  function _logFrom(Vm.Log[] memory logs, address emitter) private pure returns (Vm.Log memory) {
    for (uint256 i; i < logs.length; ++i) {
      if (logs[i].emitter == emitter) return logs[i];
    }
    revert AssertionFailed("emitter log not found");
  }

  function _static(address target, bytes memory callData) private view returns (bytes memory result) {
    (bool ok, bytes memory raw) = target.staticcall(callData);
    assertTrue(ok, "static call failed");
    return raw;
  }

  function _assertStaticReverts(address target, bytes memory callData) private view {
    (bool ok,) = target.staticcall(callData);
    assertTrue(!ok, "static call should revert");
  }

  function _word(bytes memory raw, uint256 index) private pure returns (uint256 result) {
    if (raw.length < (index + 1) * 32) revert AssertionFailed("raw word missing");
    assembly {
      result := mload(add(add(raw, 32), mul(index, 32)))
    }
  }

  function _toAddress(bytes memory value) private pure returns (address result) {
    if (value.length == 32) {
      assembly {
        result := and(mload(add(value, 32)), 0xffffffffffffffffffffffffffffffffffffffff)
      }
      return result;
    }
    if (value.length != 20) revert AssertionFailed("receiver is not an EVM address");
    assembly {
      result := shr(96, mload(add(value, 32)))
    }
  }

  function _hasTopic(Vm.Log[] memory logs, address emitter, bytes32 topic) private pure returns (bool) {
    for (uint256 i; i < logs.length; ++i) {
      if (logs[i].emitter == emitter && logs[i].topics.length > 0 && logs[i].topics[0] == topic) return true;
    }
    return false;
  }

  function _selector(bytes memory data) private pure returns (bytes4 result) {
    if (data.length < 4) revert AssertionFailed("selector missing");
    assembly {
      result := mload(add(data, 32))
    }
  }

  // Every byte is non-zero, and no two bytes of one revert are equal.
  function _distinctRevertData(uint256 length) private pure returns (bytes memory data) {
    data = new bytes(length);
    for (uint256 i; i < length; ++i) {
      data[i] = bytes32(i + 1)[31];
    }
  }

  function _assertReceiverError(bytes memory got, bytes memory revertData, uint256 expectedLength, string memory label)
    private
    pure
  {
    uint256 innerLength = revertData.length > 132 ? 132 : revertData.length;
    assertEq(got.length, expectedLength, string.concat(label, " return data length"));
    assertEq(uint32(_selector(got)), uint32(0x0a8d6e8c), string.concat(label, " receiver error selector"));
    assertEq(_wordAt(got, 4), 0x20, string.concat(label, " receiver error offset word"));
    assertEq(_wordAt(got, 36), innerLength, string.concat(label, " receiver error length word"));
    for (uint256 i = 68; i < got.length; ++i) {
      bytes1 expected = i - 68 < innerLength ? revertData[i - 68] : bytes1(0);
      assertEq(uint8(got[i]), uint8(expected), string.concat(label, " receiver error data byte"));
    }
  }

  function _wordAt(bytes memory data, uint256 offset) private pure returns (uint256 result) {
    if (data.length < offset + 32) revert AssertionFailed("word missing");
    assembly {
      result := mload(add(add(data, 32), offset))
    }
  }

  function _digit(uint256 value) private pure returns (string memory) {
    if (value > 9) revert AssertionFailed("ABI index too large");
    bytes memory result = new bytes(1);
    result[0] = bytes("0123456789")[value];
    return string(result);
  }
}
