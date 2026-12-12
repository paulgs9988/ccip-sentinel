// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";
import { SimMessageV1 } from "./SimMessageV1.sol";

interface ISimSubjectCurseOffRamp20 {
  function isCursed(bytes16 subject) external view returns (bool);
}

// Test stand-in 2.0 OffRamp with receiver-driven execution outcomes.
contract SimOffRamp20 is SimVersioned {
  error AlreadySucceeded();
  error ExecutionInProgress();
  error FailedRetry();
  error InvalidDestination();
  error InvalidOnRamp();
  error SourceCursed();
  error SourceDisabled();
  error ReceiverAddressInvalid();
  error InvalidOffRamp();
  error ReceiverError(bytes revertData);
  error StaticConfigReverted();

  struct SourceChainConfig {
    address router;
    bool isEnabled;
    bytes[] onRamps;
    address[] defaultCCVs;
    address[] laneMandatedCCVs;
  }

  uint8 internal constant IN_PROGRESS = 1;
  uint8 internal constant SUCCESS = 2;
  uint8 internal constant FAILURE = 3;
  uint256 private constant MAX_RET_BYTES = 132;

  uint64 private immutable i_chainSelector;
  address private immutable i_rmnRemote;
  mapping(uint64 sourceChainSelector => SourceChainConfig config) private s_sourceConfigs;
  mapping(bytes32 messageId => uint8 state) private s_executionStates;
  bool private s_staticConfigReverts;

  event ExecutionStateChanged(
    uint64 indexed sourceChainSelector,
    uint64 indexed messageNumber,
    bytes32 indexed messageId,
    uint8 state,
    bytes returnData
  );

  constructor(uint64 chainSelector, address rmnRemote) SimVersioned("OffRamp 2.0.0") {
    if (rmnRemote == address(0)) revert ZeroAddress();
    i_chainSelector = chainSelector;
    i_rmnRemote = rmnRemote;
  }

  function getStaticConfig()
    external
    view
    returns (
      uint64 localChainSelector,
      uint16 gasForCallExactCheck,
      address rmnRemote,
      address tokenAdminRegistry,
      uint32 maxGasBufferToUpdateState
    )
  {
    if (s_staticConfigReverts) revert StaticConfigReverted();
    return (i_chainSelector, 0, i_rmnRemote, address(0), 0);
  }

  function getSourceChainConfig(uint64 sourceChainSelector) external view returns (SourceChainConfig memory) {
    return s_sourceConfigs[sourceChainSelector];
  }

  function getExecutionState(bytes32 messageId) external view returns (uint8) {
    return s_executionStates[messageId];
  }

  function setSourceChainConfig(uint64 sourceChainSelector, address router, bool isEnabled, bytes[] calldata onRamps)
    external
    onlyOwner
  {
    SourceChainConfig storage config = s_sourceConfigs[sourceChainSelector];
    config.router = router;
    config.isEnabled = isEnabled;
    delete config.onRamps;
    for (uint256 i; i < onRamps.length; ++i) {
      config.onRamps.push(onRamps[i]);
    }
  }

  function setSourceEnabled(uint64 sourceChainSelector, bool enabled) external onlyOwner {
    s_sourceConfigs[sourceChainSelector].isEnabled = enabled;
  }

  function setStaticConfigReverts(bool shouldRevert) external onlyOwner {
    s_staticConfigReverts = shouldRevert;
  }

  function execute(bytes calldata encodedMessage, address[] calldata, bytes[] calldata, uint32) external {
    bytes32 messageId = keccak256(encodedMessage);
    uint8 previousState = s_executionStates[messageId];
    if (previousState == SUCCESS) revert AlreadySucceeded();
    if (previousState == IN_PROGRESS) revert ExecutionInProgress();

    SimMessageV1.Message memory message = SimMessageV1.decode(encodedMessage);
    if (message.destChainSelector != i_chainSelector) revert InvalidDestination();
    SourceChainConfig storage config = s_sourceConfigs[message.sourceChainSelector];
    if (!config.isEnabled) revert SourceDisabled();
    if (!_contains(config.onRamps, message.onRampAddress)) revert InvalidOnRamp();
    if (_addressFromBytes(message.offRampAddress) != address(this)) revert InvalidOffRamp();
    if (ISimSubjectCurseOffRamp20(i_rmnRemote).isCursed(bytes16(uint128(message.sourceChainSelector)))) {
      revert SourceCursed();
    }
    address receiver = _addressFromBytes(message.receiver);
    s_executionStates[messageId] = IN_PROGRESS;
    (bool ok, bytes memory revertData) =
      receiver.call(abi.encodeWithSignature("receiveMessage(bytes32,bytes)", messageId, message.data));
    if (ok) {
      s_executionStates[messageId] = SUCCESS;
      emit ExecutionStateChanged(message.sourceChainSelector, message.messageNumber, messageId, SUCCESS, bytes(""));
      return;
    }
    if (previousState == FAILURE) revert FailedRetry();
    s_executionStates[messageId] = FAILURE;
    bytes memory returnData = _receiverError(revertData);
    emit ExecutionStateChanged(message.sourceChainSelector, message.messageNumber, messageId, FAILURE, returnData);
  }

  function _contains(bytes[] storage candidates, bytes memory expected) private view returns (bool) {
    bytes32 expectedHash = keccak256(expected);
    for (uint256 i; i < candidates.length; ++i) {
      if (keccak256(candidates[i]) == expectedHash) return true;
    }
    return false;
  }

  function _addressFromBytes(bytes memory value) private pure returns (address result) {
    if (value.length != 20) revert ReceiverAddressInvalid();
    for (uint256 i; i < 20; ++i) {
      result = address(uint160((uint160(result) << 8) | uint8(value[i])));
    }
  }

  // The 2.0 OffRamp cuts twice to MAX_RET_BYTES (132): the Router returns at most 132 bytes of the receiver's
  // revert data, and the gas-buffered self call copies at most 132 bytes of the ReceiverError(bytes) revert into
  // returnData (docs/spec/ARCHITECTURE.md 20.4).
  function _receiverError(bytes memory revertData) private pure returns (bytes memory) {
    return _prefix(abi.encodeWithSelector(ReceiverError.selector, _prefix(revertData)));
  }

  function _prefix(bytes memory data) private pure returns (bytes memory cut) {
    uint256 length = data.length > MAX_RET_BYTES ? MAX_RET_BYTES : data.length;
    cut = new bytes(length);
    for (uint256 i; i < length; ++i) {
      cut[i] = data[i];
    }
  }
}
