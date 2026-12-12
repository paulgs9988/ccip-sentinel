// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";
import { SimMessage16 } from "./SimMessage16.sol";
import { SimTypes } from "./SimTypes.sol";

interface ISimSubjectCurseOffRamp16 {
  function isCursed(bytes16 subject) external view returns (bool);
}

// Test stand-in 1.6 OffRamp with commits and receiver-driven executions.
contract SimOffRamp16 is SimVersioned {
  error CommitOnRampMismatch();
  error CommitSequenceMismatch();
  error FailedRetry();
  error InvalidDestination();
  error InvalidRange();
  error ManualExecutionNotYetEnabled();
  error MissingCommit();
  error SourceCursed();
  error SourceDisabled();
  error RootAlreadyCommitted();
  error RootBlessingMismatch();
  error RootIsZero();
  error ReceiverError(bytes revertData);
  error StaticConfigReverted();

  struct SourceChainConfig {
    address router;
    bool isEnabled;
    uint64 minSeqNr;
    bool isRMNVerificationDisabled;
    bytes onRamp;
  }

  struct CommittedRange {
    uint64 minSeqNr;
    uint64 maxSeqNr;
    bytes32 root;
    uint256 committedAt;
  }

  uint8 internal constant IN_PROGRESS = 1;
  uint8 internal constant SUCCESS = 2;
  uint8 internal constant FAILURE = 3;

  uint64 private immutable i_chainSelector;
  address private immutable i_rmnRemote;
  address private immutable i_feeQuoter;
  uint32 private s_permissionlessExecutionThresholdSeconds;
  mapping(uint64 sourceChainSelector => SourceChainConfig config) private s_sourceConfigs;
  mapping(uint64 sourceChainSelector => CommittedRange[] ranges) private s_committedRanges;
  mapping(uint64 sourceChainSelector => mapping(bytes32 root => uint256 committedAt)) private s_rootTimestamps;
  mapping(uint64 sourceChainSelector => mapping(bytes32 root => bool committed)) private s_rootCommitted;
  mapping(uint64 sourceChainSelector => mapping(uint64 sequenceNumber => uint8 state)) private s_executionStates;
  bool private s_commitValidationEnabled = true;
  bool private s_staticConfigReverts;

  event CommitReportAccepted(
    SimTypes.MerkleRoot[] blessedMerkleRoots,
    SimTypes.MerkleRoot[] unblessedMerkleRoots,
    SimTypes.PriceUpdates priceUpdates
  );
  event ExecutionStateChanged(
    uint64 indexed sourceChainSelector,
    uint64 indexed sequenceNumber,
    bytes32 indexed messageId,
    bytes32 messageHash,
    uint8 state,
    bytes returnData,
    uint256 gasUsed
  );
  event SkippedAlreadyExecutedMessage(uint64 sourceChainSelector, uint64 sequenceNumber);
  event SkippedReportExecution(uint64 sourceChainSelector);

  constructor(uint64 chainSelector, address rmnRemote, address feeQuoter, uint32 thresholdSeconds)
    SimVersioned("OffRamp 1.6.0")
  {
    if (rmnRemote == address(0) || feeQuoter == address(0)) revert ZeroAddress();
    i_chainSelector = chainSelector;
    i_rmnRemote = rmnRemote;
    i_feeQuoter = feeQuoter;
    s_permissionlessExecutionThresholdSeconds = thresholdSeconds;
  }

  function getStaticConfig()
    external
    view
    returns (
      uint64 chainSelector,
      uint16 gasForCallExactCheck,
      address rmnRemote,
      address tokenAdminRegistry,
      address nonceManager
    )
  {
    if (s_staticConfigReverts) revert StaticConfigReverted();
    return (i_chainSelector, 0, i_rmnRemote, address(0), address(0));
  }

  function getDynamicConfig()
    external
    view
    returns (address feeQuoter, uint32 permissionLessExecutionThresholdSeconds, address messageInterceptor)
  {
    return (i_feeQuoter, s_permissionlessExecutionThresholdSeconds, address(0));
  }

  function getSourceChainConfig(uint64 sourceChainSelector) external view returns (SourceChainConfig memory) {
    return s_sourceConfigs[sourceChainSelector];
  }

  function getExecutionState(uint64 sourceChainSelector, uint64 sequenceNumber) external view returns (uint8) {
    return s_executionStates[sourceChainSelector][sequenceNumber];
  }

  function getMerkleRoot(uint64 sourceChainSelector, bytes32 root) external view returns (uint256) {
    return s_rootTimestamps[sourceChainSelector][root];
  }

  function setSourceChainConfig(
    uint64 sourceChainSelector,
    address router,
    bool isEnabled,
    bool isRMNVerificationDisabled,
    bytes calldata onRamp
  ) external onlyOwner {
    SourceChainConfig storage config = s_sourceConfigs[sourceChainSelector];
    config.router = router;
    config.isEnabled = isEnabled;
    config.isRMNVerificationDisabled = isRMNVerificationDisabled;
    config.onRamp = onRamp;
    if (config.minSeqNr == 0) config.minSeqNr = 1;
  }

  function setSourceEnabled(uint64 sourceChainSelector, bool enabled) external onlyOwner {
    s_sourceConfigs[sourceChainSelector].isEnabled = enabled;
  }

  function setPermissionlessExecutionThreshold(uint32 thresholdSeconds) external onlyOwner {
    s_permissionlessExecutionThresholdSeconds = thresholdSeconds;
  }

  function setCommitValidationEnabled(bool enabled) external onlyOwner {
    s_commitValidationEnabled = enabled;
  }

  function setStaticConfigReverts(bool shouldRevert) external onlyOwner {
    s_staticConfigReverts = shouldRevert;
  }

  function commitReport(
    SimTypes.MerkleRoot[] calldata blessed,
    SimTypes.MerkleRoot[] calldata unblessed,
    SimTypes.PriceUpdates calldata prices
  ) external onlyOwner {
    for (uint256 i; i < blessed.length; ++i) {
      _recordRoot(blessed[i], true);
    }
    for (uint256 i; i < unblessed.length; ++i) {
      _recordRoot(unblessed[i], false);
    }
    emit CommitReportAccepted(blessed, unblessed, prices);
  }

  function commitRoot(
    uint64 sourceChainSelector,
    bytes calldata onRampAddress,
    uint64 minSeqNr,
    uint64 maxSeqNr,
    bytes32 root,
    bool blessed
  ) external onlyOwner {
    SimTypes.MerkleRoot[] memory selected = new SimTypes.MerkleRoot[](1);
    selected[0] = SimTypes.MerkleRoot({
      sourceChainSelector: sourceChainSelector,
      onRampAddress: onRampAddress,
      minSeqNr: minSeqNr,
      maxSeqNr: maxSeqNr,
      merkleRoot: root
    });
    _recordRoot(selected[0], blessed);
    SimTypes.MerkleRoot[] memory empty = new SimTypes.MerkleRoot[](0);
    SimTypes.TokenPriceUpdate[] memory tokenPrices = new SimTypes.TokenPriceUpdate[](0);
    SimTypes.GasPriceUpdate[] memory gasPrices = new SimTypes.GasPriceUpdate[](0);
    SimTypes.PriceUpdates memory prices =
      SimTypes.PriceUpdates({ tokenPriceUpdates: tokenPrices, gasPriceUpdates: gasPrices });
    if (blessed) emit CommitReportAccepted(selected, empty, prices);
    else emit CommitReportAccepted(empty, selected, prices);
  }

  function execute(bytes32[2] calldata, bytes calldata report) external {
    SimTypes.ExecutionReport[] memory reports = abi.decode(report, (SimTypes.ExecutionReport[]));
    for (uint256 i; i < reports.length; ++i) {
      if (ISimSubjectCurseOffRamp16(i_rmnRemote).isCursed(bytes16(uint128(reports[i].sourceChainSelector)))) {
        emit SkippedReportExecution(reports[i].sourceChainSelector);
        continue;
      }
      for (uint256 j; j < reports[i].messages.length; ++j) {
        _executeMessage(reports[i].messages[j], false);
      }
    }
  }

  function manuallyExecute(
    SimTypes.ExecutionReport[] calldata reports,
    SimTypes.GasLimitOverride[][] calldata gasLimitOverrides
  ) external {
    if (reports.length != gasLimitOverrides.length) revert InvalidRange();
    for (uint256 i; i < reports.length; ++i) {
      if (reports[i].messages.length != gasLimitOverrides[i].length) revert InvalidRange();
      for (uint256 j; j < reports[i].messages.length; ++j) {
        _executeMessage(reports[i].messages[j], true);
      }
    }
  }

  function _recordRoot(SimTypes.MerkleRoot memory root, bool blessed) private {
    if (root.minSeqNr > root.maxSeqNr) revert InvalidRange();
    SourceChainConfig storage config = s_sourceConfigs[root.sourceChainSelector];
    if (!config.isEnabled) revert SourceDisabled();
    if (ISimSubjectCurseOffRamp16(i_rmnRemote).isCursed(bytes16(uint128(root.sourceChainSelector)))) {
      revert SourceCursed();
    }
    if (s_commitValidationEnabled) {
      if (keccak256(root.onRampAddress) != keccak256(config.onRamp)) revert CommitOnRampMismatch();
      if (root.minSeqNr != config.minSeqNr) revert CommitSequenceMismatch();
      if (blessed == config.isRMNVerificationDisabled) revert RootBlessingMismatch();
      if (root.merkleRoot == bytes32(0)) revert RootIsZero();
      if (s_rootCommitted[root.sourceChainSelector][root.merkleRoot]) revert RootAlreadyCommitted();
    }
    s_committedRanges[root.sourceChainSelector].push(
      CommittedRange({
        minSeqNr: root.minSeqNr, maxSeqNr: root.maxSeqNr, root: root.merkleRoot, committedAt: block.timestamp
      })
    );
    s_rootTimestamps[root.sourceChainSelector][root.merkleRoot] = block.timestamp;
    s_rootCommitted[root.sourceChainSelector][root.merkleRoot] = true;
    config.minSeqNr = root.maxSeqNr + 1;
  }

  function _executeMessage(SimTypes.Any2EVMRampMessage memory message, bool manual) private {
    if (message.header.destChainSelector != i_chainSelector) revert InvalidDestination();
    uint64 source = message.header.sourceChainSelector;
    SourceChainConfig storage config = s_sourceConfigs[source];
    if (!config.isEnabled) revert SourceDisabled();
    if (ISimSubjectCurseOffRamp16(i_rmnRemote).isCursed(bytes16(uint128(source)))) revert SourceCursed();
    CommittedRange memory committed = _coveringRange(source, message.header.sequenceNumber);
    uint8 previousState = s_executionStates[source][message.header.sequenceNumber];
    if (previousState == SUCCESS || previousState == IN_PROGRESS) {
      emit SkippedAlreadyExecutedMessage(source, message.header.sequenceNumber);
      return;
    }
    if (manual && previousState != FAILURE) {
      if (block.timestamp <= committed.committedAt + s_permissionlessExecutionThresholdSeconds) {
        revert ManualExecutionNotYetEnabled();
      }
    }
    if (!manual && previousState == FAILURE) return;

    bytes32 messageHash = SimMessage16.messageHash(message, config.onRamp);
    uint256 gasStart = gasleft();
    s_executionStates[source][message.header.sequenceNumber] = IN_PROGRESS;
    (bool ok, bytes memory revertData) = message.receiver
      .call(abi.encodeWithSignature("receiveMessage(bytes32,bytes)", message.header.messageId, message.data));
    if (ok) {
      s_executionStates[source][message.header.sequenceNumber] = SUCCESS;
      uint256 successGasUsed = gasStart - gasleft();
      emit ExecutionStateChanged(
        source, message.header.sequenceNumber, message.header.messageId, messageHash, SUCCESS, bytes(""), successGasUsed
      );
      return;
    }
    if (previousState == FAILURE) revert FailedRetry();
    s_executionStates[source][message.header.sequenceNumber] = FAILURE;
    uint256 failureGasUsed = gasStart - gasleft();
    emit ExecutionStateChanged(
      source,
      message.header.sequenceNumber,
      message.header.messageId,
      messageHash,
      FAILURE,
      _receiverError(revertData),
      failureGasUsed
    );
  }

  function _coveringRange(uint64 sourceChainSelector, uint64 sequenceNumber)
    private
    view
    returns (CommittedRange memory)
  {
    CommittedRange[] storage ranges = s_committedRanges[sourceChainSelector];
    for (uint256 i; i < ranges.length; ++i) {
      if (ranges[i].minSeqNr <= sequenceNumber && sequenceNumber <= ranges[i].maxSeqNr) return ranges[i];
    }
    revert MissingCommit();
  }

  function _receiverError(bytes memory revertData) private pure returns (bytes memory encoded) {
    uint256 length = revertData.length > 132 ? 132 : revertData.length;
    bytes memory truncated = new bytes(length);
    for (uint256 i; i < length; ++i) {
      truncated[i] = revertData[i];
    }
    encoded = abi.encodeWithSelector(ReceiverError.selector, truncated);
  }
}
