// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";
import { SimMessageV1 } from "./SimMessageV1.sol";
import { SimTypes } from "./SimTypes.sol";

interface ISimSubjectCurse20 {
  function isCursed(bytes16 subject) external view returns (bool);
}

interface ISimFeeDestination20 {
  function getDestChainConfig(uint64 destChainSelector) external view returns (bool);
}

// Test stand-in 2.0 OnRamp that emits packed messages.
contract SimOnRamp20 is SimVersioned {
  error DestinationNotConfigured();
  error DestinationCursed();
  error DestinationFeeDisabled();
  error OnlyRouter();
  error TooManyTokens();
  error InvalidReceiver();
  error InvalidExtraArgs();
  error StaticConfigReverted();

  struct DestChainConfig {
    address router;
    uint64 messageNumber;
    uint8 addressBytesLength;
    bool tokenReceiverAllowed;
    uint16 messageNetworkFeeUSDCents;
    uint16 tokenNetworkFeeUSDCents;
    uint32 baseExecutionGasCost;
    address defaultExecutor;
    address[] laneMandatedCCVs;
    address[] defaultCCVs;
    bytes offRamp;
  }

  uint64 private immutable i_chainSelector;
  address private immutable i_rmnRemote;
  address private s_feeQuoter;
  bool private s_staticConfigReverts;
  mapping(uint64 destChainSelector => DestChainConfig config) private s_destConfigs;
  mapping(uint64 destChainSelector => address router) private s_configuredRouters;

  event CCIPMessageSent(
    uint64 indexed destChainSelector,
    address indexed sender,
    bytes32 indexed messageId,
    address feeToken,
    uint256 tokenAmountBeforeTokenPoolFees,
    bytes encodedMessage,
    SimTypes.Receipt[] receipts,
    bytes[] verifierBlobs
  );

  constructor(uint64 chainSelector, address rmnRemote, address feeQuoter) SimVersioned("OnRamp 2.0.0") {
    if (rmnRemote == address(0) || feeQuoter == address(0)) revert ZeroAddress();
    i_chainSelector = chainSelector;
    i_rmnRemote = rmnRemote;
    s_feeQuoter = feeQuoter;
  }

  function getStaticConfig()
    external
    view
    returns (uint64 chainSelector, address rmnRemote, uint32 maxUSDCentsPerMessage, address tokenAdminRegistry)
  {
    if (s_staticConfigReverts) revert StaticConfigReverted();
    return (i_chainSelector, i_rmnRemote, 0, address(0));
  }

  function getDynamicConfig()
    external
    view
    returns (address feeQuoter, bool reentrancyGuardEntered, address feeAggregator)
  {
    return (s_feeQuoter, false, address(0));
  }

  function getDestChainConfig(uint64 destChainSelector) external view returns (DestChainConfig memory) {
    return s_destConfigs[destChainSelector];
  }

  function setDestChainConfig(uint64 destChainSelector, address router, bytes calldata offRamp) external onlyOwner {
    DestChainConfig storage config = s_destConfigs[destChainSelector];
    config.router = router;
    s_configuredRouters[destChainSelector] = router;
    config.addressBytesLength = uint8(offRamp.length);
    config.tokenReceiverAllowed = true;
    config.offRamp = offRamp;
  }

  function setDestinationEnabled(uint64 destChainSelector, bool enabled) external onlyOwner {
    s_destConfigs[destChainSelector].router = enabled ? s_configuredRouters[destChainSelector] : address(0);
  }

  function setFeeQuoter(address feeQuoter) external onlyOwner {
    if (feeQuoter == address(0)) revert ZeroAddress();
    s_feeQuoter = feeQuoter;
  }

  function setStaticConfigReverts(bool shouldRevert) external onlyOwner {
    s_staticConfigReverts = shouldRevert;
  }

  function forwardFromRouter(uint64 destChainSelector, address sender, SimTypes.EVM2AnyMessage calldata input)
    external
    payable
    returns (bytes32 messageId)
  {
    DestChainConfig storage config = s_destConfigs[destChainSelector];
    if (config.router == address(0)) revert DestinationNotConfigured();
    if (msg.sender != config.router) revert OnlyRouter();
    if (ISimSubjectCurse20(i_rmnRemote).isCursed(bytes16(uint128(destChainSelector)))) revert DestinationCursed();
    if (!ISimFeeDestination20(s_feeQuoter).getDestChainConfig(destChainSelector)) revert DestinationFeeDisabled();
    if (input.tokenAmounts.length > 1) revert TooManyTokens();

    uint64 messageNumber = ++config.messageNumber;
    bytes memory receiver = _normalizeAddress(input.receiver, config.addressBytesLength);
    (uint32 receiveGasLimit, bytes4 finality) = _parseExtraArgs(input.extraArgs);
    bytes memory tokenTransfer;
    uint256 amountBeforeFees;
    if (input.tokenAmounts.length == 1) {
      SimTypes.EVMTokenAmount calldata token = input.tokenAmounts[0];
      amountBeforeFees = token.amount;
      tokenTransfer = SimMessageV1.encodeTokenTransfer(
        SimMessageV1.TokenTransfer({
          amount: token.amount,
          sourcePoolAddress: abi.encode(token.token),
          sourceTokenAddress: abi.encode(token.token),
          destTokenAddress: abi.encodePacked(token.token),
          tokenReceiver: receiver,
          extraData: bytes("")
        })
      );
    }

    SimMessageV1.Message memory packed = SimMessageV1.Message({
      sourceChainSelector: i_chainSelector,
      destChainSelector: destChainSelector,
      messageNumber: messageNumber,
      executionGasLimit: 0,
      ccipReceiveGasLimit: receiveGasLimit,
      finality: finality,
      ccvAndExecutorHash: bytes32(0),
      onRampAddress: abi.encode(address(this)),
      offRampAddress: config.offRamp,
      sender: abi.encode(sender),
      receiver: receiver,
      destBlob: bytes(""),
      tokenTransfer: tokenTransfer,
      data: input.data
    });
    bytes memory encodedMessage = SimMessageV1.encode(packed);
    messageId = keccak256(encodedMessage);
    SimTypes.Receipt[] memory receipts = new SimTypes.Receipt[](1);
    receipts[0] = SimTypes.Receipt({
      issuer: msg.sender,
      destGasLimit: receiveGasLimit,
      destBytesOverhead: 0,
      feeTokenAmount: msg.value == 0 ? 1 : msg.value,
      extraArgs: bytes("")
    });
    bytes[] memory verifierBlobs = new bytes[](1);
    verifierBlobs[0] = hex"e9a05a20";
    emit CCIPMessageSent(
      destChainSelector, sender, messageId, input.feeToken, amountBeforeFees, encodedMessage, receipts, verifierBlobs
    );
  }

  function _normalizeAddress(bytes calldata encoded, uint8 addressBytesLength)
    private
    pure
    returns (bytes memory normalized)
  {
    if (addressBytesLength == 0) revert InvalidReceiver();
    if (encoded.length == addressBytesLength) return encoded;
    if (encoded.length != 32 || addressBytesLength > 32) revert InvalidReceiver();
    uint256 prefixLength = 32 - addressBytesLength;
    for (uint256 i; i < prefixLength; ++i) {
      if (encoded[i] != bytes1(0)) revert InvalidReceiver();
    }
    normalized = new bytes(addressBytesLength);
    for (uint256 i; i < addressBytesLength; ++i) {
      normalized[i] = encoded[prefixLength + i];
    }
  }

  function _parseExtraArgs(bytes calldata extraArgs) private pure returns (uint32 gasLimit, bytes4 finality) {
    if (extraArgs.length == 0) return (0, bytes4(0));
    if (extraArgs.length != 19 || bytes4(extraArgs[0:4]) != bytes4(0xa69dd4aa)) revert InvalidExtraArgs();
    gasLimit = uint32(bytes4(extraArgs[4:8]));
    finality = bytes4(extraArgs[8:12]);
    uint32 rawFinality = uint32(finality);
    uint32 depth = rawFinality & type(uint16).max;
    uint32 flags = rawFinality >> 16;
    bool isSingleFlag = flags != 0 && (flags & (flags - 1)) == 0;
    if (!(rawFinality == 0 || (depth != 0 && flags == 0) || (depth == 0 && isSingleFlag))) {
      revert InvalidExtraArgs();
    }
    for (uint256 i = 12; i < 19; ++i) {
      if (extraArgs[i] != bytes1(0)) revert InvalidExtraArgs();
    }
  }
}
