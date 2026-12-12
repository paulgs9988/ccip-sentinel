// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";
import { SimMessage16 } from "./SimMessage16.sol";
import { SimTypes } from "./SimTypes.sol";

interface ISimSubjectCurse16 {
  function isCursed(bytes16 subject) external view returns (bool);
}

interface ISimFeeDestination16 {
  function getDestChainConfig(uint64 destChainSelector) external view returns (bool);
}

// Test stand-in 1.6 OnRamp that emits the family-specific message tuple.
contract SimOnRamp16 is SimVersioned {
  error DestinationNotConfigured();
  error DestinationCursed();
  error DestinationFeeDisabled();
  error OnlyRouter();
  error InvalidReceiver();
  error StaticConfigReverted();

  struct DestChainConfig {
    uint64 sequenceNumber;
    bool allowlistEnabled;
    address router;
  }

  uint64 private immutable i_chainSelector;
  address private immutable i_rmnRemote;
  address private s_feeQuoter;
  bool private s_staticConfigReverts;
  mapping(uint64 destChainSelector => DestChainConfig config) private s_destConfigs;
  mapping(uint64 destChainSelector => address router) private s_configuredRouters;

  event CCIPMessageSent(
    uint64 indexed destChainSelector, uint64 indexed sequenceNumber, SimTypes.EVM2AnyRampMessage message
  );

  constructor(uint64 chainSelector, address rmnRemote, address feeQuoter) SimVersioned("OnRamp 1.6.0") {
    if (rmnRemote == address(0) || feeQuoter == address(0)) revert ZeroAddress();
    i_chainSelector = chainSelector;
    i_rmnRemote = rmnRemote;
    s_feeQuoter = feeQuoter;
  }

  function getStaticConfig()
    external
    view
    returns (uint64 chainSelector, address rmnRemote, address nonceManager, address tokenAdminRegistry)
  {
    if (s_staticConfigReverts) revert StaticConfigReverted();
    return (i_chainSelector, i_rmnRemote, address(0), address(0));
  }

  function getDynamicConfig()
    external
    view
    returns (
      address feeQuoter,
      bool reentrancyGuardEntered,
      address messageInterceptor,
      address feeAggregator,
      address allowlistAdmin
    )
  {
    return (s_feeQuoter, false, address(0), address(0), address(0));
  }

  function getDestChainConfig(uint64 destChainSelector)
    external
    view
    returns (uint64 sequenceNumber, bool allowlistEnabled, address router)
  {
    DestChainConfig storage config = s_destConfigs[destChainSelector];
    return (config.sequenceNumber, config.allowlistEnabled, config.router);
  }

  function setDestChainConfig(uint64 destChainSelector, address router, bool allowlistEnabled) external onlyOwner {
    DestChainConfig storage config = s_destConfigs[destChainSelector];
    config.router = router;
    s_configuredRouters[destChainSelector] = router;
    config.allowlistEnabled = allowlistEnabled;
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
    if (ISimSubjectCurse16(i_rmnRemote).isCursed(bytes16(uint128(destChainSelector)))) revert DestinationCursed();
    if (!ISimFeeDestination16(s_feeQuoter).getDestChainConfig(destChainSelector)) revert DestinationFeeDisabled();
    if (input.receiver.length != 32) revert InvalidReceiver();
    for (uint256 i; i < 12; ++i) {
      if (input.receiver[i] != bytes1(0)) revert InvalidReceiver();
    }

    uint64 sequenceNumber = ++config.sequenceNumber;
    SimTypes.EVM2AnyTokenTransfer[] memory transfers = new SimTypes.EVM2AnyTokenTransfer[](input.tokenAmounts.length);
    for (uint256 i; i < transfers.length; ++i) {
      transfers[i] = SimTypes.EVM2AnyTokenTransfer({
        sourcePoolAddress: input.tokenAmounts[i].token,
        destTokenAddress: abi.encodePacked(input.tokenAmounts[i].token),
        extraData: bytes(""),
        amount: input.tokenAmounts[i].amount,
        destExecData: bytes("")
      });
    }
    SimTypes.EVM2AnyRampMessage memory message = SimTypes.EVM2AnyRampMessage({
      header: SimTypes.RampMessageHeader({
        messageId: bytes32(0),
        sourceChainSelector: i_chainSelector,
        destChainSelector: destChainSelector,
        sequenceNumber: sequenceNumber,
        nonce: 0
      }),
      sender: sender,
      data: input.data,
      receiver: input.receiver,
      extraArgs: input.extraArgs,
      feeToken: input.feeToken,
      feeTokenAmount: msg.value,
      feeValueJuels: msg.value,
      tokenAmounts: transfers
    });
    messageId = SimMessage16.messageId(message, address(this));
    message.header.messageId = messageId;
    emit CCIPMessageSent(destChainSelector, sequenceNumber, message);
  }
}
