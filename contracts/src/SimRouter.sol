// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";
import { SimTypes } from "./SimTypes.sol";

interface ISimOnRamp {
  function forwardFromRouter(uint64 destChainSelector, address sender, SimTypes.EVM2AnyMessage calldata message)
    external
    payable
    returns (bytes32);
}

interface ISimGlobalCurse {
  function isCursed() external view returns (bool);
}

// Test stand-in router for local lane discovery and sends.
contract SimRouter is SimVersioned {
  error DestinationNotConfigured();
  error RouterCursed();

  struct OffRamp {
    uint64 sourceChainSelector;
    address offRamp;
  }

  address private immutable i_armProxy;
  address private immutable i_wrappedNative;
  mapping(uint64 destChainSelector => address onRamp) private s_onRamps;
  OffRamp[] private s_offRamps;

  constructor(address armProxy, address wrappedNative) SimVersioned("Router 1.2.0") {
    if (armProxy == address(0) || wrappedNative == address(0)) revert ZeroAddress();
    i_armProxy = armProxy;
    i_wrappedNative = wrappedNative;
  }

  function getOnRamp(uint64 destChainSelector) external view returns (address) {
    return s_onRamps[destChainSelector];
  }

  function getOffRamps() external view returns (OffRamp[] memory) {
    return s_offRamps;
  }

  function getArmProxy() external view returns (address) {
    return i_armProxy;
  }

  function getWrappedNative() external view returns (address) {
    return i_wrappedNative;
  }

  function setOnRamp(uint64 destChainSelector, address onRamp) external onlyOwner {
    s_onRamps[destChainSelector] = onRamp;
  }

  function removeOnRamp(uint64 destChainSelector) external onlyOwner {
    delete s_onRamps[destChainSelector];
  }

  function addOffRamp(uint64 sourceChainSelector, address offRamp) external onlyOwner {
    if (offRamp == address(0)) revert ZeroAddress();
    s_offRamps.push(OffRamp({ sourceChainSelector: sourceChainSelector, offRamp: offRamp }));
  }

  function removeOffRamp(uint64 sourceChainSelector, address offRamp) external onlyOwner {
    uint256 length = s_offRamps.length;
    for (uint256 i; i < length; ++i) {
      OffRamp memory candidate = s_offRamps[i];
      if (candidate.sourceChainSelector == sourceChainSelector && candidate.offRamp == offRamp) {
        s_offRamps[i] = s_offRamps[length - 1];
        s_offRamps.pop();
        return;
      }
    }
  }

  function ccipSend(uint64 destChainSelector, SimTypes.EVM2AnyMessage calldata message)
    external
    payable
    returns (bytes32)
  {
    if (ISimGlobalCurse(i_armProxy).isCursed()) revert RouterCursed();
    address onRamp = s_onRamps[destChainSelector];
    if (onRamp == address(0)) revert DestinationNotConfigured();
    SimTypes.EVM2AnyMessage memory forwarded = message;
    if (forwarded.feeToken == address(0)) forwarded.feeToken = i_wrappedNative;
    return ISimOnRamp(onRamp).forwardFromRouter{ value: msg.value }(destChainSelector, msg.sender, forwarded);
  }
}
