// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";

// Test stand-in for the fee-quoter destination gate read by the service.
contract SimFeeQuoter is SimVersioned {
  error DestinationConfigReverted();

  mapping(uint64 destChainSelector => bool enabled) private s_enabled;
  bool private s_destinationConfigReverts;

  constructor(string memory version) SimVersioned(version) { }

  function getDestChainConfig(uint64 destChainSelector) external view {
    if (s_destinationConfigReverts) revert DestinationConfigReverted();
    uint256 enabled = s_enabled[destChainSelector] ? 1 : 0;
    bytes memory versionBytes = bytes(_currentTypeAndVersion());
    bool isVersion16 = versionBytes.length > 10 && versionBytes[10] == 0x31;
    uint256 wordCount = isVersion16 ? 19 : 11;
    assembly ("memory-safe") {
      let result := mload(0x40)
      let end := add(result, mul(wordCount, 0x20))
      for { let cursor := result } lt(cursor, end) { cursor := add(cursor, 0x20) } { mstore(cursor, 0) }
      mstore(result, enabled)
      return(result, mul(wordCount, 0x20))
    }
  }

  function setDestinationEnabled(uint64 destChainSelector, bool enabled) external onlyOwner {
    s_enabled[destChainSelector] = enabled;
  }

  function setDestinationConfigReverts(bool shouldRevert) external onlyOwner {
    s_destinationConfigReverts = shouldRevert;
  }
}
