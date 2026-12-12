// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

// Test stand-in ownership and mutable version reporting for local scenarios.
abstract contract SimOwned {
  error OnlyOwner();
  error ZeroAddress();

  address public immutable owner;

  constructor() {
    owner = msg.sender;
  }

  modifier onlyOwner() {
    if (msg.sender != owner) revert OnlyOwner();
    _;
  }
}

// Test stand-in version reporting for contracts discovered by the service.
abstract contract SimVersioned is SimOwned {
  error ViewReverted();

  string private s_typeAndVersion;
  bool private s_typeAndVersionReverts;

  constructor(string memory initialTypeAndVersion) {
    s_typeAndVersion = initialTypeAndVersion;
  }

  function typeAndVersion() external view returns (string memory) {
    if (s_typeAndVersionReverts) revert ViewReverted();
    return s_typeAndVersion;
  }

  function setTypeAndVersion(string calldata nextTypeAndVersion) external onlyOwner {
    s_typeAndVersion = nextTypeAndVersion;
  }

  function setTypeAndVersionReverts(bool shouldRevert) external onlyOwner {
    s_typeAndVersionReverts = shouldRevert;
  }

  function _currentTypeAndVersion() internal view returns (string memory) {
    return s_typeAndVersion;
  }
}
