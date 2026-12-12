// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

// Test stand-in cheatcode surface used without external test dependencies.
interface Vm {
  struct Log {
    bytes32[] topics;
    bytes data;
    address emitter;
  }

  function readFile(string calldata path) external view returns (string memory);
  function parseJsonString(string calldata json, string calldata key) external pure returns (string memory);
  function parseAddress(string calldata input) external pure returns (address);
  function parseBytes(string calldata input) external pure returns (bytes memory);
  function parseUint(string calldata input) external pure returns (uint256);
  function recordLogs() external;
  function getRecordedLogs() external returns (Log[] memory);
  function expectRevert() external;
  function expectRevert(bytes4 revertData) external;
  function expectRevert(bytes calldata revertData) external;
  function warp(uint256 timestamp) external;
}

// Test stand-in assertion helpers for the local harness suite.
abstract contract TestBase {
  Vm internal constant vm = Vm(address(uint160(uint256(keccak256("hevm cheat code")))));

  error AssertionFailed(string message);

  function assertTrue(bool condition, string memory message) internal pure {
    if (!condition) revert AssertionFailed(message);
  }

  function assertEq(bytes32 actual, bytes32 expected, string memory message) internal pure {
    if (actual != expected) revert AssertionFailed(message);
  }

  function assertEq(uint256 actual, uint256 expected, string memory message) internal pure {
    if (actual != expected) revert AssertionFailed(message);
  }

  function assertEq(address actual, address expected, string memory message) internal pure {
    if (actual != expected) revert AssertionFailed(message);
  }

  function assertEq(bytes memory actual, bytes memory expected, string memory message) internal pure {
    if (keccak256(actual) != keccak256(expected)) revert AssertionFailed(message);
  }

  function _string(string memory json, string memory path) internal pure returns (string memory) {
    return vm.parseJsonString(json, path);
  }

  function _uint(string memory json, string memory path) internal pure returns (uint256) {
    return vm.parseUint(_string(json, path));
  }

  function _bytes(string memory json, string memory path) internal pure returns (bytes memory) {
    return vm.parseBytes(_string(json, path));
  }

  function _bytes32(string memory json, string memory path) internal pure returns (bytes32 result) {
    bytes memory value = _bytes(json, path);
    if (value.length != 32) revert AssertionFailed("expected bytes32");
    assembly {
      result := mload(add(value, 32))
    }
  }

  function _bytes4(string memory json, string memory path) internal pure returns (bytes4 result) {
    bytes memory value = _bytes(json, path);
    if (value.length != 4) revert AssertionFailed("expected bytes4");
    assembly {
      result := mload(add(value, 32))
    }
  }

  function _address(string memory json, string memory path) internal pure returns (address) {
    return vm.parseAddress(_string(json, path));
  }
}
