// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimOwned } from "./SimOwned.sol";

// Test stand-in receiving application whose requested outcome drives execution state.
contract SimReceiver is SimOwned {
  error RequestedFailure();

  bool private s_shouldRevert;
  uint256 private s_revertDataLength;
  bool private s_hasRevertData;
  bytes private s_revertData;

  event MessageReceived(bytes32 indexed messageId, bytes data);

  function setShouldRevert(bool shouldRevert) external onlyOwner {
    s_shouldRevert = shouldRevert;
  }

  function setRevertDataLength(uint256 length) external onlyOwner {
    s_revertDataLength = length;
  }

  // Reverts with exactly these bytes, empty included, until cleared; takes precedence over the other settings.
  function setRevertData(bytes calldata revertData) external onlyOwner {
    s_revertData = revertData;
    s_hasRevertData = true;
  }

  function clearRevertData() external onlyOwner {
    delete s_revertData;
    s_hasRevertData = false;
  }

  function receiveMessage(bytes32 messageId, bytes calldata data) external {
    if (s_hasRevertData) {
      bytes memory chosen = s_revertData;
      assembly ("memory-safe") {
        revert(add(chosen, 32), mload(chosen))
      }
    }
    if (s_revertDataLength != 0) {
      bytes memory revertData = new bytes(s_revertDataLength);
      assembly ("memory-safe") {
        revert(add(revertData, 32), mload(revertData))
      }
    }
    if (s_shouldRevert) revert RequestedFailure();
    emit MessageReceived(messageId, data);
  }
}
