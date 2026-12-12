// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

// Test stand-in interface for forwarding a 2.0 execution from a distinct caller.
interface ISimOffRamp20Execute {
  function execute(
    bytes calldata encodedMessage,
    address[] calldata ccvs,
    bytes[] calldata verifierResults,
    uint32 gasLimitOverride
  ) external;
}

// Test stand-in caller used to separate the transaction sender from the OffRamp caller.
contract SimExecuteForwarder {
  function execute(
    address offRamp,
    bytes calldata encodedMessage,
    address[] calldata ccvs,
    bytes[] calldata verifierResults,
    uint32 gasLimitOverride
  ) external {
    ISimOffRamp20Execute(offRamp).execute(encodedMessage, ccvs, verifierResults, gasLimitOverride);
  }
}
