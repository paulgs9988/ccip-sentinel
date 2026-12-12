// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

import { SimVersioned } from "./SimOwned.sol";

// Test stand-in for subject and global curse checks.
contract SimRMN is SimVersioned {
  error CurseViewReverted();

  bytes16 public constant GLOBAL_CURSE_SUBJECT = 0x01000000000000000000000000000001;

  mapping(bytes16 subject => bool cursed) private s_cursed;
  bool private s_isCursedReverts;

  event Cursed(bytes16[] subjects);
  event Uncursed(bytes16[] subjects);

  constructor() SimVersioned("RMN 2.0.0") { }

  function isCursed(bytes16 subject) external view returns (bool) {
    if (s_isCursedReverts) revert CurseViewReverted();
    return s_cursed[subject] || s_cursed[GLOBAL_CURSE_SUBJECT];
  }

  function isCursed() external view returns (bool) {
    if (s_isCursedReverts) revert CurseViewReverted();
    return s_cursed[GLOBAL_CURSE_SUBJECT];
  }

  function setIsCursedReverts(bool shouldRevert) external onlyOwner {
    s_isCursedReverts = shouldRevert;
  }

  function curse(bytes16 subject) public onlyOwner {
    s_cursed[subject] = true;
    bytes16[] memory subjects = new bytes16[](1);
    subjects[0] = subject;
    emit Cursed(subjects);
  }

  function liftCurse(bytes16 subject) public onlyOwner {
    s_cursed[subject] = false;
    bytes16[] memory subjects = new bytes16[](1);
    subjects[0] = subject;
    emit Uncursed(subjects);
  }

  function curseGlobally() external onlyOwner {
    curse(GLOBAL_CURSE_SUBJECT);
  }

  function liftGlobalCurse() external onlyOwner {
    liftCurse(GLOBAL_CURSE_SUBJECT);
  }
}
