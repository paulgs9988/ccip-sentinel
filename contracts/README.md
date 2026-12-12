# Local contract harness

These small MIT-licensed contracts are test stand-ins that produce the event bytes and view-call layouts needed by
CCIP Sentinel on local development chains. They are written specifically for this repository and are not Chainlink
contracts.

They model only the observable behavior needed by deterministic local scenarios. A passing harness run validates the
Sentinel pipeline against this interface; it does not validate the behavior of a live protocol or its off-chain
services.

Scenario controls are owner-only unless stated otherwise:

- add, remove, enable, or disable Router and ramp lane entries;
- enable or disable a FeeQuoter destination and replace an OnRamp's FeeQuoter;
- curse or lift a subject or the global subject, with an optional reverting `isCursed` view;
- change or revert `typeAndVersion`, and make ramp `getStaticConfig` or FeeQuoter destination views revert;
- choose 2.0 finalized, safe, or depth finality through the send's `extraArgs`;
- commit chosen 1.6 ranges, with `setCommitValidationEnabled` turned off only when a scenario is specifically about
  input that the real contract would refuse;
- choose execution success or failure through `SimReceiver`, forward a 2.0 execution through
  `SimExecuteForwarder`, and observe a cursed 1.6 report being skipped.

The harness does not model OCR transmission or signatures, Merkle proofs, token pools, price calculation, real fee
collection, CCV or executor validation, rate limits, or off-chain services. It supports one 2.0 token transfer per
message. To model a selector mismatch, deploy a second ramp with the mismatching immutable selector. These contracts
must not be used as protocol implementations or security references.
