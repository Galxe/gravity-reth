# fix: check Testnet Oracle installation at startup

## 1. Background

The [Bridge hardfork](2026-10-15-install-bridge-receiver.md) installs its state only at the first block crossing the configured timestamp. A stale Receiver hash fails at that block. A database that already missed the crossing can still contain the previous Gamma runtime.

## 2. Behavior

- F1. Reject startup if `receiverCodeHash` differs from the runtime derived from `sourceId` and `trustedBridge`.
- F2. Reject recovery if an explicitly configured Testnet database has reached activation and either installed runtime is missing or has an unexpected hash. The operator can restore a valid checkpoint or replay from before activation.
- B1. A valid pre-activation checkpoint can catch up through the ordinary installation path. A valid post-activation checkpoint can restart after governance changes to the task or callback.

## 3. Design

Share the frozen Receiver validation between startup and installation. Validate the two installed code hashes once, using the post-state of the recovered execution block. The activation boundary, block execution rules and governance-managed settings retain their existing semantics.

## 4. Implementation

- [x] Share the existing runtime derivation and check the configured hash.
- [x] Expose the read-only recovery check and reuse the existing account hash checks.
- [x] Cover both failures with the installer fixtures. [SDK #844](https://github.com/Galxe/gravity-sdk/pull/844) calls both checks from the node's existing startup path.

## 5. Verification

`cargo test --locked -p reth-evm-ethereum --lib oracle_task_install` covers the wrong Sender and retained hash, the pre-activation boundary, the old Gamma runtime, the installed state and a missing Receiver. SDK parser tests cover rejection through the chainspec entry point.

## 6. Rollout

Use the same Reth change in the [v1.10 backport](https://github.com/Galxe/gravity-reth/pull/469) and the [mainline PR](https://github.com/Galxe/gravity-reth/pull/457). The release candidate must pin the v1.10 revision in the SDK.

## 7. Outcome

The checks read configuration and account state. They require no database schema or state changes.

## 8. Remaining verification

Use the integrated SDK candidate on Gravity Dev for an actual missed-install restart and the [existing installation acceptance run](https://github.com/Galxe/mono-grav/pull/189).
