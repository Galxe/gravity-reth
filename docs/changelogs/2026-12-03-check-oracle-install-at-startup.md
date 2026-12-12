# Check Testnet Delta at startup

## 1. Background

The [Bridge hardfork](2026-10-15-install-bridge-receiver.md) installs its state only at the first block crossing the configured timestamp. A stale Receiver hash fails at that block. A database that already missed the crossing can still contain the previous Gamma runtime.

## 2. Behavior

- F1. Reject startup if `receiverCodeHash` differs from the runtime derived from `sourceId` and `trustedBridge`.
- F2. Reject recovery if an explicitly configured Testnet database has reached activation and any required runtime is missing or has an unexpected hash. The operator can restore a valid checkpoint or replay from before activation.
- B1. A valid pre-activation checkpoint can catch up through the ordinary installation path. A valid post-activation checkpoint can restart after governance changes to the task or callback.

## 3. Design

Share the frozen Receiver validation between startup and installation. Check NativeOracle, OracleTaskConfig and the Receiver, using the post-state of the recovered execution block. Subsequent blocks use only the NativeOracle version. Recovery must reject a stale Gamma checkpoint before execution can install late.

## 4. Implementation

- [x] Share the existing runtime derivation and check the configured hash.
- [x] Expose the read-only recovery check and reuse the existing account hash checks.
- [x] Cover both failures with the installer fixtures. [SDK #862](https://github.com/Galxe/gravity-sdk/pull/862) calls both checks from the node's existing startup path.

## 5. Verification

`cargo test --locked -p reth-evm-ethereum --lib oracle_task_install` covers the wrong Sender and retained hash, the pre-activation boundary, the old Gamma runtime, the installed state and a missing Receiver. SDK parser tests cover rejection through the chainspec entry point.
