# Delta hardfork for the Testnet Bridge

This is the Reth implementation record for [Issue #131](https://github.com/Galxe/mono-grav/issues/131).
[Mono's upgrade and reproduction guide](https://github.com/Galxe/mono-grav/blob/codex/issue131-oracle-install-e2e/docs/changelogs/2026-10-15-oracle-install-missing-receiver.md)
owns the cross-repository plan, complete E2E results, binary provenance and rerun procedure.

## 1. Background

The target testnet needs an Oracle Task and a Receiver that is not yet deployed.
It also needs the NativeOracle callback-continuation fix from Contracts #119.
Reth installs these together at one timestamp boundary.

## 2. Behavior

On chain `7771625`, H is the first block with `parent.timestamp < T <= block.timestamp`.
Transactions in H use the preceding runtimes. At H block end, one atomic transition:

1. Installs the fixed-address `GBridgeReceiver`, with the configured Sender/source ID.
2. Replaces NativeOracle with the Contracts #119 runtime.
3. Calls `OracleTaskConfig.setTask(0, sourceId, taskName, taskConfig)`.
4. Calls `NativeOracle.setDefaultCallback(0, receiver)`.

Receiver rejection or mint failure still reverts the callback. The new NativeOracle
reports that failure and advances delivery progress; malformed successful callback
returns and outer-transaction failures can still revert. Installation itself creates
no mint, body transaction, receipt, fee debit, caller nonce increment or header-gas charge.

## 3. Configuration and state policy

Genesis `config` contains `oracleTaskInstallTime` and an `oracleTaskInstall` object:

| Field | Value |
| --- | --- |
| `oracleTaskInstallTime` | Integer Unix seconds, after genesis and `gammaTime` |
| `sourceId` | Nonzero `0x` source ID that fits in u64 |
| `taskName` | Nonzero `0x` bytes32 |
| `taskConfig` | `0x` bytes, length 1–4096 |
| `receiverCodeHash` | Exact nonzero runtime hash including Receiver immutables |
| `trustedBridge` | Nonzero Sender address |

The object accepts exactly those five fields. Both installation keys absent disables
installation; malformed explicit inputs reject execution. Other chains ignore them.
Freeze public-network values before release; test fixtures do not select them.

Gamma must already be active in the parent. The two Oracle runtimes must be the
historical Gamma pair. Source type 0 must be empty, with no default callback or
override for this source. The Receiver address may be prefunded but must have no
code or nonce. Delta rejects preinstalled or partial state. Other source types,
balances, Oracle progress and history survive the transition.

## 4. Implementation

`chainspec/src/delta.rs` parses the original keys for Reth and SDK.
`ethereum/evm/src/hardfork/delta.rs` owns the transition. Canonical execution
(including epoch changes), staged history and committed-block RPC replay supply
the real parent timestamp. RPC simulation does not install. ExEx backfill is
outside this rollout.

A block at T+3 with the old Gamma code could follow T-1 or T+1. Only the first
parent permits installation. The second means the node missed the fork.
Only H builds the installation EVM. The overlay lets both setters read earlier
writes and commits once after checking the Receiver bindings, all three runtimes,
task, actual block timestamp and callback. A failure discards all installation
writes. Subsequent blocks and recovery check the three runtimes without
reapplying Gamma or rewriting governed values. Those hashes alone cannot prove
the original contents of mutable storage. Verify H by replay when necessary.

Historical Gamma code and bytes stay frozen. The
[runtime README](../../crates/ethereum/evm/src/hardfork/bytecodes/oracle_task_install/README.md)
records Contracts sources, compiler settings, hashes and Receiver immutable offsets.

## 5. Focused verification commands

Builds and runtime tests run on Gravity Dev. Owning checks:

```sh
cargo test --locked -p reth-chainspec oracle_task_install
cargo test --locked -p reth-evm-ethereum oracle_task_install
cargo test --locked -p reth-stages oracle_task_install_staged_history
export RUSTFLAGS="--cfg tokio_unstable -C link-arg=-fuse-ld=lld"
unset GRETH_DISABLE_PIPE_EXECUTION
cargo test --locked -p reth-pipe-exec-layer-ext-v2 --features tokio/taskdump --test gravity_pipe oracle_task_install::oracle_task_install_canonical_pipe_epoch_boundary -- --exact --nocapture --test-threads=1
cargo test --locked -p reth-pipe-exec-layer-ext-v2 --features tokio/taskdump --test gravity_pipe oracle_task_install::oracle_task_install_canonical_pipe_epoch_boundary_jumps_over_delta -- --exact --nocapture --test-threads=1
```

Run canonical cases in separate processes
(or nextest): the node harness initializes process-global `GLOBAL_CONFIG` once.
Tests cover state preservation, rollback, H/H+1, epoch returns, replay and simulation
boundaries. The empty-block Grevm test covers installation hooks/accounting, not
parallel-versus-sequential transaction scheduling.

## 6. Integration

[SDK #862](https://github.com/Galxe/gravity-sdk/pull/862) pins the v1.10 Reth
implementation and retains the release revision of Gravity Aptos. The
[Gravity DEV acceptance tools](https://github.com/Galxe/mono-grav/pull/189)
cover callback continuation and installation with original-database replay.
[Roadmap #161](https://github.com/Galxe/mono-grav/issues/161) tracks public
activation. [Mainnet #145](https://github.com/Galxe/mono-grav/issues/145) upgrades
to the final corrected contracts in one step and preserves the existing Receiver,
Task, callback, nonce and history. Delta is Testnet-only.
