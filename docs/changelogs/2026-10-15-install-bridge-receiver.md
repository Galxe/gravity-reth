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
H−1 retains the original Gamma state. At the start of H, before metadata
(`onBlockStart`), DKG, JWK, epoch reconfiguration and user transactions, Delta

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

The object accepts exactly those five fields. Omitting both keys disables
installation. SDK startup rejects malformed explicit inputs. Other chains
ignore them. Freeze public-network values before release.

Gamma must already have executed before the scheduled upgrade. The two Oracle runtimes must be the
historical Gamma pair. Source type 0 must be empty, with no default callback or
override for this source. The Receiver address may be prefunded but must have no
code or nonce. With Gamma code, Delta rejects existing or partial Bridge configuration. Other source types,
balances, Oracle progress and history survive the transition.

## 4. Implementation

`ChainSpec::from` and `ChainSpecBuilder` register `GravityHardfork::Delta`
from the Testnet timestamp. Startup, recovery and the crossing block read the
Bridge parameters from `genesis()`. Ordinary blocks only consult the fork
schedule. Historical Gamma keeps its original block-end behavior up to H−1.

### Activation and replay

- The live pipe applies Delta alongside Alpha before processing system transactions.
  An epoch change can return early with the installed state intact.
- Historical execution bypasses the pipe. The stage supplies the checkpoint
  header timestamp to the executor once per batch. Each block becomes the next
  parent. Live user execution skips this history hook.
- Committed RPC replay uses the same crossing in `apply_activation_changes`.
  Simulation skips it. ExEx backfill is outside this rollout.

Upgrade all four validators with matching configuration before T. The SDK checks
the three expected runtimes on recovery at or past T. Restore a valid checkpoint
or replay from before T on mismatch. There is no late installation. Subsequent
governance changes to mutable task and callback storage remain in effect.

### Failure boundary

Both Solidity setters read and write the current block state. Verify Receiver
bindings, all three runtimes, task bytes, actual block timestamp and callback
before processing transactions. Failure discards the live executor before write-back,
the uncommitted history batch or the request-local RPC state. Retry from the
parent. An executor that failed midway may contain partial writes.

Historical Gamma code and bytes stay frozen. The
[runtime README](../../crates/ethereum/evm/src/hardfork/bytecodes/oracle_task_install/README.md)
records Contracts sources, compiler settings, hashes and Receiver immutable offsets.

## 5. Focused verification commands

Run on Gravity Dev. The live epoch tests record the Receiver hash inside
`onBlockStart`. A history test uses H's first user transaction to record the
task bytes, update time and default callback, then unwinds and replays H.
Committed RPC tests check state before processing transactions.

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
