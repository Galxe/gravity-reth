# TestnetPostGamma installs the Testnet Bridge

[Issue #131](https://github.com/Galxe/mono-grav/issues/131) covers the missing Bridge
on Gravity Testnet (`7771625`). The [Gamma roadmap](https://github.com/Galxe/mono-grav/issues/161)
tracks rollout. [Mainnet #145](https://github.com/Galxe/mono-grav/issues/145) will
upgrade its contracts separately, preserving existing configuration and history.

## Activation

H is the first block with `parent.timestamp < T <= block.timestamp`. H−1 retains
historical Gamma. The ordered block pipe applies TestnetPostGamma just after Alpha, before
`onBlockStart`, DKG, JWK, epoch reconfiguration and user transactions. These
operations see the installed contracts in H, including when the epoch changes.

The SDK feeds offline catch-up through the same ordered block pipe. Committed
RPC replay uses the same crossing. Simulation skips the migration. Manual sync
across TestnetPostGamma through the native Reth execution stage and ExEx backfill are
outside this rollout. From H onward Gamma's block-end hook stays inactive.

## Configuration and recovery

Upgrade all four validators with matching binaries and genesis configuration
before T. The existing `config.oracleTaskInstallTime` is an integer Unix timestamp
after genesis and `gammaTime`. The `config.oracleTaskInstall` object has five fields.

| Field | Required value |
| --- | --- |
| `sourceId` | Nonzero `0x` source ID that fits in u64 |
| `taskName` | Nonzero `0x` bytes32 |
| `taskConfig` | `0x` bytes, length 1–4096 |
| `receiverCodeHash` | Exact nonzero runtime hash including Receiver immutables |
| `trustedBridge` | Nonzero Sender address |

Omitting both installation keys disables TestnetPostGamma. Other networks ignore them.
On full node startup, `GravityExecutorBuilder::build_evm` validates the Genesis
inputs and derived Receiver hash after database initialization and before the
transaction pool and network start. It checks malformed timestamps even when
the schedule has no entry. Standalone commands such as `init` skip this check.
Only the crossing block verifies the installed runtimes. Later blocks never install
late or overwrite governance edits. Restarts use the usual database recovery path.

## Installation

1. Require the historical Gamma Oracle runtimes and an empty `getSourceIds(0)`
   across all Bridge sources. Require both `getDefaultCallback(0)` and
   `getCallback(0, sourceId)` to be zero. With an empty default, the latter
   detects a source override directly through the contract ABI.
2. Install the fixed-address Receiver on an unused account with no code or
   nonce. Preserve prefunding. Read back the trusted Sender and source ID.
3. Replace NativeOracle with the [Contracts #119](https://github.com/Galxe/gravity_chain_core_contracts/pull/119)
   runtime. Use GOVERNANCE system calls for `setTask` and `setDefaultCallback`.
   Verify the three runtimes, task bytes, actual block timestamp and default callback.
   The [runtime manifest](../../crates/ethereum/evm/src/hardfork/bytecodes/oracle_task_install/README.md)
   records contract revisions, compiler settings, hashes and immutable offsets.

These calls use the current block state. They add no body transaction, receipt,
fee debit, caller nonce increment or header gas. Discard a failed block or RPC
request and retry from the parent. Begin Bridge delivery after installation.
A reverting Receiver callback reports failure and delivery can continue.
Malformed successful returns and failures of the outer transaction can still revert.

## Verification on Gravity Dev

The pipe tests observe the Receiver from inside `onBlockStart`. The first signed
user transaction of a normal H records the task count and default callback.
Run the three cases separately because each starts a node with process-global
configuration. The node builder test checks startup rejection. The
[four-validator acceptance tools](https://github.com/Galxe/mono-grav/pull/189)
cover restart and catch-up with the original database.

```sh
cargo test --locked -p reth-chainspec oracle_task_install
cargo test --locked -p reth-evm-ethereum oracle_task_install
export RUSTFLAGS="--cfg tokio_unstable -C link-arg=-fuse-ld=lld"
cargo test --locked -p reth-node-ethereum --features tokio/taskdump --test it oracle_task_install
unset GRETH_DISABLE_PIPE_EXECUTION
for case in first_user_transaction epoch_boundary epoch_boundary_jumps_over_testnet_post_gamma; do
  cargo test --locked -p reth-pipe-exec-layer-ext-v2 --features tokio/taskdump \
    --test gravity_pipe "oracle_task_install::oracle_task_install_canonical_pipe_${case}" \
    -- --exact --test-threads=1
done
```
