//! Gamma replaces the code of two existing Oracle accounts without writing storage.
//!
//! Gravity Mainnet switches directly to the callback-safe `NativeOracle` at the start
//! of the timestamp crossing block, before protocol transactions, in both the live
//! pipe and committed replay. The parent must still have both original runtimes.
//!
//! Other chains retain the historical block-end transition to the original Gamma
//! pair. `TestnetPostGamma` later replaces `NativeOracle` and installs the Testnet Bridge.

use super::common::HardforkState;
use alloc::{format, vec::Vec};
use alloy_primitives::{address, b256, Address, Bytes, B256};
use reth_chainspec::{EthChainSpec, GravityHardfork};
use reth_evm::execute::BlockExecutionError;
use revm::{
    bytecode::Bytecode,
    state::{Account, AccountInfo, AccountStatus, EvmState},
};
use tracing::info;

pub(crate) const GAMMA_CONTRACTS_COMMIT: &str = "3bbc0b71bbccbeec89c706312fb2636723b594fa";

pub(crate) const NATIVE_ORACLE_ADDRESS: Address =
    address!("00000000000000000000000000000001625f4000");
pub(crate) const ORACLE_TASK_CONFIG_ADDRESS: Address =
    address!("00000000000000000000000000000001625f1009");

pub(crate) const NATIVE_ORACLE_PRE_FORK_CODE_HASH: B256 =
    b256!("30dd3888ce26735c0d6c5a036b48a1de668dd5506efa7588ce450f976da28255");
pub(crate) const ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH: B256 =
    b256!("74127baf705119810746598b2695ff5fa38f94bd778f0edae46799ffd3606bda");

pub(crate) const NATIVE_ORACLE_POST_FORK_CODE_HASH: B256 =
    b256!("981087ccdaa0b7843960782e99b078ccdd3820b331f86ce337d9750c5565d984");
pub(crate) const ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH: B256 =
    b256!("a21bf93e6123b0104b9ea851b8154fb342a5b576c22c71f15f851e266faa9f7f");

pub(crate) const GRAVITY_MAINNET: u64 = 127_001;
// Contracts #119, embedded from the same 174123ad build as TestnetPostGamma.
pub(crate) const NATIVE_ORACLE_CALLBACK_CODE_HASH: B256 =
    b256!("13c995f14f5add575e656480be4c734a76bf1b4500097e8258f214c65e174a74");
pub(super) const NATIVE_ORACLE_CALLBACK_RUNTIME: &[u8] =
    include_bytes!("bytecodes/oracle_task_install/NativeOracle.bin");
const NATIVE_ORACLE_RUNTIME: &[u8] = include_bytes!("bytecodes/gamma/NativeOracle.bin");
const ORACLE_TASK_CONFIG_RUNTIME: &[u8] = include_bytes!("bytecodes/gamma/OracleTaskConfig.bin");

#[derive(Clone, Copy)]
struct CodeUpgrade {
    name: &'static str,
    address: Address,
    pre_fork_hash: B256,
    post_fork_hash: B256,
    runtime: &'static [u8],
}

const UPGRADES: [CodeUpgrade; 2] = [
    CodeUpgrade {
        name: "NativeOracle",
        address: NATIVE_ORACLE_ADDRESS,
        pre_fork_hash: NATIVE_ORACLE_PRE_FORK_CODE_HASH,
        post_fork_hash: NATIVE_ORACLE_POST_FORK_CODE_HASH,
        runtime: NATIVE_ORACLE_RUNTIME,
    },
    CodeUpgrade {
        name: "OracleTaskConfig",
        address: ORACLE_TASK_CONFIG_ADDRESS,
        pre_fork_hash: ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH,
        post_fork_hash: ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH,
        runtime: ORACLE_TASK_CONFIG_RUNTIME,
    },
];

const MAINNET_UPGRADES: [CodeUpgrade; 2] = [
    CodeUpgrade {
        post_fork_hash: NATIVE_ORACLE_CALLBACK_CODE_HASH,
        runtime: NATIVE_ORACLE_CALLBACK_RUNTIME,
        ..UPGRADES[0]
    },
    UPGRADES[1],
];

/// Only the crossing block on Mainnet installs the final Oracle runtimes.
pub(crate) fn mainnet_transition(
    spec: &impl EthChainSpec,
    timestamp: u64,
    parent_timestamp: u64,
) -> bool {
    spec.chain_id() == GRAVITY_MAINNET &&
        spec.gravity_hardforks()
            .fork(GravityHardfork::Gamma)
            .transitions_at_timestamp(timestamp, parent_timestamp)
}

/// Migrate existing accounts without initializing tasks or callbacks.
pub(crate) fn apply_mainnet(
    executor: &mut (impl HardforkState + ?Sized),
    block_number: u64,
    block_timestamp: u64,
) -> Result<(), BlockExecutionError> {
    apply_upgrades(executor, block_number, block_timestamp, MAINNET_UPGRADES, false)
}

/// The historical block-end check ends when `TestnetPostGamma` replaces `NativeOracle`.
pub(crate) fn should_apply(spec: &impl EthChainSpec, timestamp: u64) -> bool {
    let forks = spec.gravity_hardforks();
    spec.chain_id() != GRAVITY_MAINNET &&
        forks.is_fork_active_at_timestamp(GravityHardfork::Gamma, timestamp) &&
        !forks.is_fork_active_at_timestamp(GravityHardfork::TestnetPostGamma, timestamp)
}

/// Apply the `Gamma` code-only migration to the current post-block state.
///
/// Both accounts must be on the exact pre-fork codehash. A fully post-fork
/// state is accepted as an idempotent replay, while missing, unknown, or
/// partially upgraded state fails closed before any migration diff is committed.
/// The caller is responsible for checking the configured activation timestamp.
pub(crate) fn apply_state_changes<Executor>(
    executor: &mut Executor,
    block_number: u64,
    block_timestamp: u64,
) -> Result<(), BlockExecutionError>
where
    Executor: HardforkState + ?Sized,
{
    apply_upgrades(executor, block_number, block_timestamp, UPGRADES, true)
}

fn apply_upgrades(
    executor: &mut (impl HardforkState + ?Sized),
    block_number: u64,
    block_timestamp: u64,
    upgrades: [CodeUpgrade; 2],
    allow_already_upgraded: bool,
) -> Result<(), BlockExecutionError> {
    let mut previous_accounts = Vec::with_capacity(upgrades.len());
    let mut pre_fork_count = 0;
    let mut post_fork_count = 0;

    for upgrade in upgrades {
        let info = executor.basic(upgrade.address)?.ok_or_else(|| {
            BlockExecutionError::msg(format!(
                "Gamma: {} account is missing at {}",
                upgrade.name, upgrade.address
            ))
        })?;

        if info.code_hash == upgrade.pre_fork_hash {
            pre_fork_count += 1;
        } else if !allow_already_upgraded {
            return Err(BlockExecutionError::msg(format!(
                "Mainnet Gamma: {} has codehash {}, expected {}",
                upgrade.name, info.code_hash, upgrade.pre_fork_hash
            )))
        } else if info.code_hash == upgrade.post_fork_hash {
            post_fork_count += 1;
        } else {
            return Err(BlockExecutionError::msg(format!(
                "Gamma: {} has unexpected codehash {}; expected pre-fork {} or post-fork {}",
                upgrade.name, info.code_hash, upgrade.pre_fork_hash, upgrade.post_fork_hash
            )))
        }
        previous_accounts.push(info);
    }

    if post_fork_count == upgrades.len() {
        return Ok(())
    }
    if pre_fork_count != upgrades.len() {
        return Err(BlockExecutionError::msg(
            "Gamma: partial oracle system-contract upgrade detected",
        ))
    }

    let mut state_diff = EvmState::default();
    for (upgrade, previous) in upgrades.into_iter().zip(previous_accounts) {
        let new_info = AccountInfo {
            code_hash: upgrade.post_fork_hash,
            code: Some(Bytecode::new_raw(Bytes::from_static(upgrade.runtime))),
            ..previous
        };

        let mut account = Account::from(new_info);
        account.status = AccountStatus::Touched;
        state_diff.insert(upgrade.address, account);
    }

    executor.apply_state_change(state_diff)?;
    info!(
        target: "reth::evm::hardfork",
        block_number,
        block_timestamp,
        task_config_commit = GAMMA_CONTRACTS_COMMIT,
        native_oracle_code_hash = ?upgrades[0].post_fork_hash,
        oracle_task_config_code_hash = ?ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH,
        "applied Gamma oracle system-contract migration"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parallel_execute::GrevmExecutor, EthEvmConfig};
    use alloy_primitives::{keccak256, U256};
    use reth_chainspec::{ChainSpec, ChainSpecBuilder, MAINNET};
    use reth_evm::{
        execute::BasicBlockExecutor,
        parallel_execute::{ParallelExecutor, WrapExecutor},
    };
    use revm::{
        database::{CacheDB, EmptyDB},
        state::AccountId,
    };
    use std::sync::Arc;

    const ACTIVATION_BLOCK: u64 = 100;
    const ACTIVATION_TIME: u64 = 1_000;

    type BasicExecutor =
        WrapExecutor<CacheDB<EmptyDB>, BasicBlockExecutor<EthEvmConfig, CacheDB<EmptyDB>>>;
    type ParallelGrevmExecutor =
        GrevmExecutor<CacheDB<EmptyDB>, EthEvmConfig, reth_chainspec::ChainSpec>;

    fn test_chainspec() -> Arc<ChainSpec> {
        Arc::new(
            ChainSpecBuilder::from(&*MAINNET)
                .shanghai_activated()
                .cancun_activated()
                .prague_activated()
                .build(),
        )
    }

    fn account(code_hash: B256, balance: u64, nonce: u64) -> AccountInfo {
        AccountInfo {
            balance: U256::from(balance),
            nonce,
            code_hash,
            code: None,
            account_id: AccountId::new(nonce as usize),
        }
    }

    fn seed_db(native_hash: B256, task_config_hash: B256) -> CacheDB<EmptyDB> {
        let mut db = CacheDB::new(EmptyDB::default());
        db.insert_account_info(NATIVE_ORACLE_ADDRESS, account(native_hash, 11, 7));
        db.insert_account_info(ORACLE_TASK_CONFIG_ADDRESS, account(task_config_hash, 22, 9));
        db
    }

    fn basic_executor(chain_spec: Arc<ChainSpec>, db: CacheDB<EmptyDB>) -> BasicExecutor {
        let evm_config = EthEvmConfig::new(chain_spec);
        WrapExecutor::new(BasicBlockExecutor::new(evm_config, db))
    }

    fn grevm_executor(chain_spec: Arc<ChainSpec>, db: CacheDB<EmptyDB>) -> ParallelGrevmExecutor {
        let evm_config = EthEvmConfig::new(chain_spec.clone());
        GrevmExecutor::new(chain_spec, &evm_config, db)
    }

    #[test]
    fn embedded_runtime_hashes_match_contract_manifest() {
        assert_eq!(keccak256(NATIVE_ORACLE_CALLBACK_RUNTIME), NATIVE_ORACLE_CALLBACK_CODE_HASH);
        assert_eq!(keccak256(NATIVE_ORACLE_RUNTIME), NATIVE_ORACLE_POST_FORK_CODE_HASH);
        assert_eq!(keccak256(ORACLE_TASK_CONFIG_RUNTIME), ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH);
    }

    #[test]
    fn mainnet_gamma_requires_both_original_runtimes_before_writing_either() {
        let spec = test_chainspec();
        for (native, tasks) in [
            (B256::ZERO, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
            (NATIVE_ORACLE_PRE_FORK_CODE_HASH, B256::ZERO),
            (NATIVE_ORACLE_CALLBACK_CODE_HASH, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
            (NATIVE_ORACLE_PRE_FORK_CODE_HASH, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH),
            (NATIVE_ORACLE_POST_FORK_CODE_HASH, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH),
            (NATIVE_ORACLE_CALLBACK_CODE_HASH, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH),
        ] {
            let mut executor = grevm_executor(spec.clone(), seed_db(native, tasks));
            assert!(apply_mainnet(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).is_err());
            assert!(executor.take_bundle().state.is_empty());
        }
        let mut db = CacheDB::new(EmptyDB::default());
        db.insert_account_info(
            NATIVE_ORACLE_ADDRESS,
            account(NATIVE_ORACLE_PRE_FORK_CODE_HASH, 11, 7),
        );
        let mut executor = grevm_executor(spec, db);
        assert!(apply_mainnet(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).is_err());
        assert!(executor.take_bundle().state.is_empty());
    }

    #[test]
    fn activation_preserves_account_fields_and_does_not_patch_storage() {
        let chain_spec = test_chainspec();
        let db = seed_db(NATIVE_ORACLE_PRE_FORK_CODE_HASH, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH);
        let mut executor = basic_executor(chain_spec, db);

        apply_state_changes(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).unwrap();
        let bundle = executor.take_bundle();

        let native = bundle.state.get(&NATIVE_ORACLE_ADDRESS).unwrap();
        let native_info = native.info.as_ref().unwrap();
        assert_eq!(native_info.balance, U256::from(11));
        assert_eq!(native_info.nonce, 7);
        assert_eq!(native_info.account_id, AccountId::new(7));
        assert_eq!(native_info.code_hash, NATIVE_ORACLE_POST_FORK_CODE_HASH);
        assert!(native.storage.is_empty());

        let task_config = bundle.state.get(&ORACLE_TASK_CONFIG_ADDRESS).unwrap();
        let task_config_info = task_config.info.as_ref().unwrap();
        assert_eq!(task_config_info.balance, U256::from(22));
        assert_eq!(task_config_info.nonce, 9);
        assert_eq!(task_config_info.account_id, AccountId::new(9));
        assert_eq!(task_config_info.code_hash, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH);
        assert!(task_config.storage.is_empty());
    }

    #[test]
    fn basic_and_grevm_helpers_apply_identical_state_diff() {
        let chain_spec = test_chainspec();
        let db = seed_db(NATIVE_ORACLE_PRE_FORK_CODE_HASH, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH);
        let mut basic = basic_executor(chain_spec.clone(), db.clone());
        let mut grevm = grevm_executor(chain_spec, db);

        apply_state_changes(&mut basic, ACTIVATION_BLOCK, ACTIVATION_TIME).unwrap();
        apply_state_changes(&mut grevm, ACTIVATION_BLOCK, ACTIVATION_TIME).unwrap();

        let basic_bundle = basic.take_bundle();
        let grevm_bundle = grevm.take_bundle();
        assert_eq!(basic_bundle.state, grevm_bundle.state);
        assert_eq!(basic_bundle.contracts, grevm_bundle.contracts);
        assert_eq!(basic_bundle.reverts, grevm_bundle.reverts);
        assert_eq!(basic_bundle.state_size, grevm_bundle.state_size);
    }

    #[test]
    fn fully_upgraded_state_is_idempotent() {
        let chain_spec = test_chainspec();
        let db = seed_db(NATIVE_ORACLE_POST_FORK_CODE_HASH, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH);
        let mut executor = basic_executor(chain_spec, db);

        apply_state_changes(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).unwrap();
        assert!(executor.take_bundle().state.is_empty());
    }

    #[test]
    fn unknown_or_partial_pre_state_fails_before_commit() {
        let chain_spec = test_chainspec();
        let cases = [
            (B256::ZERO, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
            (NATIVE_ORACLE_POST_FORK_CODE_HASH, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
        ];

        for (native_hash, task_config_hash) in cases {
            let db = seed_db(native_hash, task_config_hash);
            let mut executor = basic_executor(chain_spec.clone(), db);
            assert!(apply_state_changes(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).is_err());
            assert!(executor.take_bundle().state.is_empty());
        }
    }

    #[test]
    fn missing_account_fails_before_commit() {
        let chain_spec = test_chainspec();
        let mut db = CacheDB::new(EmptyDB::default());
        db.insert_account_info(
            NATIVE_ORACLE_ADDRESS,
            account(NATIVE_ORACLE_PRE_FORK_CODE_HASH, 11, 7),
        );
        let mut executor = basic_executor(chain_spec, db);

        assert!(apply_state_changes(&mut executor, ACTIVATION_BLOCK, ACTIVATION_TIME).is_err());
        assert!(executor.take_bundle().state.is_empty());
    }
}
