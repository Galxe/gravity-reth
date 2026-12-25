//! Block-level Gravity execution steps.

use super::{
    epoch_block::{active_validator_index, changes_epoch, on_block_start_txn, BodyFacts},
    GravityChainReader, GravityEvm, GravityEvmFactory,
};
use crate::{
    hardfork::{alpha, common::DbHardforkState, eip_2935, gamma, testnet_post_gamma},
    RethReceiptBuilder,
};
use alloc::{format, sync::Arc};
use alloy_consensus::TxType;
use alloy_evm::{
    block::{
        BlockExecutionError, BlockExecutionResult, BlockExecutor, BlockExecutorFactory,
        ExecutableTx, GasOutput, StateDB,
    },
    eth::{
        EthBlockExecutionCtx, EthBlockExecutor, EthBlockExecutorFactory, EthEvmContext, EthTxResult,
    },
    Evm, EvmEnv, FromRecoveredTx,
};
use alloy_primitives::B256;
use alloy_sol_types::SolCall;
use reth_chainspec::{
    gravity_system_contracts::{
        getActiveValidatorsCall, NIL_PROPOSER_INDEX, TIMESTAMP_ADDR, VALIDATOR_MANAGER_ADDR,
    },
    ChainSpec, EthChainSpec, EthereumHardforks, GravityHardfork, SYSTEM_CALLER,
};
use reth_ethereum_primitives::{Receipt, TransactionSigned};
use revm::{
    context::{result::HaltReason, Block as _, BlockEnv, TxEnv},
    context_interface::result::ResultAndState,
    primitives::hardfork::SpecId,
    Database, DatabaseCommit, Inspector,
};

/// Execution context of a Gravity block.
#[derive(Debug, Clone)]
pub struct GravityBlockExecutionCtx<'a> {
    /// The Ethereum execution context.
    pub inner: EthBlockExecutionCtx<'a>,
    /// Set when the block is a committed Gravity block replayed as it was executed on chain;
    /// `None` for any other block (simulation, caller-provided block, pending block, engine
    /// payload), which gets only Ethereum's block-level steps.
    pub chain_block: Option<ChainBlock>,
}

/// A committed Gravity block, as far as its block-level execution steps need to know.
///
/// Computed when the context is built, because the executor sees no block body before
/// executing the first transaction.
#[derive(Debug, Clone, Copy)]
pub struct ChainBlock {
    pub(crate) block_hash: B256,
    pub(crate) facts: BodyFacts,
}

impl ChainBlock {
    pub(crate) const fn new(block_hash: B256, facts: BodyFacts) -> Self {
        Self { block_hash, facts }
    }
}

/// Creates [`GravityBlockExecutor`]s.
#[derive(Debug, Clone)]
pub struct GravityBlockExecutorFactory {
    inner: EthBlockExecutorFactory<RethReceiptBuilder, Arc<ChainSpec>, GravityEvmFactory>,
    reader: Arc<dyn GravityChainReader>,
}

impl GravityBlockExecutorFactory {
    pub(crate) fn new(chain_spec: Arc<ChainSpec>, reader: Arc<dyn GravityChainReader>) -> Self {
        let evm_factory = GravityEvmFactory::new(chain_spec.clone(), reader.clone());
        Self {
            inner: EthBlockExecutorFactory::new(
                RethReceiptBuilder::default(),
                chain_spec,
                evm_factory,
            ),
            reader,
        }
    }

    /// Returns the chain spec.
    pub const fn spec(&self) -> &Arc<ChainSpec> {
        self.inner.spec()
    }
}

impl BlockExecutorFactory for GravityBlockExecutorFactory {
    type EvmFactory = GravityEvmFactory;
    type TxExecutionResult = EthTxResult<HaltReason, TxType>;
    type ExecutionCtx<'a> = GravityBlockExecutionCtx<'a>;
    type Transaction = TransactionSigned;
    type Receipt = Receipt;
    type Executor<'a, DB: StateDB, I: Inspector<EthEvmContext<DB>>> =
        GravityBlockExecutor<'a, GravityEvm<DB, I>>;

    fn evm_factory(&self) -> &Self::EvmFactory {
        self.inner.evm_factory()
    }

    fn create_executor<'a, DB, I>(
        &'a self,
        evm: GravityEvm<DB, I>,
        ctx: Self::ExecutionCtx<'a>,
    ) -> Self::Executor<'a, DB, I>
    where
        DB: StateDB,
        I: Inspector<EthEvmContext<DB>>,
    {
        GravityBlockExecutor {
            inner: EthBlockExecutor::new(
                evm,
                ctx.inner,
                self.inner.spec(),
                self.inner.receipt_builder(),
            ),
            chain_block: ctx.chain_block,
            reader: self.reader.as_ref(),
            epoch_change: false,
        }
    }
}

/// Executes a Gravity block: [`EthBlockExecutor`] plus Gravity's block-level steps.
///
/// Transactions run through [`GravityEvm`], which carries the per-transaction rules. The
/// block-level steps depend on what the block is:
///
/// - **A committed chain block** ([`GravityBlockExecutionCtx::chain_block`]) gets every step the
///   pipe applied to it, including the one-shot hardfork changes: the Prague `HISTORY_STORAGE`
///   deployment, the Alpha `SYSTEM_CALLER` balance reset, the Gamma and `TestnetPostGamma`
///   migrations, and the epoch-change handling.
/// - **A set of user transactions** only gets the steps of the forks active at its timestamp: the
///   EIP-2935/EIP-4788 system calls and the Ethereum post-execution changes. It is not chain
///   history, so there is no one-shot change to reproduce.
#[derive(Debug)]
pub struct GravityBlockExecutor<'a, E> {
    inner: EthBlockExecutor<'a, E, &'a Arc<ChainSpec>, &'a RethReceiptBuilder>,
    chain_block: Option<ChainBlock>,
    reader: &'a dyn GravityChainReader,
    /// Whether the chain block changed the epoch. The pipe runs no block-level step on such a
    /// block besides the one-shot hardfork changes.
    epoch_change: bool,
}

impl<E> GravityBlockExecutor<'_, E>
where
    E: Evm<DB: StateDB, Tx = TxEnv, HaltReason = HaltReason, Spec = SpecId, BlockEnv = BlockEnv>,
{
    fn block_number(&self) -> u64 {
        self.inner.evm.block().number().saturating_to()
    }

    fn block_timestamp(&self) -> u64 {
        self.inner.evm.block().timestamp().saturating_to()
    }

    /// Applies Prague, Alpha and the Oracle activation-block changes, in the pipe's order.
    fn apply_activation_changes(&mut self) -> Result<(), BlockExecutionError> {
        let (number, timestamp) = (self.block_number(), self.block_timestamp());
        let chain_spec = self.inner.spec.as_ref();
        // Only committed block replay enters this path.
        let forks = chain_spec.gravity_hardforks();
        let gamma_fork = gamma::block_start_fork(chain_spec);
        if !(chain_spec.is_prague_active_at_timestamp(timestamp) ||
            forks.is_fork_active_at_timestamp(GravityHardfork::Alpha, timestamp) ||
            forks.is_fork_active_at_timestamp(GravityHardfork::TestnetPostGamma, timestamp) ||
            gamma_fork.active_at_timestamp(timestamp))
        {
            return Ok(())
        }

        let parent_hash = self.inner.ctx.parent_hash;
        let parent_timestamp = self
            .reader
            .header_timestamp(parent_hash)
            .map_err(BlockExecutionError::other)?
            .ok_or_else(|| {
                BlockExecutionError::msg(format!(
                    "parent header {parent_hash} of block {number} not found"
                ))
            })?;
        let mut state = DbHardforkState(self.inner.evm.db_mut());
        eip_2935::apply_state_changes_for_block(
            &mut state,
            chain_spec,
            timestamp,
            parent_timestamp,
            number,
        )?;
        alpha::apply_state_changes_for_block(
            &mut state,
            chain_spec,
            timestamp,
            parent_timestamp,
            number,
        )?;
        if gamma_fork.transitions_at_timestamp(timestamp, parent_timestamp) {
            return gamma::apply_at_block_start(&mut state, number, timestamp)
        }
        if let Some(config) =
            testnet_post_gamma::activation_config(chain_spec, timestamp, parent_timestamp)?
        {
            let evm = &mut self.inner.evm;
            let env = EvmEnv { cfg_env: evm.cfg_env().clone(), block_env: evm.block().clone() };
            testnet_post_gamma::install_bridge(
                evm.db_mut(),
                &config,
                &env,
                number,
                "rpc-committed-replay",
            )?;
        }
        Ok(())
    }

    /// Re-executes the `onBlockStart` a pre-Alpha DKG epoch-change block executed but left out
    /// of its body, rebuilt from chain state. It has no receipt and takes no transaction index.
    fn replay_omitted_on_block_start(
        &mut self,
        block_hash: B256,
    ) -> Result<(), BlockExecutionError> {
        let evm = &mut self.inner.evm;

        // Step 1: rebuild the `onBlockStart` arguments from chain state.
        let beneficiary = evm.block().beneficiary();
        let proposer_index = if beneficiary.is_zero() {
            // gravity-sdk leaves the beneficiary zero for a NIL block.
            NIL_PROPOSER_INDEX
        } else {
            // The active set only changes in `finishTransition`, so the parent state still maps
            // the proposer index to the beneficiary. The view call is not committed.
            let active_validators = evm
                .transact_system_call(
                    SYSTEM_CALLER,
                    VALIDATOR_MANAGER_ADDR,
                    getActiveValidatorsCall {}.abi_encode().into(),
                )
                .map_err(BlockExecutionError::other)?
                .result;
            active_validator_index(beneficiary, &active_validators)?
        };
        // `Timestamp.microseconds` is that contract's only state variable (slot 0), and nothing
        // after `onBlockStart` in an epoch-change block writes it.
        let written = self
            .reader
            .storage_after_block(block_hash, TIMESTAMP_ADDR, B256::ZERO)
            .map_err(BlockExecutionError::other)?
            .unwrap_or_default();
        let timestamp_micros = u64::try_from(written).map_err(|_| {
            BlockExecutionError::msg(format!("Timestamp slot 0 holds non-u64 {written}"))
        })?;

        // Step 2: execute it the way the pipe did, taking the nonce right before the body's
        // `finishTransition`, and commit it.
        let evm = &mut self.inner.evm;
        let nonce = evm
            .db_mut()
            .basic(SYSTEM_CALLER)
            .map_err(BlockExecutionError::other)?
            .map(|account| account.nonce)
            .unwrap_or_default();
        let tx = on_block_start_txn(nonce, evm.block().basefee(), proposer_index, timestamp_micros);
        let ResultAndState { state, .. } = evm
            .transact_raw(TxEnv::from_recovered_tx(&tx, SYSTEM_CALLER))
            .map_err(|err| BlockExecutionError::evm(err, *tx.hash()))?;
        evm.db_mut().commit(state);
        Ok(())
    }
}

impl<'a, E> BlockExecutor for GravityBlockExecutor<'a, E>
where
    E: Evm<DB: StateDB, Tx = TxEnv, HaltReason = HaltReason, Spec = SpecId, BlockEnv = BlockEnv>,
{
    type Transaction = TransactionSigned;
    type Receipt = Receipt;
    type Evm = E;
    type Result = EthTxResult<HaltReason, TxType>;

    fn apply_pre_execution_changes(&mut self) -> Result<(), BlockExecutionError> {
        let Some(chain_block) = self.chain_block else {
            return self.inner.apply_pre_execution_changes()
        };

        // Replaying chain history is only defined for blocks the chain committed.
        let number = self.block_number();
        let canonical = self.reader.canonical_hash(number).map_err(BlockExecutionError::other)?;
        if canonical != Some(chain_block.block_hash) {
            return Err(BlockExecutionError::msg(format!(
                "only committed blocks can be replayed: block {number} ({}) is not canonical",
                chain_block.block_hash
            )))
        }

        // Step 1: one-shot hardfork changes, before any transaction like the pipe.
        self.apply_activation_changes()?;

        // Step 2: an epoch change drops the block's user transactions, so only a block of
        // system transactions can be one; the receipts tell.
        if chain_block.facts.only_system_txs {
            let receipts = self
                .reader
                .receipts_by_block_hash(chain_block.block_hash)
                .map_err(BlockExecutionError::other)?
                .ok_or_else(|| {
                    BlockExecutionError::msg(format!(
                        "receipts of block {number} ({}) are unavailable",
                        chain_block.block_hash
                    ))
                })?;
            self.epoch_change = changes_epoch(&receipts);
        }

        // Step 3: the pipe returns before the EIP-2935/EIP-4788 system calls on an epoch change.
        if self.epoch_change {
            if chain_block.facts.is_pre_alpha_dkg_epoch_block {
                self.replay_omitted_on_block_start(chain_block.block_hash)?;
            }
            return Ok(())
        }

        // Step 4: the system calls. The pipe feeds EIP-2935 the parent's consensus block id
        // instead of its hash. The sealed header records that id only as
        // `parent_beacon_block_root`, by Gravity's header contract (see the pipe's
        // `create_block_for_executor`).
        //
        // Canonical execution runs these calls after the block's system transactions, replay
        // before them: the system transactions neither read nor write the EIP-2935 and EIP-4788
        // contracts, so the resulting state is the same.
        let parent_hash = self.inner.ctx.parent_hash;
        if let Some(parent_id) = self.inner.ctx.parent_beacon_block_root {
            self.inner.ctx.parent_hash = parent_id;
        }
        let result = self.inner.apply_pre_execution_changes();
        self.inner.ctx.parent_hash = parent_hash;
        result
    }

    fn execute_transaction_without_commit(
        &mut self,
        tx: impl ExecutableTx<Self>,
    ) -> Result<Self::Result, BlockExecutionError> {
        self.inner.execute_transaction_without_commit(tx)
    }

    fn commit_transaction(&mut self, output: Self::Result) -> GasOutput {
        self.inner.commit_transaction(output)
    }

    fn finish(self) -> Result<(Self::Evm, BlockExecutionResult<Receipt>), BlockExecutionError> {
        let (number, timestamp) = (self.block_number(), self.block_timestamp());
        let chain_spec = self.inner.spec.clone();

        if self.epoch_change {
            let inner = self.inner;
            return Ok((
                inner.evm,
                BlockExecutionResult {
                    receipts: inner.receipts,
                    requests: Default::default(),
                    gas_used: inner.cumulative_tx_gas_used,
                    blob_gas_used: inner.blob_gas_used,
                },
            ))
        }

        let is_chain_block = self.chain_block.is_some();
        let (mut evm, result) = self.inner.finish()?;
        // Only Longevity replays the original block-end Gamma migration.
        if is_chain_block && gamma::should_apply_at_block_end(chain_spec.as_ref(), timestamp) {
            gamma::apply_state_changes(&mut DbHardforkState(evm.db_mut()), number, timestamp)?;
        }
        Ok((evm, result))
    }

    fn evm_mut(&mut self) -> &mut Self::Evm {
        self.inner.evm_mut()
    }

    fn evm(&self) -> &Self::Evm {
        self.inner.evm()
    }

    fn receipts(&self) -> &[Self::Receipt] {
        self.inner.receipts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gravity::{
        test_utils::{gravity_chain_spec, MockChainReader},
        GravityEvmConfig,
    };
    use reth_evm::ConfigureEvmForRead;
    use reth_storage_api::noop::NoopProvider;

    #[test]
    fn arc_config_rebinds_auxiliary_reads_and_replay_mode() {
        let randomness = B256::repeat_byte(0x17);
        let original = Arc::new(GravityEvmConfig::new(
            gravity_chain_spec(),
            Arc::new(MockChainReader::default().with_mix_hash(1, randomness)),
        ));
        let captured = original
            .chain_block_mode()
            .with_read_provider(NoopProvider::<reth_chainspec::ChainSpec>::default());

        assert!(captured.chain_block_mode);
        assert!(!original.chain_block_mode);
        assert_eq!(captured.executor_factory.reader.mix_hash_by_number(1).unwrap(), None);
        assert_eq!(
            original.executor_factory.reader.mix_hash_by_number(1).unwrap(),
            Some(randomness)
        );
    }
}

#[cfg(test)]
mod oracle_task_install_tests {
    use super::*;
    use crate::hardfork::testnet_post_gamma::tests::{assert_installed, env, seeded_db, spec};
    use alloy_evm::EvmFactory;
    use alloy_primitives::{Address, Bytes, Log, LogData, U256};
    use alloy_sol_types::SolEvent;
    use reth_chainspec::gravity_system_contracts::{NewEpochEvent, RECONFIGURATION_ADDR};
    use reth_storage_errors::provider::ProviderResult;

    #[derive(Debug)]
    struct Reader {
        epoch: bool,
        parent: Option<u64>,
        reads: std::sync::atomic::AtomicUsize,
    }
    const HASH: B256 = B256::repeat_byte(7);
    impl GravityChainReader for Reader {
        fn mix_hash_by_number(&self, _: u64) -> ProviderResult<Option<B256>> {
            Ok(None)
        }
        fn canonical_hash(&self, _: u64) -> ProviderResult<Option<B256>> {
            Ok(Some(HASH))
        }
        fn header_timestamp(&self, _: B256) -> ProviderResult<Option<u64>> {
            assert_eq!(
                self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                0,
                "duplicate parent lookup"
            );
            Ok(self.parent)
        }
        fn receipts_by_block_hash(
            &self,
            _: B256,
        ) -> ProviderResult<Option<alloc::vec::Vec<Receipt>>> {
            let logs = if self.epoch {
                vec![Log {
                    address: RECONFIGURATION_ADDR,
                    data: LogData::new_unchecked(vec![NewEpochEvent::SIGNATURE_HASH], Bytes::new()),
                }]
            } else {
                vec![]
            };
            Ok(Some(vec![Receipt {
                tx_type: TxType::Legacy,
                success: true,
                cumulative_gas_used: 0,
                logs,
            }]))
        }
        fn storage_after_block(
            &self,
            _: B256,
            _: Address,
            _: B256,
        ) -> ProviderResult<Option<U256>> {
            Ok(None)
        }
    }

    fn ctx(chain: bool) -> GravityBlockExecutionCtx<'static> {
        GravityBlockExecutionCtx {
            inner: EthBlockExecutionCtx {
                parent_hash: B256::repeat_byte(6),
                parent_beacon_block_root: Some(B256::ZERO),
                ommers: &[],
                withdrawals: None,
                extra_data: Bytes::new(),
                tx_count_hint: Some(0),
                slot_number: None,
            },
            chain_block: chain.then_some(ChainBlock::new(
                HASH,
                BodyFacts { only_system_txs: true, is_pre_alpha_dkg_epoch_block: false },
            )),
        }
    }

    #[test]
    fn gamma_committed_replay_preserves_existing_accounts_and_storage() {
        for chain_id in [127_001, 1337] {
            assert_gamma_replay(chain_id);
        }
    }

    fn assert_gamma_replay(chain_id: u64) {
        use crate::hardfork::{gamma::*, testnet_post_gamma::tests::pre_gamma_db};
        use alloy_genesis::Genesis;

        let mut genesis = Genesis::default();
        genesis.config.chain_id = chain_id;
        genesis.config.extra_fields.insert("gammaTime".into(), serde_json::json!(100));
        // Gamma alone must pass the replay guard, including when the timestamp jumps.
        let spec = Arc::new(ChainSpec::from(genesis));
        assert!(!spec.is_prague_active_at_timestamp(103));
        assert!(!spec.gravity_hardforks().is_fork_active_at_timestamp(GravityHardfork::Alpha, 103));
        for (epoch, timestamp) in [(false, 100), (true, 103)] {
            let factory = GravityBlockExecutorFactory::new(
                spec.clone(),
                Arc::new(Reader { reads: Default::default(), epoch, parent: Some(99) }),
            );
            let mut db = pre_gamma_db();
            let contracts = [
                (NATIVE_ORACLE_ADDRESS, NATIVE_ORACLE_CALLBACK_CODE_HASH),
                (ORACLE_TASK_CONFIG_ADDRESS, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH),
            ];
            let slot = U256::from(17);
            for (address, _) in contracts {
                let mut info = db.basic(address).unwrap().unwrap();
                info.balance = U256::from(42);
                info.nonce = 7;
                db.insert_account_info(address, info);
                db.insert_account_storage(address, slot, U256::from(2746)).unwrap();
            }
            let mut block_env = env(timestamp);
            block_env.cfg_env.chain_id = chain_id;
            let evm = factory.evm_factory().create_evm(db, block_env);
            let mut executor = factory.create_executor(evm, ctx(true));
            executor.apply_pre_execution_changes().unwrap();
            assert_eq!(executor.epoch_change, epoch);
            for (address, hash) in contracts {
                let db = executor.evm_mut().db_mut();
                let info = db.basic(address).unwrap().unwrap();
                assert_eq!(info.code_hash, hash);
                assert_eq!((info.nonce, info.balance), (7, U256::from(42)));
                assert_eq!(db.storage(address, slot).unwrap(), U256::from(2746));
            }
            let (_, result) = executor.finish().unwrap();
            assert!(result.receipts.is_empty());
        }
    }

    #[test]
    fn gamma_replay_does_not_backfill_or_run_without_a_schedule() {
        use crate::hardfork::{gamma::*, testnet_post_gamma::tests::pre_gamma_db};

        for (scheduled, parent) in [(false, None), (true, Some(100)), (true, Some(101))] {
            let mut genesis = alloy_genesis::Genesis::default();
            genesis.config.chain_id = 1337;
            if scheduled {
                genesis.config.extra_fields.insert("gammaTime".into(), serde_json::json!(100));
            }
            let factory = GravityBlockExecutorFactory::new(
                Arc::new(ChainSpec::from(genesis)),
                Arc::new(Reader { reads: Default::default(), epoch: false, parent }),
            );
            let mut block_env = env(102);
            block_env.cfg_env.chain_id = 1337;
            let evm = factory.evm_factory().create_evm(pre_gamma_db(), block_env);
            let mut executor = factory.create_executor(evm, ctx(true));
            executor.apply_pre_execution_changes().unwrap();
            let (mut evm, _) = executor.finish().unwrap();
            for (address, hash) in [
                (NATIVE_ORACLE_ADDRESS, NATIVE_ORACLE_PRE_FORK_CODE_HASH),
                (ORACLE_TASK_CONFIG_ADDRESS, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
            ] {
                assert_eq!(evm.db_mut().basic(address).unwrap().unwrap().code_hash, hash);
            }
        }
    }

    #[test]
    fn longevity_replays_original_gamma_only_at_block_end() {
        use crate::hardfork::{gamma::*, testnet_post_gamma::tests::pre_gamma_db};

        let factory = GravityBlockExecutorFactory::new(
            spec(),
            Arc::new(Reader { reads: Default::default(), epoch: false, parent: Some(9) }),
        );
        let evm = factory.evm_factory().create_evm(pre_gamma_db(), env(10));
        let mut executor = factory.create_executor(evm, ctx(true));
        executor.apply_pre_execution_changes().unwrap();
        let addresses = [NATIVE_ORACLE_ADDRESS, ORACLE_TASK_CONFIG_ADDRESS];
        let db = executor.evm_mut().db_mut();
        assert_eq!(
            addresses.map(|a| db.basic(a).unwrap().unwrap().code_hash),
            [NATIVE_ORACLE_PRE_FORK_CODE_HASH, ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH]
        );
        let (mut evm, _) = executor.finish().unwrap();
        assert_eq!(
            addresses.map(|a| evm.db_mut().basic(a).unwrap().unwrap().code_hash),
            [NATIVE_ORACLE_POST_FORK_CODE_HASH, ORACLE_TASK_CONFIG_POST_FORK_CODE_HASH]
        );
    }

    #[test]
    fn oracle_task_install_rpc_committed_normal_and_epoch_start_with_testnet_post_gamma() {
        for epoch in [false, true] {
            assert_rpc_installation(epoch);
        }
    }

    fn assert_rpc_installation(epoch: bool) {
        let chain_spec = spec();
        assert!(gamma::should_apply_at_block_end(chain_spec.as_ref(), 99));
        assert!(!gamma::should_apply_at_block_end(chain_spec.as_ref(), 100));
        let factory = GravityBlockExecutorFactory::new(
            chain_spec,
            Arc::new(Reader { reads: Default::default(), epoch, parent: Some(99) }),
        );
        let evm = factory.evm_factory().create_evm(seeded_db(), env(100));
        let mut executor = factory.create_executor(evm, ctx(true));
        executor.apply_pre_execution_changes().unwrap();
        assert_installed(executor.evm_mut().db_mut(), 100);
        assert_eq!(executor.epoch_change, epoch, "exercise the actual early-return branch");
        let (mut evm, result) = executor.finish().unwrap();
        assert_installed(evm.db_mut(), 100);
        assert_eq!(result.gas_used, 0);
        assert!(result.receipts.is_empty(), "installer creates no receipt");

        let following = GravityBlockExecutorFactory::new(
            spec(),
            Arc::new(Reader { reads: Default::default(), epoch: false, parent: Some(100) }),
        );
        let next_evm = following.evm_factory().create_evm(evm.db_mut().clone(), env(101));
        let mut next_executor = following.create_executor(next_evm, ctx(true));
        next_executor.apply_pre_execution_changes().unwrap();
        let (mut next_evm, _) = next_executor.finish().unwrap();
        assert_installed(next_evm.db_mut(), 100);
    }

    #[test]
    fn oracle_task_install_rpc_preserves_prague_parent_check() {
        let factory = GravityBlockExecutorFactory::new(
            spec(),
            Arc::new(Reader { reads: Default::default(), epoch: false, parent: None }),
        );
        let evm = factory.evm_factory().create_evm(seeded_db(), env(100));
        let mut executor = factory.create_executor(evm, ctx(true));
        assert!(executor.apply_pre_execution_changes().is_err());
        assert_eq!(executor.evm_mut().db_mut().basic(SYSTEM_CALLER).unwrap(), None);
    }

    #[test]
    fn oracle_task_install_rpc_simulation_does_not_install() {
        let factory = GravityBlockExecutorFactory::new(
            spec(),
            Arc::new(Reader { reads: Default::default(), epoch: false, parent: None }),
        );
        let evm = factory.evm_factory().create_evm(seeded_db(), env(100));
        let mut executor = factory.create_executor(evm, ctx(false));
        executor.apply_pre_execution_changes().unwrap();
        let (mut evm, _) = executor.finish().unwrap();
        assert_eq!(
            evm.db_mut()
                .basic(crate::hardfork::gamma::NATIVE_ORACLE_ADDRESS)
                .unwrap()
                .unwrap()
                .code_hash,
            crate::hardfork::gamma::NATIVE_ORACLE_POST_FORK_CODE_HASH
        );
        // NativeOracle default mapping slot2 remains zero after simulation.
        use alloy_primitives::keccak256;
        use alloy_sol_types::SolValue;
        let slot = U256::from_be_bytes(keccak256((U256::ZERO, U256::from(2)).abi_encode()).0);
        assert_eq!(
            evm.db_mut().storage(crate::hardfork::gamma::NATIVE_ORACLE_ADDRESS, slot).unwrap(),
            U256::ZERO
        );
    }
}
