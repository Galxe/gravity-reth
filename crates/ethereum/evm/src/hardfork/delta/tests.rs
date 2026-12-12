use super::*;
use crate::{parallel_execute::GrevmExecutor, EthEvmConfig};
use alloy_genesis::Genesis;
use alloy_sol_types::SolValue;
use reth_chainspec::ChainSpec;
use reth_evm::parallel_execute::ParallelExecutor;
use revm::{
    context::CfgEnv,
    database::{CacheDB, EmptyDB},
    primitives::hardfork::SpecId,
    state::{AccountId, EvmStorageSlot, TransactionId},
};
use std::{io, sync::Arc};

sol! {
    function getSourceTypes() external view returns (uint32[]);
    function setCallback(uint32 sourceType, uint256 sourceId, address callback) external;
    struct SourceProgress { uint128 latestNonce; uint128 latestPosition; }
    struct DataRecord { uint64 recordedAt; uint256 blockNumber; bytes data; }
    function getSourceProgress(uint32 sourceType, uint256 sourceId) external view returns (SourceProgress);
    function getRecord(uint32 sourceType, uint256 sourceId, uint128 nonce) external view returns (DataRecord);
}

const T: u64 = 100;
const BRIDGE: Address = address!("0000000000000000000000000000000000001234");
const COINBASE: Address = address!("0000000000000000000000000000000000002345");
type DB = CacheDB<EmptyDB>;

#[test]
fn oracle_task_install_runtime_matches_pr119_manifest() {
    assert_eq!(keccak256(NATIVE_ORACLE_CALLBACK_RUNTIME), NATIVE_ORACLE_CALLBACK_CODE_HASH);
    assert_ne!(NATIVE_ORACLE_CALLBACK_CODE_HASH, NATIVE_ORACLE_POST_FORK_CODE_HASH);
}

#[test]
fn oracle_task_install_startup_rejects_stale_receiver_hash() {
    let spec = spec();
    validate_startup_config(&spec).unwrap();
    let mut genesis = spec.genesis.clone();
    genesis.config.extra_fields.get_mut("oracleTaskInstall").unwrap()["trustedBridge"] =
        serde_json::json!(format!("{COINBASE:#x}"));
    let spec = ChainSpec::from(genesis);
    let error = validate_startup_config(&spec).unwrap_err().to_string();
    assert!(error.contains("receiverCodeHash mismatch"), "{error}");
}

#[test]
fn oracle_task_install_recovery_checks_runtimes_after_activation() {
    let spec = spec();
    let mut db = seeded_db();
    validate_recovered_runtime(&mut db, &spec, T - 1).unwrap();

    let error = validate_recovered_runtime(&mut db, &spec, T).unwrap_err().to_string();
    assert!(error.contains(&NATIVE_ORACLE_ADDRESS.to_string()), "{error}");

    install(&mut db, &spec, env(T), T - 1).unwrap();
    validate_recovered_runtime(&mut db, &spec, T).unwrap();

    for address in [ORACLE_TASK_CONFIG_ADDRESS, BRIDGE_RECEIVER] {
        let account = db.cache.accounts.remove(&address).unwrap();
        // Only the crossing installs. Recovery still checks all installed runtimes.
        install(&mut db, &spec, env(T + 1), T).unwrap();
        let error = validate_recovered_runtime(&mut db, &spec, T + 1).unwrap_err().to_string();
        assert!(error.contains(&address.to_string()), "{error}");
        db.cache.accounts.insert(address, account);
    }
}

fn install<DB: alloy_evm::Database + DatabaseCommit>(
    db: &mut DB,
    spec: &ChainSpec,
    env: EvmEnv,
    parent_timestamp: u64,
) -> Result<(), BlockExecutionError> {
    let timestamp = env.block_env.timestamp.saturating_to();
    if let Some(delta) = activation_config(spec, timestamp, parent_timestamp)? {
        install_bridge(db, &delta, &env, 73, "unit-test")?;
    }
    Ok(())
}

fn receiver_code() -> Bytes {
    bridge_receiver_runtime(U256::from(123), BRIDGE)
}

pub(crate) fn spec() -> Arc<ChainSpec> {
    let mut genesis = Genesis::default();
    genesis.config.chain_id = LONGEVITY_TESTNET_CHAIN_ID;
    genesis.config.extra_fields.insert("gammaTime".into(), serde_json::json!(10));
    genesis.config.extra_fields.insert("oracleTaskInstallTime".into(), serde_json::json!(T));
    genesis.config.extra_fields.insert("oracleTaskInstall".into(), serde_json::json!({
        "sourceId":"0x7b", "taskName":format!("{:#x}", B256::repeat_byte(1)),
        "taskConfig":"0x616263", "receiverCodeHash":format!("{:#x}", keccak256(receiver_code())),
        "trustedBridge":format!("{BRIDGE:#x}")
    }));
    genesis.config.shanghai_time = Some(0);
    genesis.config.cancun_time = Some(0);
    genesis.config.prague_time = Some(0);
    Arc::new(ChainSpec::from(genesis))
}

pub(crate) fn env(timestamp: u64) -> EvmEnv {
    let mut env: EvmEnv = EvmEnv {
        cfg_env: CfgEnv::new_with_spec(SpecId::PRAGUE).with_chain_id(LONGEVITY_TESTNET_CHAIN_ID),
        ..EvmEnv::default()
    };
    env.block_env.timestamp = U256::from(timestamp);
    env.block_env.beneficiary = COINBASE;
    env
}

fn insert_code(db: &mut DB, address: Address, code: Bytes) {
    db.insert_account_info(
        address,
        AccountInfo {
            code_hash: keccak256(&code),
            code: Some(Bytecode::new_raw(code)),
            nonce: 1,
            ..Default::default()
        },
    );
}

pub(crate) fn seeded_db() -> DB {
    let mut db = DB::new(EmptyDB::default());
    insert_code(
        &mut db,
        NATIVE_ORACLE_ADDRESS,
        Bytes::from_static(include_bytes!("../bytecodes/gamma/NativeOracle.bin")),
    );
    insert_code(
        &mut db,
        ORACLE_TASK_CONFIG_ADDRESS,
        Bytes::from_static(include_bytes!("../bytecodes/gamma/OracleTaskConfig.bin")),
    );
    insert_code(&mut db, GOVERNANCE, Bytes::from_static(&[0]));
    let mut governance = db.basic(GOVERNANCE).unwrap().unwrap();
    governance.nonce = 19;
    governance.balance = U256::from(444);
    db.insert_account_info(GOVERNANCE, governance);
    db.insert_account_info(
        COINBASE,
        AccountInfo { balance: U256::from(55), nonce: 7, ..Default::default() },
    );
    db
}

pub(crate) fn pre_gamma_db() -> DB {
    let mut db = seeded_db();
    for (address, hash) in [
        (NATIVE_ORACLE_ADDRESS, super::super::gamma::NATIVE_ORACLE_PRE_FORK_CODE_HASH),
        (ORACLE_TASK_CONFIG_ADDRESS, super::super::gamma::ORACLE_TASK_CONFIG_PRE_FORK_CODE_HASH),
    ] {
        let mut info = db.basic(address).unwrap().unwrap();
        // Gamma authenticates the old hash and replaces code without executing it.
        info.code_hash = hash;
        info.code = None;
        db.insert_account_info(address, info);
    }
    db
}

#[test]
fn oracle_task_install_rejects_same_block_gamma_before_any_writes() {
    let mut db = pre_gamma_db();
    let native = db.basic(NATIVE_ORACLE_ADDRESS).unwrap();
    let tasks = db.basic(ORACLE_TASK_CONFIG_ADDRESS).unwrap();
    assert!(install(&mut db, &spec(), env(T), T - 1).is_err());
    assert_eq!(db.basic(NATIVE_ORACLE_ADDRESS).unwrap(), native);
    assert_eq!(db.basic(ORACLE_TASK_CONFIG_ADDRESS).unwrap(), tasks);
}

fn bridge_task(db: &mut impl alloy_evm::Database) -> OracleTask {
    query(
        db,
        &env(T),
        ORACLE_TASK_CONFIG_ADDRESS,
        getTaskCall { sourceType: 0, sourceId: U256::from(123), taskName: B256::repeat_byte(1) },
    )
    .unwrap()
}

fn default_callback(db: &mut impl alloy_evm::Database) -> Address {
    query(db, &env(T), NATIVE_ORACLE_ADDRESS, getDefaultCallbackCall { sourceType: 0 }).unwrap()
}

fn bridge_callback(db: &mut DB) -> Address {
    let call = getCallbackCall { sourceType: 0, sourceId: U256::from(123) };
    query(db, &env(T), NATIVE_ORACLE_ADDRESS, call).unwrap()
}

fn assert_empty(db: &mut DB) {
    assert!(query(db, &env(T), ORACLE_TASK_CONFIG_ADDRESS, getSourceIdsCall { sourceType: 0 })
        .unwrap()
        .is_empty());
    assert!(default_callback(db).is_zero());
    let task = bridge_task(db);
    assert!(task.config.is_empty());
    assert_eq!(task.updatedAt, 0);
}

pub(crate) fn assert_installed(db: &mut DB, timestamp: u64) {
    assert_eq!(db.basic(BRIDGE_RECEIVER).unwrap().unwrap().code_hash, keccak256(receiver_code()));
    assert_eq!(
        db.basic(NATIVE_ORACLE_ADDRESS).unwrap().unwrap().code_hash,
        NATIVE_ORACLE_CALLBACK_CODE_HASH
    );
    let task = bridge_task(db);
    assert_eq!(task.updatedAt, timestamp);
    assert_eq!(task.config.as_ref(), b"abc");
    assert_eq!(default_callback(db), BRIDGE_RECEIVER);
    assert_eq!(bridge_callback(db), BRIDGE_RECEIVER);
}

#[test]
fn oracle_task_install_receiver_immutables_and_prefunded_account_are_preserved() {
    for offsets in [RECEIVER_BRIDGE_OFFSETS, RECEIVER_SOURCE_OFFSETS] {
        for offset in offsets {
            assert_eq!(&BRIDGE_RECEIVER_TEMPLATE[offset..offset + 32], &[0u8; 32]);
        }
    }
    let spec = spec();
    let mut db = seeded_db();
    let original = AccountInfo {
        balance: U256::from(321),
        account_id: AccountId::new(51),
        ..Default::default()
    };
    db.insert_account_info(BRIDGE_RECEIVER, original.clone());
    db.insert_account_storage(BRIDGE_RECEIVER, U256::from(8), U256::from(99)).unwrap();
    install(&mut db, &spec, env(T), T - 1).unwrap();
    assert_installed(&mut db, T);
    let receiver = db.basic(BRIDGE_RECEIVER).unwrap().unwrap();
    assert_eq!(receiver.balance, original.balance);
    assert_eq!(receiver.account_id, original.account_id);
    assert_eq!(receiver.nonce, 1);
    assert_eq!(db.storage(BRIDGE_RECEIVER, U256::from(8)).unwrap(), U256::from(99));
    let config = &delta_config(&spec).unwrap().unwrap();
    assert_eq!(query(&mut db, &env(T), BRIDGE_RECEIVER, trustedBridgeCall {}).unwrap(), BRIDGE);
    assert_eq!(
        query(&mut db, &env(T), BRIDGE_RECEIVER, trustedSourceIdCall {}).unwrap(),
        config.source_id
    );
}

#[test]
fn oracle_task_install_rejects_a_predeployed_receiver() {
    let mut db = seeded_db();
    insert_code(&mut db, BRIDGE_RECEIVER, receiver_code());
    let receiver = db.basic(BRIDGE_RECEIVER).unwrap();
    assert!(install(&mut db, &spec(), env(T), T - 1).is_err());
    assert_eq!(db.basic(BRIDGE_RECEIVER).unwrap(), receiver);
    assert_empty(&mut db);
}

#[test]
fn oracle_task_install_rejects_conflicting_receiver_nonce_or_code() {
    let spec = spec();
    let mut db = seeded_db();
    db.insert_account_info(BRIDGE_RECEIVER, AccountInfo { nonce: 1, ..Default::default() });
    let before = db.basic(BRIDGE_RECEIVER).unwrap();
    assert!(install(&mut db, &spec, env(T), T - 1).is_err());
    assert_eq!(db.basic(BRIDGE_RECEIVER).unwrap(), before);
    assert_eq!(
        db.basic(NATIVE_ORACLE_ADDRESS).unwrap().unwrap().code_hash,
        NATIVE_ORACLE_POST_FORK_CODE_HASH
    );
    assert_empty(&mut db);
    let mut db = seeded_db();
    insert_code(&mut db, BRIDGE_RECEIVER, Bytes::from_static(&[0]));
    let before = db.basic(BRIDGE_RECEIVER).unwrap();
    assert!(install(&mut db, &spec, env(T), T - 1).is_err());
    assert_eq!(db.basic(BRIDGE_RECEIVER).unwrap(), before);
    assert_empty(&mut db);
}

#[test]
fn oracle_task_install_actual_setters_discovery_and_caller_preservation() {
    let spec = spec();
    let mut db = seeded_db();
    let caller = db.basic(GOVERNANCE).unwrap();
    let coinbase = db.basic(COINBASE).unwrap();
    let mut original_native = db.basic(NATIVE_ORACLE_ADDRESS).unwrap().unwrap();
    original_native.balance = U256::from(313);
    original_native.nonce = 27;
    original_native.account_id = AccountId::new(29);
    db.insert_account_info(NATIVE_ORACLE_ADDRESS, original_native.clone());
    // Independently compute the pinned nested mappings: legacy nonce slot1,
    // record slot0 (+1 is blockNumber), and packed SourceProgress slot5.
    let nested = |root: u64| {
        let source_type = keccak256((U256::ZERO, U256::from(root)).abi_encode());
        U256::from_be_bytes(keccak256((U256::from(123), source_type).abi_encode()).0)
    };
    let record = U256::from_be_bytes(keccak256((U256::from(3), nested(0)).abi_encode()).0);
    let sentinels = [
        (nested(1), U256::from(3)),
        (record, U256::from(9)),
        (record + U256::from(1), U256::from(77)),
        (nested(5), U256::from(4) | (U256::from(88) << 128)),
    ];
    for (slot, value) in sentinels {
        db.insert_account_storage(NATIVE_ORACLE_ADDRESS, slot, value).unwrap();
    }
    // Install an unrelated JWK task/default before the bridge boundary.
    mutate(
        &mut db,
        &env(T - 10),
        ORACLE_TASK_CONFIG_ADDRESS,
        setTaskCall {
            sourceType: 1,
            sourceId: U256::from(99),
            taskName: B256::repeat_byte(9),
            config: Bytes::from_static(b"jwk"),
        },
    )
    .unwrap();
    // The unrelated callback must already have code while Receiver is absent.
    // Reuse the existing STOP contract; no JWK callback is executed here.
    mutate(
        &mut db,
        &env(T - 10),
        NATIVE_ORACLE_ADDRESS,
        setDefaultCallbackCall { sourceType: 1, callback: GOVERNANCE },
    )
    .unwrap();
    install(&mut db, &spec, env(T + 3), T - 1).unwrap();
    assert_installed(&mut db, T + 3);
    assert_eq!(
        query(&mut db, &env(T + 3), ORACLE_TASK_CONFIG_ADDRESS, getSourceTypesCall {}).unwrap(),
        vec![1, 0]
    );
    assert_eq!(db.basic(GOVERNANCE).unwrap(), caller);
    assert_eq!(db.basic(COINBASE).unwrap(), coinbase);
    let native = db.basic(NATIVE_ORACLE_ADDRESS).unwrap().unwrap();
    assert_eq!(native.code_hash, NATIVE_ORACLE_CALLBACK_CODE_HASH);
    assert_eq!(native.balance, original_native.balance);
    assert_eq!(native.nonce, original_native.nonce);
    assert_eq!(native.account_id, original_native.account_id);
    for (slot, value) in sentinels {
        assert_eq!(db.storage(NATIVE_ORACLE_ADDRESS, slot).unwrap(), value);
    }
    let progress = query(
        &mut db,
        &env(T + 3),
        NATIVE_ORACLE_ADDRESS,
        getSourceProgressCall { sourceType: 0, sourceId: U256::from(123) },
    )
    .unwrap();
    assert_eq!((progress.latestNonce, progress.latestPosition), (4, 88));
    let record = query(
        &mut db,
        &env(T + 3),
        NATIVE_ORACLE_ADDRESS,
        getRecordCall { sourceType: 0, sourceId: U256::from(123), nonce: 3 },
    )
    .unwrap();
    assert_eq!((record.recordedAt, record.blockNumber), (9, U256::from(77)));
    assert!(record.data.is_empty());
    let jwk = query(
        &mut db,
        &env(T + 3),
        ORACLE_TASK_CONFIG_ADDRESS,
        getTaskCall { sourceType: 1, sourceId: U256::from(99), taskName: B256::repeat_byte(9) },
    )
    .unwrap();
    assert_eq!(jwk.config.as_ref(), b"jwk");
    assert_eq!(jwk.updatedAt, T - 10);
    assert_eq!(
        query(
            &mut db,
            &env(T + 3),
            NATIVE_ORACLE_ADDRESS,
            getDefaultCallbackCall { sourceType: 1 }
        )
        .unwrap(),
        GOVERNANCE
    );
}

#[test]
fn oracle_task_install_keeps_later_governance_edits_on_execution_and_recovery() {
    let spec = spec();
    let config = &delta_config(&spec).unwrap().unwrap();
    let mut db = seeded_db();
    install(&mut db, &spec, env(T), T - 1).unwrap();
    mutate(
        &mut db,
        &env(T + 9),
        ORACLE_TASK_CONFIG_ADDRESS,
        setTaskCall {
            sourceType: 0,
            sourceId: config.source_id,
            taskName: config.task_name,
            config: Bytes::from_static(b"edited"),
        },
    )
    .unwrap();
    mutate(
        &mut db,
        &env(T + 9),
        NATIVE_ORACLE_ADDRESS,
        setDefaultCallbackCall { sourceType: 0, callback: GOVERNANCE },
    )
    .unwrap();
    install(&mut db, &spec, env(T + 10), T + 9).unwrap();
    validate_recovered_runtime(&mut db, &spec, T + 10).unwrap();
    let edited = bridge_task(&mut db);
    assert_eq!(edited.config.as_ref(), b"edited");
    assert_eq!(default_callback(&mut db), GOVERNANCE);
    assert_eq!(edited.updatedAt, T + 9);
}

#[test]
fn oracle_task_install_only_on_timestamp_crossing() {
    let spec = spec();
    for first in [T, T + 5] {
        let mut db = seeded_db();
        install(&mut db, &spec, env(T - 1), T - 2).unwrap();
        assert_empty(&mut db);
        assert!(db.basic(BRIDGE_RECEIVER).unwrap().is_none());

        // A missed fork must never install late, even with the old code.
        install(&mut db, &spec, env(T + 5), T).unwrap();
        assert_empty(&mut db);
        assert!(db.basic(BRIDGE_RECEIVER).unwrap().is_none());

        install(&mut db, &spec, env(first), T - 1).unwrap();
        assert_installed(&mut db, first);
        install(&mut db, &spec, env(first + 1), first).unwrap();
        assert_installed(&mut db, first);
    }
}

#[test]
fn oracle_task_install_rejects_unknown_or_premature_code() {
    let spec = spec();
    for address in [NATIVE_ORACLE_ADDRESS, ORACLE_TASK_CONFIG_ADDRESS] {
        let mut db = seeded_db();
        insert_code(&mut db, address, Bytes::from_static(&[0]));
        assert!(install(&mut db, &spec, env(T), T - 1).is_err());
        assert!(db.basic(BRIDGE_RECEIVER).unwrap().is_none());
    }
    let mut db = seeded_db();
    insert_code(&mut db, NATIVE_ORACLE_ADDRESS, Bytes::from_static(NATIVE_ORACLE_CALLBACK_RUNTIME));
    assert!(install(&mut db, &spec, env(T), T - 1).is_err());
}

#[test]
fn oracle_task_install_rejects_existing_task_or_specialized_callback() {
    let spec = spec();
    let config = &delta_config(&spec).unwrap().unwrap();
    let mut db = seeded_db();
    mutate(
        &mut db,
        &env(T - 1),
        ORACLE_TASK_CONFIG_ADDRESS,
        setTaskCall {
            sourceType: 0,
            sourceId: config.source_id,
            taskName: config.task_name,
            config: config.task_config.clone(),
        },
    )
    .unwrap();
    assert!(install(&mut db, &spec, env(T), T - 1).is_err());
    assert!(default_callback(&mut db).is_zero());
    let mut db = seeded_db();
    mutate(
        &mut db,
        &env(T - 1),
        NATIVE_ORACLE_ADDRESS,
        setCallbackCall { sourceType: 0, sourceId: config.source_id, callback: GOVERNANCE },
    )
    .unwrap();
    assert!(default_callback(&mut db).is_zero());
    assert_eq!(bridge_callback(&mut db), GOVERNANCE);
    assert!(install(&mut db, &spec, env(T + 1), T - 1).is_err());
}

#[test]
fn oracle_task_install_other_bridge_source_and_receiver_code_or_trust_reject() {
    let spec = spec();
    let mut db = seeded_db();
    mutate(
        &mut db,
        &env(T - 1),
        ORACLE_TASK_CONFIG_ADDRESS,
        setTaskCall {
            sourceType: 0,
            sourceId: U256::from(124),
            taskName: B256::repeat_byte(8),
            config: Bytes::from_static(b"other"),
        },
    )
    .unwrap();
    assert!(install(&mut db, &spec, env(T), T - 1).is_err());
    assert!(default_callback(&mut db).is_zero());
    for (key, value) in [
        ("sourceId", serde_json::json!("0x7c")),
        ("trustedBridge", serde_json::json!("0x0000000000000000000000000000000000009999")),
        ("receiverCodeHash", serde_json::json!(format!("{:#x}", B256::repeat_byte(3)))),
    ] {
        let mut genesis = spec.genesis.clone();
        genesis
            .config
            .extra_fields
            .get_mut("oracleTaskInstall")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert(key.into(), value);
        let wrong = ChainSpec::from(genesis);
        let mut db = seeded_db();
        assert!(install(&mut db, &wrong, env(T), T - 1).is_err(), "{key}");
        assert!(db.basic(BRIDGE_RECEIVER).unwrap().is_none());
        assert_empty(&mut db);
    }
}

fn empty_block(
    number: u64,
    timestamp: u64,
) -> reth_primitives_traits::RecoveredBlock<reth_ethereum_primitives::Block> {
    let block = reth_ethereum_primitives::Block {
        header: alloy_consensus::Header {
            number,
            timestamp,
            gas_limit: 30_000_000,
            parent_beacon_block_root: Some(B256::ZERO),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..Default::default()
        },
        body: Default::default(),
    };
    reth_primitives_traits::RecoveredBlock::new_unhashed(block, Vec::new())
}

#[test]
fn oracle_task_install_reads_current_grevm_cache() {
    let spec = spec();
    let config = EthEvmConfig::new(spec.clone());
    let mut executor = GrevmExecutor::new(spec.clone(), &config, seeded_db());
    let mut cached = Account::from(executor.basic(NATIVE_ORACLE_ADDRESS).unwrap().unwrap());
    cached.mark_touch();
    let default_slot = U256::from_be_bytes(keccak256((U256::ZERO, U256::from(2)).abi_encode()).0);
    cached.storage.insert(
        default_slot,
        EvmStorageSlot::new_changed(U256::ZERO, U256::from(999), TransactionId::default()),
    );
    executor
        .apply_state_change(core::iter::once((NATIVE_ORACLE_ADDRESS, cached)).collect())
        .unwrap();
    assert!(executor.apply_delta(&env(T), T - 1, 73).is_err());
    let bundle = executor.take_bundle();
    assert!(
        !bundle.state.contains_key(&ORACLE_TASK_CONFIG_ADDRESS),
        "reading prestate would incorrectly install task"
    );
    assert_eq!(
        bundle.state[&NATIVE_ORACLE_ADDRESS].storage[&default_slot].present_value,
        U256::from(999)
    );
}

#[derive(Debug)]
struct FailSecondSetter<'a> {
    inner: CacheDB<&'a DB>,
}
impl Database for FailSecondSetter<'_> {
    type Error = alloy_evm::ErasedError;
    fn basic(&mut self, address: Address) -> Result<Option<AccountInfo>, Self::Error> {
        Ok(self.inner.basic(address).unwrap())
    }
    fn code_by_hash(&mut self, hash: B256) -> Result<Bytecode, Self::Error> {
        Ok(self.inner.code_by_hash(hash).unwrap())
    }
    fn storage(&mut self, address: Address, index: U256) -> Result<U256, Self::Error> {
        let default = U256::from_be_bytes(keccak256((U256::ZERO, U256::from(2)).abi_encode()).0);
        // Fail when the new NativeOracle first touches the default slot, after setTask.
        if address == NATIVE_ORACLE_ADDRESS &&
            index == default &&
            self.inner
                .basic(address)
                .unwrap()
                .is_some_and(|a| a.code_hash == NATIVE_ORACLE_CALLBACK_CODE_HASH)
        {
            return Err(alloy_evm::ErasedError::new(io::Error::other(
                "second setter injected storage failure",
            )))
        }
        Ok(self.inner.storage(address, index).unwrap())
    }
    fn block_hash(&mut self, number: u64) -> Result<B256, Self::Error> {
        Ok(self.inner.block_hash(number).unwrap())
    }
}
impl DatabaseCommit for FailSecondSetter<'_> {
    fn commit(&mut self, changes: EvmState) {
        self.inner.commit(changes);
    }
}

#[test]
fn oracle_task_install_discards_failed_block_and_replays_from_parent() {
    let spec = spec();
    let mut parent = seeded_db();
    let mut block = FailSecondSetter { inner: CacheDB::new(&parent) };
    let error = install(&mut block, &spec, env(T), T - 1).unwrap_err();
    assert!(error.to_string().contains("second setter injected"), "{error}");
    let config = &delta_config(&spec).unwrap().unwrap();
    assert_eq!(bridge_task(&mut block.inner).config, config.task_config);
    assert_eq!(default_callback(&mut block.inner), Address::ZERO);
    drop(block);

    assert_empty(&mut parent);
    assert!(parent.basic(BRIDGE_RECEIVER).unwrap().is_none());
    install(&mut parent, &spec, env(T), T - 1).unwrap();
    assert_installed(&mut parent, T);
}

#[test]
fn oracle_task_install_grevm_empty_block_boundary() {
    let spec = spec();
    let config = EthEvmConfig::new(spec.clone());
    let mut executor = GrevmExecutor::new(spec.clone(), &config, seeded_db());
    executor.apply_delta(&env(T), T - 1, 73).unwrap();
    let installed = executor.execute(&empty_block(73, T)).unwrap();
    let result = installed.result;
    assert!(result.receipts.is_empty());
    assert_eq!(result.gas_used, 0);
    assert_eq!(result.blob_gas_used, 0);
    let subsequent = executor.execute(&empty_block(74, T + 1)).unwrap();
    assert!(!subsequent.state.state.contains_key(&BRIDGE_RECEIVER));
    let state = installed.state.state;
    assert!(state.contains_key(&ORACLE_TASK_CONFIG_ADDRESS));
    assert!(state.contains_key(&NATIVE_ORACLE_ADDRESS));
    assert_eq!(
        state[&BRIDGE_RECEIVER].info.as_ref().unwrap().code_hash,
        keccak256(receiver_code())
    );
    assert_eq!(state[&BRIDGE_RECEIVER].info.as_ref().unwrap().nonce, 1);
    assert_eq!(
        state[&NATIVE_ORACLE_ADDRESS].info.as_ref().unwrap().code_hash,
        NATIVE_ORACLE_CALLBACK_CODE_HASH
    );
}
