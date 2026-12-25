//! Oracle code observed by metadata across Gamma and `TestnetPostGamma` in the canonical pipe.

use crate::{node, BlockInput, Builder, Chain, Node, RpcClient, BLOCK_TIMEOUT};
use alloy_consensus::TxEip1559;
use alloy_primitives::{address, hex, keccak256, Address, Bytes, TxKind, B256, U256};
use alloy_sol_types::{sol, SolCall, SolError, SolEvent, SolValue};
use gravity_storage::block_view_storage::BlockViewStorage;
use reth_chainspec::{
    gravity_system_contracts::{onBlockStartCall, BLOCK_ADDR},
    LONGEVITY_TESTNET_CHAIN_ID,
};
use reth_node_builder::EngineNodeLauncher;
use reth_node_ethereum::{node::EthereumAddOns, EthereumNode};
use reth_pipe_exec_layer_ext_v2::{
    new_pipe_exec_layer_api,
    onchain_config::{jwk_oracle::recordBatchCall, types::OracleDelivered},
    ExecutionArgs,
};
use reth_provider::{providers::BlockchainProvider, BlockHashReader, HeaderProvider};
use revm::bytecode::opcode as op;
use serde_json::json;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

const TASK_CONFIG: Address = address!("00000000000000000000000000000001625f1009");
const NATIVE_ORACLE: Address = address!("00000000000000000000000000000001625f4000");
const RECEIVER: Address = address!("595475934ed7d9faa7fca28341c2ce583904a44e");
const BRIDGE: Address = address!("E82c61Ac9Ec2041b493118051afa4F18a55dC876");
const CALLBACK_RUNTIME: &[u8] = include_bytes!(
    "../../../../ethereum/evm/src/hardfork/bytecodes/oracle_task_install/NativeOracle.bin"
);

/// Test-only Blocker storage, seeded so a skipped metadata call cannot look like an absent
/// Receiver.
const OBSERVED_RECEIVER: U256 = U256::MAX;

fn probe_block_start(genesis: &mut serde_json::Value) {
    let implementation = Address::repeat_byte(0xbc);
    // Only onBlockStart records the code hashes. NOT selects isolated slots at the top of storage.
    let mut code = vec![op::PUSH0, op::CALLDATALOAD, op::PUSH1, 224, op::SHR, op::PUSH4];
    code.extend(onBlockStartCall::SELECTOR);
    code.extend([op::EQ, op::ISZERO, op::PUSH1]);
    let skip = code.len();
    code.extend([0, op::JUMPI]);
    for (slot, address) in [(0, RECEIVER), (1, NATIVE_ORACLE), (2, TASK_CONFIG)] {
        code.push(op::PUSH20);
        code.extend_from_slice(address.as_slice());
        code.extend([op::EXTCODEHASH, op::PUSH1, slot, op::NOT, op::SSTORE]);
    }
    code[skip] = u8::try_from(code.len()).unwrap();
    code.push(op::JUMPDEST);

    // EIP-1167 delegate proxy keeps Blocker's caller and storage and bubbles return/revert data.
    // Relocate its success JUMPDEST (offset 0x2b) past the probe.
    let success = u8::try_from(code.len() + 0x2b).unwrap();
    code.extend(hex!("363d3d373d3d3d363d73"));
    code.extend_from_slice(implementation.as_slice());
    code.extend(hex!("5af43d82803e903d9160"));
    code.extend([success, op::JUMPI, op::REVERT, op::JUMPDEST, op::RETURN]);

    let alloc = genesis["alloc"].as_object_mut().unwrap();
    let blocker = alloc.get_mut(&format!("{BLOCK_ADDR:#x}")).unwrap();
    let original = blocker["code"].take();
    blocker["code"] = json!(Bytes::from(code));
    blocker["storage"][format!("{OBSERVED_RECEIVER:#x}")] = json!("0x01");
    let account = json!({ "balance": "0x0", "code": original });
    assert!(alloc.insert(format!("{implementation:#x}"), account).is_none());
}

fn receiver_runtime() -> Bytes {
    // Independent fixture construction checks the installer's immutable mapping.
    let mut runtime = include_bytes!(
        "../../../../ethereum/evm/src/hardfork/bytecodes/oracle_task_install/GBridgeReceiver.bin"
    )
    .to_vec();
    for offset in [84, 832] {
        runtime[offset..offset + 32].copy_from_slice(BRIDGE.into_word().as_slice());
    }
    for offset in [153, 790] {
        runtime[offset..offset + 32].copy_from_slice(&U256::from(1).to_be_bytes::<32>());
    }
    runtime.into()
}

sol! {
    error InvalidSender(address sender, address expected);
    event CallbackFailed(uint32 indexed sourceType, uint256 indexed sourceId, uint128 nonce, address callback, bytes reason);
    event NativeMinted(address indexed recipient, uint256 amount, uint128 indexed nonce);
    function getSourceProgress(uint32 sourceType, uint256 sourceId) external view returns (uint128 latestNonce, uint128 latestPosition);
    struct OracleTask { bytes config; uint64 updatedAt; }
    struct DataRecord { uint64 recordedAt; uint256 blockNumber; bytes data; }
    function getRecord(uint32 sourceType, uint256 sourceId, uint128 nonce) external view returns (DataRecord);
    function getLatestNonce(uint32 sourceType, uint256 sourceId) external view returns (uint128);
    function getSourceTypes() external view returns (uint32[]);
    function getSourceIds(uint32 sourceType) external view returns (uint256[]);
    function getTaskCount(uint32 sourceType, uint256 sourceId) external view returns (uint256);
    function getTaskNames(uint32 sourceType, uint256 sourceId) external view returns (bytes32[]);
    function getTask(uint32 sourceType, uint256 sourceId, bytes32 taskName) external view returns (OracleTask);
    function getDefaultCallback(uint32 sourceType) external view returns (address);
    function trustedBridge() external view returns (address);
    function trustedSourceId() external view returns (uint256);
}

fn read<C: SolCall>(chain: &Chain<'_>, address: Address, call: C, number: u64) -> C::Return {
    C::abi_decode_returns(&chain.call(address, call.abi_encode().into(), number)).unwrap()
}

fn oracle_genesis(chain_id: u64) -> serde_json::Value {
    let mut genesis: serde_json::Value =
        serde_json::from_str(include_str!("mainnet_genesis.json")).unwrap();
    genesis["config"]["chainId"] = json!(chain_id);
    for fork in ["pragueTime", "alphaTime", "betaTime"] {
        genesis["config"][fork] = json!(0);
    }
    probe_block_start(&mut genesis);
    genesis
}

#[test]
fn gamma_mainnet() {
    run_gamma_case(127_001, 2);
}

#[test]
fn gamma_devnet() {
    run_gamma_case(1337, 2);
}

#[test]
fn gamma_mainnet_skips_activation_second() {
    run_gamma_case(127_001, 3);
}

#[test]
fn gamma_devnet_skips_activation_second() {
    run_gamma_case(1337, 3);
}

fn run_gamma_case(chain_id: u64, offset: u64) {
    let mut genesis = oracle_genesis(chain_id);
    let start =
        u64::from_str_radix(genesis["timestamp"].as_str().unwrap().trim_start_matches("0x"), 16)
            .unwrap();
    genesis["config"]["gammaTime"] = json!(start + 2);
    node::run_node(
        &genesis.to_string(),
        &format!("data/gamma_{chain_id}_{offset}"),
        move |builder| run_boundary(builder, start, start + offset, None),
    );
}

fn assert_metadata(chain: &Chain<'_>, number: u64, expected: [B256; 2]) {
    for (slot, hash) in [1, 2].into_iter().zip(expected) {
        assert_eq!(chain.storage(BLOCK_ADDR, !U256::from(slot), number), hash);
    }
}

const INVALID_SENDER: Address = Address::repeat_byte(0xea);

/// One receipt must account for every delivery, failure and mint in the activation block.
fn assert_mixed_batch(chain: &Chain<'_>, h: u64, recipient: Address) {
    let receipts = chain.receipts(h);
    let mut batches = receipts.iter().filter(|r| r.to == Some(NATIVE_ORACLE));
    let receipt = batches.next().unwrap();
    assert!(receipt.status());
    assert!(batches.next().is_none());
    let tx: serde_json::Value =
        chain.request("eth_getTransactionByHash", json!([receipt.transaction_hash])).unwrap();
    let input: Bytes = serde_json::from_value(tx["input"].clone()).unwrap();
    let batch = recordBatchCall::abi_decode(&input).unwrap();
    assert_eq!((batch.sourceType, batch.sourceId), (0, U256::from(1)));
    assert_eq!(batch.nonces, [2, 3, 4]);
    assert_eq!(batch.blockNumbers, [U256::from(2); 3]);
    assert_eq!(batch.payloads.len(), 3);

    let logs = receipt.inner.logs();
    let delivered: Vec<_> = logs
        .iter()
        .filter(|l| l.address() == NATIVE_ORACLE)
        .filter_map(|l| OracleDelivered::decode_log(&l.inner).ok())
        .map(|l| (l.sourceType, l.sourceId, l.nonce, l.sourcePosition, l.payloadHash))
        .collect();
    assert_eq!(
        delivered,
        [(2, 0), (3, 1), (4, 2)].map(|(nonce, i)| (
            0,
            U256::from(1),
            nonce,
            2,
            keccak256(&batch.payloads[i])
        ))
    );
    let failures: Vec<_> = logs
        .iter()
        .filter(|l| l.address() == NATIVE_ORACLE)
        .filter_map(|l| CallbackFailed::decode_log(&l.inner).ok())
        .map(|l| (l.sourceType, l.sourceId, l.nonce, l.callback, l.reason.clone()))
        .collect();
    let reason = InvalidSender { sender: INVALID_SENDER, expected: BRIDGE }.abi_encode();
    assert_eq!(failures, [(0, U256::from(1), 3, RECEIVER, Bytes::from(reason))]);
    let mints: Vec<_> = logs
        .iter()
        .filter(|l| l.address() == RECEIVER)
        .filter_map(|l| NativeMinted::decode_log(&l.inner).ok())
        .map(|l| (l.nonce, l.recipient, l.amount))
        .collect();
    assert_eq!(mints, [(2, recipient, U256::from(2)), (4, recipient, U256::from(4))]);
}

#[test]
fn oracle_task_install_canonical_pipe_epoch_boundary() {
    run_boundary_case(false, None);
}

#[test]
fn oracle_task_install_canonical_pipe_epoch_boundary_jumps_over_testnet_post_gamma() {
    run_boundary_case(true, None);
}

#[test]
fn oracle_task_install_canonical_pipe_first_user_transaction() {
    // A signed CREATE deploys the two getter results as its runtime. A later RPC replay cannot
    // change what this transaction actually observed. Both outputs start at zero.
    // Memory: selector at 28, source type 0 at 32, source id 1 at 64, results at 96 and 128.
    let mut init = vec![op::PUSH1, 1, op::PUSH1, 64, op::MSTORE];
    for (target, selector, len, out) in [
        (TASK_CONFIG, getTaskCountCall::SELECTOR, 68, 96),
        (NATIVE_ORACLE, getDefaultCallbackCall::SELECTOR, 36, 128),
    ] {
        init.push(op::PUSH4);
        init.extend(selector);
        init.extend([op::PUSH0, op::MSTORE, op::PUSH1, 32, op::PUSH1, out]);
        init.extend([op::PUSH1, len, op::PUSH1, 28, op::PUSH20]);
        init.extend_from_slice(target.as_slice());
        init.extend([op::GAS, op::STATICCALL, op::POP]);
    }
    init.extend([op::PUSH1, 64, op::PUSH1, 96, op::RETURN]);
    let tx = node::TestAccount::Alice.sign(TxEip1559 {
        gas_limit: 200_000,
        input: init.into(),
        ..node::eip1559_tx(LONGEVITY_TESTNET_CHAIN_ID, 0, TxKind::Create)
    });
    run_boundary_case(false, Some(tx));
}

fn run_boundary_case(skip_activation_second: bool, user: Option<node::SignedTx>) {
    let start = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let install_time = start + 3;
    let mut genesis = oracle_genesis(LONGEVITY_TESTNET_CHAIN_ID);
    genesis["config"]["gammaTime"] = json!(start + 1);
    genesis["config"]["oracleTaskInstallTime"] =
        json!(if skip_activation_second { install_time - 1 } else { install_time });
    genesis["config"]["oracleTaskInstall"] = json!({
        "sourceId": "0x1", "taskName": B256::repeat_byte(1),
        "taskConfig": "0x616263", "receiverCodeHash": keccak256(receiver_runtime()),
        "trustedBridge": BRIDGE,
    });
    // Keep initialized protocol contracts, but require deployment of Receiver.
    genesis["alloc"].as_object_mut().unwrap().remove(&format!("{RECEIVER:#x}"));
    genesis["alloc"][format!("{TASK_CONFIG:#x}")]["storage"] = json!({});
    let default_slot = U256::from_be_bytes(keccak256((U256::ZERO, U256::from(2)).abi_encode()).0);
    genesis["alloc"][format!("{NATIVE_ORACLE:#x}")]["storage"]
        .as_object_mut()
        .unwrap()
        .retain(|key, _| key.parse::<U256>().unwrap() != default_slot);
    genesis["alloc"]["0x00000000000000000000000000000001625f1005"]["storage"]["0x00"] =
        json!(B256::from((U256::from(1) << 136) | U256::from(1_000_000)));

    let data_dir = if let Some(tx) = &user {
        genesis["alloc"][format!("{:#x}", tx.sender)] = json!({ "balance": "0xde0b6b3a7640000" });
        "data/oracle_task_install_first_user"
    } else if skip_activation_second {
        "data/oracle_task_install_epoch_skip_activation_second"
    } else {
        "data/oracle_task_install_epoch"
    };
    node::run_node(&genesis.to_string(), data_dir, move |builder| {
        run_boundary(builder, start, install_time, user)
    });
}

async fn run_boundary(
    builder: Builder,
    start: u64,
    activation_time: u64,
    user: Option<node::SignedTx>,
) -> eyre::Result<()> {
    let handle = builder
        .with_types_and_provider::<EthereumNode, BlockchainProvider<_>>()
        .with_components(EthereumNode::gravity_components())
        .with_add_ons(EthereumAddOns::default())
        .launch_with_fn(|builder| {
            let launcher = EngineNodeLauncher::new(
                builder.task_executor().clone(),
                builder.config().datadir(),
                reth_engine_primitives::TreeConfig::default(),
            );
            builder.launch_with(launcher)
        })
        .await?;
    let spec = handle.node.chain_spec();
    let eth_api = handle.node.rpc_registry.eth_api().clone();
    let rpc = RpcClient::new(handle.node.rpc_server_handle().http_local_addr().unwrap());
    let provider = handle.node.provider;
    let genesis_header = provider.header_by_number(0)?.unwrap();
    let (args_tx, args_rx) = tokio::sync::oneshot::channel();
    let pipe = new_pipe_exec_layer_api(
        spec.clone(),
        BlockViewStorage::new(provider.clone()),
        genesis_header.clone(),
        provider.block_hash(0)?.unwrap(),
        args_rx,
        eth_api.clone(),
    );
    args_tx.send(ExecutionArgs { block_number_to_block_id: BTreeMap::new() }).unwrap();
    let mut node = Node::new(pipe, &eth_api, genesis_header.timestamp).await;
    let chain = Chain::new(&rpc, spec.chain.id());
    let original = tokio::task::block_in_place(|| {
        [NATIVE_ORACLE, TASK_CONFIG].map(|addr| keccak256(chain.code(addr, 0)))
    });
    let task_hash = keccak256(include_bytes!(
        "../../../../ethereum/evm/src/hardfork/bytecodes/gamma/OracleTaskConfig.bin"
    ));
    let upgraded = [keccak256(CALLBACK_RUNTIME), task_hash];
    if spec.chain.id() != LONGEVITY_TESTNET_CHAIN_ID {
        // Continue a legacy deposit from the same source at H and H+1.
        let mut bridge = node::BridgeDeposits::default();
        let recipient = Address::repeat_byte(0xd1);
        let rejected = Address::repeat_byte(0xd2);
        let mut legacy = None;
        // Each target block delivers one consecutive source block. H consumes nonces 2–4.
        for (nonce, timestamp, balance) in
            [(1, start + 1, 1), (4, activation_time, 7), (5, activation_time + 1, 12)]
        {
            let observation = if nonce == 4 {
                bridge.batch(&[
                    (BRIDGE, recipient, U256::from(2)),
                    (INVALID_SENDER, rejected, U256::from(3)),
                    (BRIDGE, recipient, U256::from(4)),
                ])
            } else {
                bridge.deposit(recipient, U256::from(nonce))
            };
            let block = tokio::time::timeout(
                BLOCK_TIMEOUT,
                node.produce_block(BlockInput {
                    timestamp_us: timestamp * 1_000_000,
                    extra_data: vec![observation],
                    ..Default::default()
                }),
            )
            .await
            .expect("Gamma block persistence");
            tokio::task::block_in_place(|| {
                let h = block.number;
                assert_eq!(block.timestamp, timestamp);
                assert_metadata(&chain, h, if nonce == 1 { original } else { upgraded });
                assert_eq!(chain.balance(recipient, h), U256::from(balance));
                assert_eq!(chain.balance(rejected, h), U256::ZERO);
                if nonce == 4 {
                    assert_mixed_batch(&chain, h, recipient);
                }
                if nonce > 1 {
                    let progress = read(
                        &chain,
                        NATIVE_ORACLE,
                        getSourceProgressCall { sourceType: 0, sourceId: U256::from(1) },
                        h,
                    );
                    assert_eq!(
                        (progress.latestNonce, progress.latestPosition),
                        (nonce, u128::from(h))
                    );
                }
                assert_eq!(
                    read(
                        &chain,
                        NATIVE_ORACLE,
                        getLatestNonceCall { sourceType: 0, sourceId: U256::from(1) },
                        h
                    ),
                    nonce
                );
                let record = read(
                    &chain,
                    NATIVE_ORACLE,
                    getRecordCall { sourceType: 0, sourceId: U256::from(1), nonce: 1 },
                    h,
                );
                assert!(!record.data.is_empty());
                let encoded = record.abi_encode();
                assert_eq!(legacy.get_or_insert_with(|| encoded.clone()), &encoded);
                let roots: Vec<B256> =
                    chain.request("debug_intermediateRoots", json!([block.hash])).unwrap();
                assert_eq!(roots.len(), chain.receipts(h).len());
                let committed = chain.block(h).header.state_root;
                assert_eq!(roots.last(), Some(&committed), "replay at height {h}");
            });
        }
        return Ok(())
    }

    let install_time = activation_time;
    let first = tokio::time::timeout(
        BLOCK_TIMEOUT,
        node.produce_block(BlockInput {
            timestamp_us: (start + 1) * 1_000_000,
            ..Default::default()
        }),
    )
    .await
    .expect("Gamma block persistence");
    assert!(!first.epoch_changed);
    assert!(node.dkg_in_progress(), "first block must open the actual DKG session");
    tokio::task::block_in_place(|| {
        assert_metadata(&chain, first.number, original);
        assert!(chain.code(RECEIVER, first.number).is_empty());
        assert_eq!(chain.storage(BLOCK_ADDR, OBSERVED_RECEIVER, first.number), B256::ZERO);
        let gamma_hash = keccak256(include_bytes!(
            "../../../../ethereum/evm/src/hardfork/bytecodes/gamma/NativeOracle.bin"
        ));
        assert_eq!(keccak256(chain.code(NATIVE_ORACLE, first.number)), gamma_hash);
        assert_eq!(keccak256(chain.code(TASK_CONFIG, first.number)), task_hash);
        assert!(read(&chain, TASK_CONFIG, getSourceTypesCall {}, first.number).is_empty());
        assert_eq!(
            read(&chain, NATIVE_ORACLE, getDefaultCallbackCall { sourceType: 0 }, first.number),
            Address::ZERO
        );
    });
    let mut input = BlockInput {
        timestamp_us: install_time * 1_000_000,
        may_change_epoch: user.is_none(),
        ..Default::default()
    };
    let user_hash = user.as_ref().map(node::SignedTx::hash);
    if let Some(tx) = user {
        input.transactions.push(tx.tx);
        input.senders.push(tx.sender);
    }
    let activation = tokio::time::timeout(BLOCK_TIMEOUT, node.produce_block(input))
        .await
        .expect("installation block persistence");
    assert_eq!(activation.epoch_changed, user_hash.is_none());
    assert_eq!(activation.timestamp, install_time);
    assert_eq!(activation.epoch, first.epoch + u64::from(user_hash.is_none()));
    tokio::task::block_in_place(|| {
        assert_metadata(&chain, activation.number, upgraded);
        if let Some(hash) = user_hash {
            let receipt = chain.receipt(hash).expect("first user transaction was dropped");
            assert!(receipt.status());
            assert_eq!(receipt.block_hash, Some(activation.hash));
            assert_eq!(receipt.transaction_index, Some(1), "immediately after metadata");
            let observed = chain.code(receipt.contract_address.unwrap(), activation.number);
            assert_eq!(observed, Bytes::from((U256::from(1), RECEIVER).abi_encode()));
        }
        assert_eq!(
            chain.storage(BLOCK_ADDR, OBSERVED_RECEIVER, activation.number),
            keccak256(receiver_runtime()),
            "TestnetPostGamma must be visible to onBlockStart"
        );
        assert_eq!(chain.code(RECEIVER, activation.number), receiver_runtime());
        assert_eq!(read(&chain, RECEIVER, trustedBridgeCall {}, activation.number), BRIDGE);
        assert_eq!(
            read(&chain, RECEIVER, trustedSourceIdCall {}, activation.number),
            U256::from(1)
        );
        assert_eq!(chain.code(NATIVE_ORACLE, activation.number).as_ref(), CALLBACK_RUNTIME);
        assert_eq!(read(&chain, TASK_CONFIG, getSourceTypesCall {}, activation.number), vec![0]);
        assert_eq!(
            read(&chain, TASK_CONFIG, getSourceIdsCall { sourceType: 0 }, activation.number),
            vec![U256::from(1)]
        );
        assert_eq!(
            read(
                &chain,
                TASK_CONFIG,
                getTaskNamesCall { sourceType: 0, sourceId: U256::from(1) },
                activation.number
            ),
            vec![B256::repeat_byte(1)]
        );
        let task = read(
            &chain,
            TASK_CONFIG,
            getTaskCall { sourceType: 0, sourceId: U256::from(1), taskName: B256::repeat_byte(1) },
            activation.number,
        );
        assert_eq!(task.config.as_ref(), b"abc");
        assert_eq!(task.updatedAt, install_time);
        assert_eq!(
            read(
                &chain,
                NATIVE_ORACLE,
                getDefaultCallbackCall { sourceType: 0 },
                activation.number
            ),
            RECEIVER
        );
        // Check persisted slot directly as well: RPC replay must not be able to
        // supply an installation that canonical commit omitted.
        let default = U256::from_be_bytes(keccak256((U256::ZERO, U256::from(2)).abi_encode()).0);
        assert_eq!(chain.storage(NATIVE_ORACLE, default, activation.number), RECEIVER.into_word());
        let map =
            |key: U256, root: U256| U256::from_be_bytes(keccak256((key, root).abi_encode()).0);
        let task_base = map(
            U256::from_be_bytes(B256::repeat_byte(1).0),
            map(U256::from(1), map(U256::ZERO, U256::from(1))),
        );
        assert_eq!(
            chain.storage(TASK_CONFIG, task_base + U256::from(1), activation.number),
            B256::from(U256::from(install_time))
        );
    });
    let following = tokio::time::timeout(
        BLOCK_TIMEOUT,
        node.produce_block(BlockInput {
            timestamp_us: (install_time + 1) * 1_000_000,
            ..Default::default()
        }),
    )
    .await
    .expect("post-installation normal block persistence");
    assert!(!following.epoch_changed);
    tokio::task::block_in_place(|| {
        assert_metadata(&chain, following.number, upgraded);
        assert_eq!(chain.code(RECEIVER, following.number), receiver_runtime());
        assert_eq!(chain.code(NATIVE_ORACLE, following.number).as_ref(), CALLBACK_RUNTIME);
        assert_eq!(
            read(
                &chain,
                TASK_CONFIG,
                getTaskCall {
                    sourceType: 0,
                    sourceId: U256::from(1),
                    taskName: B256::repeat_byte(1)
                },
                following.number
            )
            .updatedAt,
            install_time
        );
    });
    Ok(())
}
