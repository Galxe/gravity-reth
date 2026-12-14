//! `TestnetPostGamma` before metadata and the first user transaction in the canonical pipe.

use crate::{node, BlockInput, Builder, Chain, Node, RpcClient, BLOCK_TIMEOUT};
use alloy_consensus::TxEip1559;
use alloy_primitives::{address, hex, keccak256, Address, Bytes, TxKind, B256, U256};
use alloy_sol_types::{sol, SolCall, SolValue};
use gravity_storage::block_view_storage::BlockViewStorage;
use reth_chainspec::gravity_system_contracts::{onBlockStartCall, BLOCK_ADDR};
use reth_node_builder::EngineNodeLauncher;
use reth_node_ethereum::{node::EthereumAddOns, EthereumNode};
use reth_pipe_exec_layer_ext_v2::{new_pipe_exec_layer_api, ExecutionArgs};
use reth_provider::{providers::BlockchainProvider, BlockHashReader, HeaderProvider};
use revm::bytecode::opcode as op;
use serde_json::json;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

const CHAIN_ID: u64 = 7_771_625;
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
    // Only onBlockStart records the Receiver code hash. PUSH0 NOT selects the isolated slot.
    let mut code = vec![op::PUSH0, op::CALLDATALOAD, op::PUSH1, 224, op::SHR, op::PUSH4];
    code.extend(onBlockStartCall::SELECTOR);
    code.extend([op::EQ, op::ISZERO, op::PUSH1]);
    let skip = code.len();
    code.extend([0, op::JUMPI, op::PUSH20]);
    code.extend_from_slice(RECEIVER.as_slice());
    code.extend([op::EXTCODEHASH, op::PUSH0, op::NOT, op::SSTORE]);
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
    struct OracleTask { bytes config; uint64 updatedAt; }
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
        ..node::eip1559_tx(CHAIN_ID, 0, TxKind::Create)
    });
    run_boundary_case(false, Some(tx));
}

fn run_boundary_case(skip_activation_second: bool, user: Option<node::SignedTx>) {
    let start = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let install_time = start + 3;
    let mut genesis: serde_json::Value =
        serde_json::from_str(include_str!("mainnet_genesis.json")).unwrap();
    genesis["config"]["chainId"] = json!(CHAIN_ID);
    for fork in ["pragueTime", "alphaTime", "betaTime"] {
        genesis["config"][fork] = json!(0);
    }
    genesis["config"]["gammaTime"] = json!(start + 1);
    genesis["config"]["oracleTaskInstallTime"] =
        json!(if skip_activation_second { install_time - 1 } else { install_time });
    genesis["config"]["oracleTaskInstall"] = json!({
        "sourceId": "0x1", "taskName": B256::repeat_byte(1),
        "taskConfig": "0x616263", "receiverCodeHash": keccak256(receiver_runtime()),
        "trustedBridge": BRIDGE,
    });
    probe_block_start(&mut genesis);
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
    install_time: u64,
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
        let chain = Chain::new(&rpc, spec.chain.id());
        assert!(chain.code(RECEIVER, first.number).is_empty());
        assert_eq!(chain.storage(BLOCK_ADDR, OBSERVED_RECEIVER, first.number), B256::ZERO);
        let gamma_hash = keccak256(include_bytes!(
            "../../../../ethereum/evm/src/hardfork/bytecodes/gamma/NativeOracle.bin"
        ));
        assert_eq!(keccak256(chain.code(NATIVE_ORACLE, first.number)), gamma_hash);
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
        let chain = Chain::new(&rpc, spec.chain.id());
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
        let chain = Chain::new(&rpc, spec.chain.id());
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
