//! Blockchain Event Source
//!
//! Monitors cross-chain events from EVM chains, specifically GravityPortal.MessageSent.

use crate::{
    data_source::{source_types, OracleData, OracleDataSource},
    eth_client::EthHttpCli,
};
use alloy_primitives::{Address, Bytes, U256};
use alloy_rpc_types::{Filter, Log as RpcLog};
use alloy_sol_macro::sol;
use alloy_sol_types::SolEvent;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::sync::Mutex;
use tracing::{debug, info};

// GravityPortal.MessageSent event signature
sol! {
    /// MessageSent(uint128 indexed nonce, uint256 indexed blockNumber, bytes payload)
    event MessageSent(uint128 indexed nonce, uint256 indexed blockNumber, bytes payload);
}

fn decode_message_sent(log: &RpcLog) -> Result<(u128, U256, Bytes)> {
    let event = MessageSent::decode_log(&log.inner)
        .map_err(|error| anyhow!("Failed to decode MessageSent event: {error}"))?;
    let event = event.data;
    Ok((event.nonce, event.blockNumber, event.payload))
}

/// Represents the state of the last successfully processed event
///
/// This struct bundles the nonce and block number together to ensure
/// atomic updates and consistent state for persistence and recovery.
#[derive(Debug, Clone, Copy, Default)]
pub struct LastProcessedEvent {
    /// The nonce of the last processed event (0 means no event processed yet)
    pub nonce: u128,
    /// The block number where this event was emitted
    pub block: u64,
}

impl LastProcessedEvent {
    /// Create a new `LastProcessedEvent`.
    pub const fn new(nonce: u128, block: u64) -> Self {
        Self { nonce, block }
    }

    /// Check if any event has been processed
    pub const fn is_initialized(&self) -> bool {
        self.nonce > 0
    }
}

fn canonicalize_events(mut events: Vec<OracleData>, last_nonce: u128) -> Result<Vec<OracleData>> {
    events.sort_by_key(|event| event.nonce);

    let mut expected = last_nonce;
    for event in &events {
        expected =
            expected.checked_add(1).ok_or_else(|| anyhow!("Blockchain event nonce overflow"))?;
        if event.nonce != expected {
            return Err(anyhow!(
                "Non-sequential MessageSent events: expected nonce {}, got {}",
                expected,
                event.nonce
            ));
        }
    }

    Ok(events)
}

/// Blockchain event source for monitoring GravityPortal.MessageSent events
///
/// This is the primary data source for cross-chain message bridging.
/// Tracks `last_processed` to ensure exactly-once consumption semantics.
///
/// DESIGN: All RPC calls (`eth_getLogs`, `eth_getBlockReceipts`) use the
/// same `rpc_client` endpoint. This is an acknowledged architectural limitation — a
/// fully compromised RPC could forge mutually consistent responses. The current threat
/// model assumes the RPC endpoint is trusted. Multi-endpoint or Merkle-proof
/// verification may be added in the future if the threat model changes.
#[derive(Debug)]
pub struct BlockchainEventSource {
    /// Chain ID (sourceId in Oracle terms)
    chain_id: u64,

    /// Ethereum RPC client
    rpc_client: Arc<EthHttpCli>,

    /// `GravityPortal` contract address
    portal_address: Address,

    /// Current block cursor for polling
    cursor: AtomicU64,

    /// Confirmed block to include once on resume. A nonce can be in the middle of a block.
    resume_block: AtomicU64,

    /// Last event we returned to caller (for exactly-once tracking and persistence)
    last_processed: Mutex<LastProcessedEvent>,
}

impl BlockchainEventSource {
    /// Maximum blocks to poll in one request
    const MAX_BLOCKS_PER_POLL: u64 = 100;

    /// Create with a known cursor position (for fast restart from persisted state)
    ///
    /// Skips discovery and uses the provided cursor directly.
    pub async fn new_with_cursor(
        chain_id: u64,
        rpc_url: &str,
        portal_address: Address,
        cursor: u64,
        latest_onchain_nonce: u128,
    ) -> Result<Self> {
        let latest_position = if latest_onchain_nonce > 0 { cursor } else { 0 };
        Self::new_with_progress(
            chain_id,
            rpc_url,
            portal_address,
            cursor,
            latest_onchain_nonce,
            latest_position,
        )
        .await
    }

    /// Create with separate local scan and confirmed source positions.
    pub async fn new_with_progress(
        chain_id: u64,
        rpc_url: &str,
        portal_address: Address,
        cursor: u64,
        latest_onchain_nonce: u128,
        latest_position: u64,
    ) -> Result<Self> {
        let rpc_client = Arc::new(EthHttpCli::new(rpc_url)?);

        info!(
            target: "blockchain_source",
            chain_id = chain_id,
            portal_address = ?portal_address,
            cursor = cursor,
            latest_onchain_nonce = latest_onchain_nonce,
            latest_position,
            "Created BlockchainEventSource with persisted cursor (fast restart)"
        );

        Ok(Self {
            chain_id,
            rpc_client,
            portal_address,
            cursor: AtomicU64::new(cursor),
            resume_block: AtomicU64::new(if latest_onchain_nonce > 0 {
                latest_position
            } else {
                0
            }),
            last_processed: Mutex::new(LastProcessedEvent::new(
                latest_onchain_nonce,
                latest_position,
            )),
        })
    }

    /// Create from config (legacy)
    pub async fn from_config(source_id: U256, config: &[u8]) -> Result<Self> {
        use alloy_sol_types::SolValue;

        let decoded: (String, Address, u64) = <(String, Address, u64)>::abi_decode(config)
            .map_err(|e| anyhow!("Failed to decode config: {}", e))?;

        let (rpc_url, portal_address, start_block) = decoded;
        let chain_id = source_id.try_into().map_err(|_| anyhow!("Chain ID too large"))?;

        Self::new_with_cursor(chain_id, &rpc_url, portal_address, start_block, 0).await
    }

    /// Get the current block cursor position
    pub fn cursor(&self) -> u64 {
        self.cursor.load(Ordering::Relaxed)
    }

    /// Get the last processed event state
    pub async fn last_processed(&self) -> LastProcessedEvent {
        *self.last_processed.lock().await
    }

    /// Get the last nonce we returned (for exactly-once tracking)
    pub async fn last_nonce(&self) -> Option<u128> {
        let state = self.last_processed.lock().await;
        state.is_initialized().then_some(state.nonce)
    }

    /// Set the last processed event (used when initializing from on-chain state)
    pub async fn set_last_processed(&self, nonce: u128, block: u64) {
        *self.last_processed.lock().await = LastProcessedEvent::new(nonce, block);
        self.resume_block.store(if nonce > 0 { block } else { 0 }, Ordering::Relaxed);
    }

    /// Fast-forward both cursor and `last_processed` state
    ///
    /// Use this when reconciling with on-chain state that is ahead of local state.
    /// Sets both the scanning cursor and the last processed event atomically.
    pub async fn fast_forward(&self, nonce: u128, block: u64) {
        self.set_last_processed(nonce, block).await;
        self.set_cursor(block);
    }

    /// Reconcile confirmed progress without rewinding an already advanced scan cursor.
    pub async fn reconcile_progress(&self, nonce: u128, position: u64) {
        self.set_last_processed(nonce, position).await;
        if position > 0 {
            self.cursor.fetch_max(position, Ordering::Relaxed);
        }
    }

    /// Get the block number where last event was emitted
    pub async fn last_nonce_block(&self) -> Option<u64> {
        let state = self.last_processed.lock().await;
        state.is_initialized().then_some(state.block)
    }

    /// Get the chain ID
    pub const fn chain_id(&self) -> u64 {
        self.chain_id
    }

    /// Set the cursor position (used for onchain state reconciliation)
    pub fn set_cursor(&self, block: u64) {
        self.cursor.store(block, Ordering::Relaxed);
    }

    fn poll_range(&self, finalized_block: u64) -> Option<(u64, u64)> {
        let from = match self.resume_block.load(Ordering::Relaxed) {
            0 => self.cursor().checked_add(1)?,
            block => block,
        };
        let to = from.saturating_add(Self::MAX_BLOCKS_PER_POLL - 1).min(finalized_block);
        (from <= to).then_some((from, to))
    }
}

#[async_trait]
impl OracleDataSource for BlockchainEventSource {
    fn source_type(&self) -> u32 {
        source_types::BLOCKCHAIN
    }

    fn source_id(&self) -> U256 {
        U256::from(self.chain_id)
    }

    async fn poll(&self) -> Result<Vec<OracleData>> {
        let finalized_block = self.rpc_client.get_finalized_block_number().await?;
        let Some((from_block, to_block)) = self.poll_range(finalized_block) else {
            return Ok(vec![]);
        };

        let filter = Filter::new()
            .address(self.portal_address)
            .event_signature(MessageSent::SIGNATURE_HASH)
            .from_block(from_block)
            .to_block(to_block);

        debug!(
            target: "blockchain_source",
            chain_id = self.chain_id,
            from_block,
            to_block = to_block,
            "Polling for MessageSent events"
        );

        let logs = self.rpc_client.get_logs(&filter).await?;
        self.process_logs(logs, to_block).await
    }
}

impl BlockchainEventSource {
    async fn process_logs(&self, logs: Vec<RpcLog>, to_block: u64) -> Result<Vec<OracleData>> {
        let mut results = Vec::with_capacity(logs.len());

        // Filter events strictly greater than last processed nonce
        let last_nonce = self.last_processed.lock().await.nonce;

        for log in logs {
            // The RPC filter already selects this event signature. Treat a malformed
            // matching log as an error so the scan cursor cannot advance past it.
            let (nonce, block_number, raw_payload) = decode_message_sent(&log)?;
            let source_position: u64 = block_number
                .try_into()
                .map_err(|_| anyhow!("MessageSent block number exceeds u64"))?;

            // Strictly monotonic check: ignore events we've already processed
            if nonce <= last_nonce {
                continue;
            }

            // ABI encode (nonce, raw_payload) together
            // This preserves the nonce when passing through JWKStruct
            // Format: abi.encode(uint128 nonce, bytes payload)
            // Now raw_payload is the actual PortalMessage (sender || messageNonce || message)
            let encoded_payload =
                alloy_sol_types::SolValue::abi_encode(&(nonce, block_number, raw_payload.as_ref()));

            debug!(
                target: "blockchain_source",
                chain_id = self.chain_id,
                nonce = nonce,
                raw_payload_len = raw_payload.len(),
                encoded_payload_len = encoded_payload.len(),
                "Found new MessageSent event - decoded and re-encoded"
            );

            results.push(OracleData {
                nonce,
                source_position,
                payload: Bytes::from(encoded_payload),
            });
        }

        let results = canonicalize_events(results, last_nonce)?;

        // Keep a later empty scan if the confirmed block was complete. If we recovered
        // more events, continue from this range so we can check the intervening blocks.
        if let Some(last) = results.last() {
            *self.last_processed.lock().await =
                LastProcessedEvent::new(last.nonce, last.source_position);
            self.set_cursor(to_block);
        } else {
            self.cursor.fetch_max(to_block, Ordering::Relaxed);
        }
        self.resume_block.store(0, Ordering::Relaxed);

        let current_last_nonce = self.last_nonce().await;
        info!(
            target: "blockchain_source",
            chain_id = self.chain_id,
            events_found = results.len(),
            new_cursor = self.cursor(),
            last_nonce = ?current_last_nonce,
            "Poll completed"
        );

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_source::OracleDataSource;
    use alloy_primitives::hex;

    // =========================================================================
    // Fixed Anvil Deployment Addresses
    // =========================================================================
    // When deploying on a fresh Anvil with account 0 (0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266),
    // contracts are deployed deterministically based on nonce:
    //   - Nonce 0: MockGToken     -> 0x5FbDB2315678afecb367f032d93F642f64180aa3
    //   - Nonce 1: GravityPortal  -> 0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512
    //   - Nonce 2: GBridgeSender  -> 0x9fE46736679d2D9a65F0992F2272dE9f3c7fa6e0
    //
    // To run this test:
    //   1. cd gravity_chain_core_contracts
    //   2. ./scripts/start_anvil.sh   # Deploy contracts
    //   3. ./scripts/bridge_test.sh   # Generate MessageSent event
    //   4. cargo test --package reth-pipe-exec-layer-relayer test_poll_anvil_events -- --ignored
    //      --nocapture
    // =========================================================================

    /// `GravityPortal` address on local Anvil (deterministic, nonce 1)
    const ANVIL_PORTAL_ADDRESS: &str = "0x0f761B1B3c1aC9232C9015A7276692560aD6a05F";

    /// `GBridgeSender` address on local Anvil (deterministic, nonce 2)
    const _ANVIL_SENDER_ADDRESS: &str = "0x3fc870008B1cc26f3614F14a726F8077227CA2c3";

    /// Anvil RPC URL
    const ANVIL_RPC_URL: &str = "https://sepolia.drpc.org";

    /// Local Anvil chain ID
    const ANVIL_CHAIN_ID: u64 = 10201262;

    /// `PortalMessage` format decoder for relayer output
    ///
    /// Relayer output format:
    /// abi.encode(uint128 nonce, uint256 sourcePosition, bytes `raw_portal_message`)
    /// Where `raw_portal_message` is: sender (20 bytes) || messageNonce (16 bytes) || message
    ///
    /// ABI encoding structure:
    /// - bytes 0-31:   nonce (uint128, right-aligned)
    /// - bytes 32-63:  source position
    /// - bytes 64-95:  offset to bytes data
    /// - bytes 96-127: length of bytes data
    /// - bytes 128+:   raw `PortalMessage` data
    fn decode_portal_message(payload: &[u8]) -> Option<(Address, u128, Vec<u8>)> {
        // Minimum: tuple offset (32) + nonce (32) + bytes offset (32) + length (32) + min data (36)
        // = 164
        if payload.len() < 164 {
            return None;
        }

        // Extract the raw PortalMessage from the canonical relayer wrapper.
        // Length is at bytes 96-127 (right-aligned)
        let length = u64::from_be_bytes(payload[120..128].try_into().ok()?) as usize;

        // PortalMessage data starts at byte 128
        if payload.len() < 128 + length {
            return None;
        }

        let portal_message = &payload[128..128 + length];

        // Now parse PortalMessage: sender (20) || messageNonce (16) || message
        if portal_message.len() < 36 {
            return None;
        }

        let sender = Address::from_slice(&portal_message[0..20]);
        let message_nonce = u128::from_be_bytes(portal_message[20..36].try_into().ok()?);
        let message = portal_message[36..].to_vec();

        Some((sender, message_nonce, message))
    }

    /// Decode bridge message: abi.encode(amount, recipient)
    fn decode_bridge_message(message: &[u8]) -> Option<(U256, Address)> {
        if message.len() < 64 {
            return None;
        }

        let amount = U256::from_be_slice(&message[0..32]);
        let recipient = Address::from_slice(&message[44..64]);

        Some((amount, recipient))
    }

    fn oracle_data(nonce: u128, source_position: u64) -> OracleData {
        OracleData { nonce, source_position, payload: Bytes::new() }
    }

    fn message(nonce: u128, block: u64) -> RpcLog {
        let event = MessageSent { nonce, blockNumber: U256::from(block), payload: Bytes::new() };
        let log = alloy_primitives::Log::new_from_event_unchecked(Address::ZERO, event);
        RpcLog { inner: MessageSent::encode_log(&log), ..Default::default() }
    }

    async fn restored(cursor: u64, nonce: u128, position: u64) -> BlockchainEventSource {
        BlockchainEventSource::new_with_progress(
            1,
            "http://127.0.0.1",
            Address::ZERO,
            cursor,
            nonce,
            position,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn resume_partial_block_even_without_a_later_finalized_block() {
        let source = restored(100, 1, 100).await;
        assert_eq!(source.poll_range(99), None);
        assert_eq!(source.poll_range(100), Some((100, 100)));

        // A gap must leave the same block available for retry.
        assert!(source.process_logs(vec![message(3, 100)], 100).await.is_err());
        assert_eq!(source.poll_range(100), Some((100, 100)));
        let logs = vec![message(1, 100), message(2, 100), message(3, 100)];
        let events = source.process_logs(logs, 100).await.unwrap();
        assert_eq!(events.iter().map(|e| e.nonce).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(source.last_nonce().await, Some(3));
        assert_eq!(source.poll_range(100), None);
        assert_eq!(source.poll_range(101), Some((101, 101)));
    }

    #[tokio::test]
    async fn resume_complete_block_keeps_a_later_empty_scan_cursor() {
        let source = restored(500, 3, 100).await;
        assert_eq!(source.poll_range(501), Some((100, 199)));
        assert!(source.process_logs(vec![message(3, 100)], 199).await.unwrap().is_empty());
        assert_eq!(source.cursor(), 500);
        assert_eq!(source.poll_range(501), Some((501, 501)));
    }

    #[tokio::test]
    async fn resume_reconciled_progress_rescans_after_recovering_a_missing_event() {
        let source = restored(500, 0, 0).await;
        assert_eq!(source.poll_range(501), Some((501, 501)));
        source.reconcile_progress(1, 100).await;
        assert_eq!(source.poll_range(501), Some((100, 199)));
        let logs = vec![message(1, 100), message(2, 100), message(3, 101)];
        let events = source.process_logs(logs, 199).await.unwrap();
        assert_eq!(events.iter().map(|e| e.nonce).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(source.last_nonce_block().await, Some(101));
        assert_eq!(source.poll_range(501), Some((200, 299)));
    }

    #[test]
    fn canonicalize_events_sorts_by_nonce() {
        let events = vec![oracle_data(8, 102), oracle_data(7, 101)];
        let canonical = canonicalize_events(events, 6).unwrap();
        assert_eq!(canonical.iter().map(|event| event.nonce).collect::<Vec<_>>(), vec![7, 8]);
        assert_eq!(canonical.last().unwrap().source_position, 102);
    }

    #[test]
    fn canonicalize_events_rejects_gaps_without_advancing() {
        let error = canonicalize_events(vec![oracle_data(8, 102)], 6).unwrap_err();
        assert!(error.to_string().contains("expected nonce 7, got 8"));
    }

    #[test]
    fn canonicalize_events_rejects_duplicates() {
        let error =
            canonicalize_events(vec![oracle_data(7, 101), oracle_data(7, 101)], 6).unwrap_err();
        assert!(error.to_string().contains("expected nonce 8, got 7"));
    }

    #[test]
    fn malformed_matching_log_is_rejected() {
        let error = decode_message_sent(&RpcLog::default()).unwrap_err();
        assert!(error.to_string().contains("Failed to decode MessageSent event"));
    }

    #[tokio::test]
    #[ignore = "requires a configured external RPC endpoint and seeded events"]
    async fn test_poll_anvil_events() {
        use crate::eth_client::EthHttpCli;

        // Parse portal address
        let portal_address: Address = ANVIL_PORTAL_ADDRESS.parse().expect("Invalid portal address");

        println!("=== BlockchainEventSource Test ===");
        println!("RPC URL: {}", ANVIL_RPC_URL);
        println!("Portal Address: {}", portal_address);
        println!("Chain ID: {}", ANVIL_CHAIN_ID);
        println!();

        // First, debug the RPC client to check block numbers
        let rpc_client = EthHttpCli::new(ANVIL_RPC_URL).expect("Failed to create RPC client");

        // Check what finalized block returns
        match rpc_client.get_finalized_block_number().await {
            Ok(finalized) => println!("DEBUG: Finalized block: {}", finalized),
            Err(e) => println!("DEBUG: get_finalized_block_number failed: {:?}", e),
        }

        // Create source with cold start (nonce 0)
        let source = BlockchainEventSource::new_with_cursor(
            ANVIL_CHAIN_ID,
            ANVIL_RPC_URL,
            portal_address,
            10195203, // start from block 0
            0,        // latest nonce
        )
        .await
        .expect("Failed to create BlockchainEventSource");

        println!();
        println!("Created BlockchainEventSource");
        println!("  Source Type: {}", source.source_type());
        println!("  Source ID: {}", source.source_id());
        println!("  Initial Cursor: {}", source.cursor());
        println!();

        // Poll for events
        println!("Polling for MessageSent events...");
        let events = source.poll().await.expect("Failed to poll");

        println!("After poll - Cursor: {}", source.cursor());
        println!("Found {} events", events.len());
        println!();

        for (i, event) in events.iter().enumerate() {
            println!("=== Event {} ===", i + 1);
            println!("Nonce: {}", event.nonce);
            println!("Payload length: {} bytes", event.payload.len());
            println!("Raw payload: 0x{}", hex::encode(&event.payload));
            println!();

            // Decode the PortalMessage
            if let Some((sender, msg_nonce, message)) = decode_portal_message(&event.payload) {
                println!("Decoded PortalMessage:");
                println!("  Sender: {}", sender);
                println!("  Message Nonce: {}", msg_nonce);
                println!("  Message length: {} bytes", message.len());
                println!("  Message: 0x{}", hex::encode(&message));

                // Decode the bridge message
                if let Some((amount, recipient)) = decode_bridge_message(&message) {
                    println!();
                    println!("Decoded Bridge Message:");
                    println!("  Amount: {} wei ({} G)", amount, amount / U256::from(10u64.pow(18)));
                    println!("  Recipient: {}", recipient);
                }
            } else {
                println!("Failed to decode PortalMessage");
            }
            println!();
        }

        // Verify we got at least one event if bridge_test.sh was run
        if events.is_empty() {
            println!("No events found. Make sure to run:");
            println!("  1. ./scripts/start_anvil.sh");
            println!("  2. ./scripts/bridge_test.sh");
        } else {
            println!("✓ Successfully polled and decoded events!");

            let first_event = &events[0];
            assert!(!first_event.payload.is_empty(), "Payload should not be empty");
        }
    }
}
