//! `TestnetPostGamma` installs the Testnet Bridge after Gamma. The genesis keys remain
//! `oracleTaskInstallTime` and `oracleTaskInstall` for existing deployments.

use crate::{EthChainSpec, LONGEVITY_TESTNET_CHAIN_ID};
use alloc::{format, string::String};
use alloy_primitives::{Address, Bytes, B256, U256};
use serde_json::{Map, Value};

/// Complete immutable input for the one-shot bridge installation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestnetPostGammaConfig {
    /// Unix seconds at which the installation boundary is crossed.
    pub timestamp: u64,
    /// External source chain identifier.
    pub source_id: U256,
    /// The sole task name for this source.
    pub task_name: B256,
    /// Opaque task bytes, independently interpreted by the relayer.
    pub task_config: Bytes,
    /// Exact deployed Receiver runtime hash, including its immutables.
    pub receiver_code_hash: B256,
    /// Sender trusted by the fixed Receiver.
    pub trusted_bridge: Address,
}

/// Parse explicit inputs without silently disabling malformed present keys.
///
/// `From<Genesis>` remains infallible. The Gravity executor builder rejects invalid inputs at
/// startup. Execution only needs the full configuration on the `TestnetPostGamma` activation block.
pub fn testnet_post_gamma_config<S: EthChainSpec + ?Sized>(
    spec: &S,
) -> Result<Option<TestnetPostGammaConfig>, String> {
    if spec.chain().id() != LONGEVITY_TESTNET_CHAIN_ID {
        return Ok(None);
    }
    let genesis = spec.genesis();
    let fields = &genesis.config.extra_fields;
    let (time, config) = (fields.get("oracleTaskInstallTime"), fields.get("oracleTaskInstall"));
    if time.is_none() && config.is_none() {
        return Ok(None);
    }
    let error = |detail: &str| format!("TestnetPostGamma: {detail}");
    let timestamp = time
        .and_then(Value::as_u64)
        .ok_or_else(|| error("oracleTaskInstallTime must be a Unix-seconds integer"))?;
    let object = config
        .and_then(Value::as_object)
        .ok_or_else(|| error("oracleTaskInstall must be an object"))?;
    // The five required lookups below reject missing or substituted keys.
    if object.len() != 5 {
        return Err(error("oracleTaskInstall requires exactly five fields"));
    }
    let config = TestnetPostGammaConfig {
        timestamp,
        source_id: hex_field(object, "sourceId")?,
        task_name: hex_field(object, "taskName")?,
        task_config: hex_field(object, "taskConfig")?,
        receiver_code_hash: hex_field(object, "receiverCodeHash")?,
        trusted_bridge: hex_field(object, "trustedBridge")?,
    };
    if config.source_id > U256::from(u64::MAX) {
        return Err(error("sourceId must fit in u64"));
    }
    if config.source_id.is_zero() ||
        config.task_name.is_zero() ||
        config.receiver_code_hash.is_zero() ||
        config.trusted_bridge.is_zero()
    {
        return Err(error("sourceId, taskName, receiverCodeHash, trustedBridge must be nonzero"));
    }
    if config.task_config.is_empty() || config.task_config.len() > 4096 {
        return Err(error("taskConfig length must be between 1 and 4096 bytes"));
    }
    let gamma = fields
        .get("gammaTime")
        .and_then(Value::as_u64)
        .ok_or_else(|| error("gammaTime must be configured"))?;
    if timestamp <= genesis.timestamp || gamma >= timestamp {
        return Err(error("installation must follow genesis and gammaTime"));
    }
    Ok(Some(config))
}

fn hex_field<T: core::str::FromStr>(object: &Map<String, Value>, key: &str) -> Result<T, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| s.starts_with("0x") && s.len() > 2)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            format!("TestnetPostGamma: {key} must be a valid nonempty 0x-prefixed hex string")
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Chain, ChainSpec, ForkCondition, GravityHardfork};
    use alloy_genesis::Genesis;
    use serde_json::json;

    fn genesis() -> Genesis {
        let mut genesis = Genesis::default();
        genesis.config.chain_id = LONGEVITY_TESTNET_CHAIN_ID;
        genesis.timestamp = 10;
        genesis.config.extra_fields.insert("gammaTime".into(), json!(20));
        genesis.config.extra_fields.insert("oracleTaskInstallTime".into(), json!(30));
        genesis.config.extra_fields.insert(
            "oracleTaskInstall".into(),
            json!({
                "sourceId":"0x7b", "taskName":format!("{:#x}", B256::repeat_byte(1)),
                "taskConfig":"0x616263", "receiverCodeHash":format!("{:#x}", B256::repeat_byte(2)),
                "trustedBridge":"0x0000000000000000000000000000000000001234"
            }),
        );
        genesis
    }

    #[test]
    fn oracle_task_install_schedules_testnet_post_gamma_for_testnet_in_both_constructors() {
        let genesis = genesis();
        let testnet = Chain::from(LONGEVITY_TESTNET_CHAIN_ID);
        let built = ChainSpec::builder().chain(testnet).genesis(genesis.clone()).build();
        let parsed = ChainSpec::from(genesis.clone());
        for spec in [&parsed, &built] {
            assert_eq!(
                spec.genesis.config.extra_fields.get("oracleTaskInstall"),
                genesis.config.extra_fields.get("oracleTaskInstall"),
            );
            assert_eq!(
                spec.gravity_hardforks.fork(GravityHardfork::TestnetPostGamma),
                ForkCondition::Timestamp(30)
            );
        }
        assert_eq!(testnet_post_gamma_config(&parsed), testnet_post_gamma_config(&built));

        let other = ChainSpec::builder().chain(Chain::from(127_001)).genesis(genesis).build();
        assert_eq!(
            other.gravity_hardforks.fork(GravityHardfork::TestnetPostGamma),
            ForkCondition::Never
        );
        assert!(testnet_post_gamma_config(&other).unwrap().is_none());
    }

    #[test]
    fn oracle_task_install_strict_schema_and_other_chain_scope() {
        let base = genesis();
        let spec = ChainSpec::from(base.clone());
        let config = testnet_post_gamma_config(&spec).unwrap().unwrap();
        assert_eq!(config.timestamp, 30);
        assert_eq!(config.source_id, U256::from(123));
        assert_eq!(config.task_config.as_ref(), b"abc");
        for (key, value) in [
            ("oracleTaskInstallTime", json!("30")),
            ("oracleTaskInstallTime", json!(null)),
            ("oracleTaskInstallTime", json!(10)),
            ("oracleTaskInstall", json!({})),
            ("oracleTaskInstall", json!([])),
            ("gammaTime", json!(30)),
        ] {
            let mut invalid = base.clone();
            invalid.config.extra_fields.insert(key.into(), value);
            assert!(testnet_post_gamma_config(&ChainSpec::from(invalid.clone())).is_err());
            invalid.config.chain_id = 127_001;
            let mainnet = ChainSpec::from(invalid);
            assert_eq!(
                mainnet.gravity_hardforks.fork(GravityHardfork::TestnetPostGamma),
                ForkCondition::Never
            );
            assert!(testnet_post_gamma_config(&mainnet).unwrap().is_none());
        }
        for key in ["oracleTaskInstall", "oracleTaskInstallTime", "gammaTime"] {
            let mut invalid = base.clone();
            invalid.config.extra_fields.remove(key);
            assert!(testnet_post_gamma_config(&ChainSpec::from(invalid)).is_err());
        }
        let mut substituted = base.clone();
        let object = substituted
            .config
            .extra_fields
            .get_mut("oracleTaskInstall")
            .unwrap()
            .as_object_mut()
            .unwrap();
        let id = object.remove("sourceId").unwrap();
        object.insert("chainId".into(), id);
        assert!(testnet_post_gamma_config(&ChainSpec::from(substituted)).is_err());

        let mut disabled = base;
        disabled.config.extra_fields.remove("oracleTaskInstall");
        disabled.config.extra_fields.remove("oracleTaskInstallTime");
        let disabled = ChainSpec::from(disabled);
        assert_eq!(
            disabled.gravity_hardforks.fork(GravityHardfork::TestnetPostGamma),
            ForkCondition::Never
        );
        assert!(testnet_post_gamma_config(&disabled).unwrap().is_none());
    }

    #[test]
    fn oracle_task_install_source_id_u64_boundary() {
        let config_with_id = |source_id: U256| {
            let mut input = genesis();
            input.config.extra_fields.get_mut("oracleTaskInstall").unwrap()["sourceId"] =
                json!(format!("{source_id:#x}"));
            testnet_post_gamma_config(&ChainSpec::from(input))
        };

        let largest = U256::from(u64::MAX);
        assert_eq!(config_with_id(largest).unwrap().unwrap().source_id, largest);
        assert!(config_with_id(largest + U256::from(1))
            .unwrap_err()
            .contains("sourceId must fit in u64"));
    }

    #[test]
    fn oracle_task_install_rejects_invalid_hex_zero_and_unbounded_config() {
        for (key, value) in [
            ("sourceId", json!(123)),
            ("sourceId", json!("7b")),
            ("sourceId", json!("0X7b")),
            ("taskConfig", json!("616263")),
            ("sourceId", json!("0x0")),
            ("taskName", json!("0x01")),
            ("taskConfig", json!("0x")),
            ("taskConfig", json!(format!("0x{}", "ab".repeat(4097)))),
            ("receiverCodeHash", json!(format!("{:#x}", B256::ZERO))),
            ("trustedBridge", json!(format!("{:#x}", Address::ZERO))),
            ("caller", json!("0x1234")),
        ] {
            let mut invalid = genesis();
            invalid
                .config
                .extra_fields
                .get_mut("oracleTaskInstall")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(key.into(), value);
            assert!(testnet_post_gamma_config(&ChainSpec::from(invalid)).is_err(), "{key}");
        }
    }
}
