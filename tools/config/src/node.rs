use std::{collections::HashMap, net::SocketAddr};

use lb_key_management_system_service::{
    backend::preload::KeyId,
    keys::{Key, secured_key::SecuredKey as _},
};
use lb_node::{
    UserConfig,
    config::{
        ApiConfig, CryptarchiaConfig, MempoolConfig, PoWConfig, SdpConfig, StorageConfig,
        WalletConfig, api::serde::AxumBackendSettings,
        cryptarchia::serde::RequiredValues as CryptarchiaConfigRequiredValues,
        sdp::serde::RequiredValues as SdpConfigRequiredValues, state::Config as StateConfig,
        wallet::serde::RequiredValues as WalletConfigRequiredValues,
    },
};

use crate::{GeneralConfig, consensus::GeneralConsensusConfig, kms::key_id_for_preload_backend};

/// Builds the node user configuration from generated deployment material.
///
/// `GeneralConfig` is the neutral config-generation shape used by cfgsync,
/// test deployments, and release tooling. This conversion is the boundary
/// where that generated material becomes the node binary's `UserConfig`.
#[must_use]
pub fn create_node_user_config(config: GeneralConfig) -> UserConfig {
    let api_config = create_api_config(&config);
    let mut cryptarchia_config =
        CryptarchiaConfig::with_required_values(CryptarchiaConfigRequiredValues {
            funding_pk: config.consensus_config.funding_pk,
        });
    cryptarchia_config
        .service
        .bootstrap
        .prolonged_bootstrap_period = config.consensus_config.prolonged_bootstrap_period;

    let mut sdp_config = SdpConfig::with_required_values(SdpConfigRequiredValues {
        funding_pk: config.consensus_config.funding_sk.as_public_key(),
    });
    sdp_config.declaration = config.sdp_config.declaration.map(Into::into);

    UserConfig {
        network: config.network_config,
        blend: config.blend_config.0,
        time: config.time_config,
        cryptarchia: cryptarchia_config,
        tracing: config.tracing_config.tracing_settings,
        api: api_config,
        storage: StorageConfig::default(),
        sdp: sdp_config,
        wallet: create_wallet_config(&config.consensus_config, &config.kms_config.backend.keys),
        // Mining defaults, auto-claim off: generated nodes mine and claim on
        // demand, naming the destination key on each claim request.
        pow: PoWConfig::default(),
        kms: config.kms_config,
        mempool: MempoolConfig::default(),
        state: StateConfig::default(),
    }
}

fn create_api_config(config: &GeneralConfig) -> ApiConfig {
    ApiConfig {
        backend: create_axum_backend_settings(config.api_config.address),
    }
}

fn create_axum_backend_settings(listen_address: SocketAddr) -> AxumBackendSettings {
    AxumBackendSettings {
        listen_address,
        max_concurrent_requests: 1000,
        ..Default::default()
    }
}

fn create_wallet_config(
    consensus: &GeneralConsensusConfig,
    kms_keys: &HashMap<KeyId, Key>,
) -> WalletConfig {
    let known_keys = [
        (
            key_id_for_preload_backend(&Key::Zk(consensus.known_key.clone())),
            consensus.known_key.as_public_key(),
        ),
        (
            key_id_for_preload_backend(&Key::Zk(consensus.funding_sk.clone())),
            consensus.funding_sk.as_public_key(),
        ),
    ]
    .into_iter()
    .chain(consensus.other_keys.iter().map(|sk| {
        (
            key_id_for_preload_backend(&Key::Zk(sk.clone())),
            sk.as_public_key(),
        )
    }))
    .chain(kms_keys.iter().filter_map(|(id, key)| match key {
        Key::Zk(sk) => Some((id.clone(), sk.as_public_key())),
        Key::Ed25519(_) | Key::ZkRaw(_) => None,
    }))
    .collect();

    let mut config = WalletConfig::with_required_values(WalletConfigRequiredValues {
        voucher_master_key_id: key_id_for_preload_backend(&Key::Zk(consensus.known_key.clone())),
    });
    config.known_keys = known_keys;
    config
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lb_core::mantle::GenesisTime;
    use lb_key_management_system_service::keys::ZkKey;

    use super::*;
    use crate::{create_general_configs_from_ids, kms::create_kms_configs, network::NetworkParams};

    #[test]
    fn generated_wallet_excludes_raw_credentials_and_preserves_explicit_ids() {
        let (mut configs, _) = create_general_configs_from_ids(
            &[[1; 32]],
            &[3400],
            1,
            &NetworkParams::default(),
            Duration::from_secs(1),
            None,
            GenesisTime::new(1000),
        );
        let mut config = configs.remove(0);
        let spending = ZkKey::new(123u64.into());
        let raw = spending.raw_key();
        let spending_key = Key::Zk(spending.clone());
        let raw_key = Key::ZkRaw(raw);
        let spending_id = key_id_for_preload_backend(&spending_key);
        let raw_id = key_id_for_preload_backend(&raw_key);
        assert_eq!(raw_id, format!("zk-raw:{spending_id}"));
        config.kms_config = create_kms_configs(
            &[config.blend_config.clone()],
            &[config.consensus_config.clone()],
            Some(&[spending_key.clone(), raw_key.clone()]),
        )
        .remove(0);
        config
            .kms_config
            .backend
            .keys
            .insert("explicit-spending".into(), spending_key.clone());
        let user = create_node_user_config(config);
        assert_eq!(user.kms.backend.keys.get(&spending_id), Some(&spending_key));
        assert_eq!(user.kms.backend.keys.get(&raw_id), Some(&raw_key));
        assert_eq!(
            user.wallet.known_keys.get("explicit-spending"),
            Some(&spending.to_public_key())
        );
        assert!(!user.wallet.known_keys.contains_key(&raw_id));
    }
}
