use std::{
    collections::HashMap,
    fmt::{Debug, Display},
    sync::Arc,
};

use async_trait::async_trait;
use lb_core::{
    mantle::{Note, Value},
    proofs::leader_proof::{LeaderPrivate, LeaderPublic},
};
use lb_key_management_system_service::{
    KMSService,
    api::KmsServiceApi,
    backend::preload::{KeyId, PreloadKMSBackend},
    keys::{KeyOperators, PK0, PublicKeyEncoding, ZkKey, ZkPublicKey, ZkRawKey},
    operators::zk::leader::{
        CheckStakeLottery, CompleteLeadershipWitness, PrepareLeadershipNullifier,
    },
};
use lb_pol::PolWalletInputsData;
use lb_wallet_service::LeadershipKeyIds;
use overwatch::{
    DynError,
    services::{
        AsServiceId,
        status::{ServiceStatus, StatusWatcher},
    },
};
use tokio::sync::{Mutex, oneshot};

use crate::leadership::PrivateInputsError;

pub type PreloadKmsService<RuntimeServiceId> = KMSService<PreloadKMSBackend, RuntimeServiceId>;

/// Leadership-local cache of validated preload KMS bindings.
pub struct LeadershipKms<RuntimeServiceId> {
    api: KmsServiceApi<PreloadKmsService<RuntimeServiceId>, RuntimeServiceId>,
    credentials: Arc<Mutex<CredentialCache>>,
}

struct CredentialCache {
    status: StatusWatcher,
    bindings: HashMap<(KeyId, ZkPublicKey), CredentialKind>,
}

impl CredentialCache {
    fn consume_status(&mut self) -> ServiceStatus {
        let (changed, current) = {
            let observed = self.status.receiver_mut().borrow_and_update();
            (observed.has_changed(), *observed)
        };
        if changed {
            self.bindings.clear();
        }
        current
    }
}

impl<RuntimeServiceId> Clone for LeadershipKms<RuntimeServiceId> {
    fn clone(&self) -> Self {
        Self {
            api: self.api.clone(),
            credentials: Arc::clone(&self.credentials),
        }
    }
}

impl<RuntimeServiceId> LeadershipKms<RuntimeServiceId> {
    pub fn new(
        api: KmsServiceApi<PreloadKmsService<RuntimeServiceId>, RuntimeServiceId>,
        status: StatusWatcher,
    ) -> Self {
        Self {
            api,
            credentials: Arc::new(Mutex::new(CredentialCache {
                status,
                bindings: HashMap::new(),
            })),
        }
    }
}

#[async_trait]
pub trait KmsAdapter<RuntimeServiceId> {
    type KeyId;

    async fn check_winning_with_key(
        &self,
        key_id: Self::KeyId,
        note: &Note,
        public_inputs: &LeaderPublic,
    ) -> Result<bool, DynError>;

    async fn build_private_inputs(
        &self,
        key_id: Self::KeyId,
        note: Note,
        public_inputs: LeaderPublic,
        wallet: PolWalletInputsData,
        reward_value: Value,
    ) -> Result<LeaderPrivate, PrivateInputsError>;
}

#[async_trait]
impl<RuntimeServiceId> KmsAdapter<RuntimeServiceId> for LeadershipKms<RuntimeServiceId>
where
    RuntimeServiceId:
        AsServiceId<PreloadKmsService<RuntimeServiceId>> + Debug + Display + Send + Sync + 'static,
{
    type KeyId = LeadershipKeyIds;

    async fn check_winning_with_key(
        &self,
        key_id: Self::KeyId,
        note: &Note,
        public_inputs: &LeaderPublic,
    ) -> Result<bool, DynError> {
        if note.stake_public_key == ZkPublicKey::zero() || note.stake_public_key == *PK0 {
            return Ok(false);
        }
        self.resolve_credential(&key_id.nullifier, note.public_key)
            .await?;
        let staking = self
            .resolve_credential(&key_id.staking, note.stake_public_key)
            .await?;
        let (output_tx, output_rx) = oneshot::channel();
        let operator = match staking {
            CredentialKind::Spending => KeyOperators::Zk(Box::new(
                CheckStakeLottery::<ZkKey>::new(output_tx, *note, *public_inputs),
            )),
            CredentialKind::Raw => KeyOperators::ZkRaw(Box::new(
                CheckStakeLottery::<ZkRawKey>::new(output_tx, *note, *public_inputs),
            )),
        };
        Box::pin(self.api.execute(key_id.staking, operator)).await?;

        let winning = output_rx
            .await
            .map_err(|_| "KMS API did not respond to the lottery winning check")?;
        // A restart while the lottery operation was running may have removed
        // the nullifier credential from the new backend.
        self.resolve_credential(&key_id.nullifier, note.public_key)
            .await?;
        Ok(winning)
    }

    async fn build_private_inputs(
        &self,
        key_id: Self::KeyId,
        note: Note,
        public_inputs: LeaderPublic,
        wallet: PolWalletInputsData,
        reward_value: Value,
    ) -> Result<LeaderPrivate, PrivateInputsError> {
        if note.stake_public_key == ZkPublicKey::zero() || note.stake_public_key == *PK0 {
            return Err(PrivateInputsError::KmsApi(
                "Note has no staking credential".into(),
            ));
        }
        let nullifier = self
            .resolve_credential(&key_id.nullifier, note.public_key)
            .await
            .map_err(PrivateInputsError::KmsApi)?;
        let staking = self
            .resolve_credential(&key_id.staking, note.stake_public_key)
            .await
            .map_err(PrivateInputsError::KmsApi)?;
        let (output_tx, output_rx) = oneshot::channel();
        let operator =
            match nullifier {
                CredentialKind::Spending => KeyOperators::Zk(Box::new(
                    PrepareLeadershipNullifier::<ZkKey>::new(output_tx, note, wallet),
                )),
                CredentialKind::Raw => {
                    KeyOperators::ZkRaw(Box::new(PrepareLeadershipNullifier::<ZkRawKey>::new(
                        output_tx, note, wallet,
                    )))
                }
            };
        Box::pin(self.api.execute(key_id.nullifier, operator))
            .await
            .map_err(|error| PrivateInputsError::KmsApi(Box::new(error)))?;
        let wallet = output_rx
            .await
            .map_err(|_| PrivateInputsError::KmsResponse)?;
        let (output_tx, output_rx) = oneshot::channel();
        let operator = match staking {
            CredentialKind::Spending => {
                KeyOperators::Zk(Box::new(CompleteLeadershipWitness::<ZkKey>::new(
                    output_tx,
                    note,
                    public_inputs,
                    wallet,
                    reward_value,
                )))
            }
            CredentialKind::Raw => {
                KeyOperators::ZkRaw(Box::new(CompleteLeadershipWitness::<ZkRawKey>::new(
                    output_tx,
                    note,
                    public_inputs,
                    wallet,
                    reward_value,
                )))
            }
        };
        Box::pin(self.api.execute(key_id.staking, operator))
            .await
            .map_err(|error| PrivateInputsError::KmsApi(Box::new(error)))?;
        output_rx.await.map_err(|_| PrivateInputsError::KmsResponse)
    }
}

#[derive(Clone, Copy)]
enum CredentialKind {
    Spending,
    Raw,
}

impl<RuntimeServiceId> LeadershipKms<RuntimeServiceId>
where
    RuntimeServiceId:
        AsServiceId<PreloadKmsService<RuntimeServiceId>> + Debug + Display + Send + Sync + 'static,
{
    #[expect(
        clippy::significant_drop_tightening,
        reason = "status observation and cache updates must remain serialized"
    )]
    async fn resolve_credential(
        &self,
        id: &KeyId,
        expected: ZkPublicKey,
    ) -> Result<CredentialKind, DynError> {
        let cache_key = (id.clone(), expected);
        let mut cache = self.credentials.lock().await;
        loop {
            // Overwatch preserves the relay across service restarts, but the
            // preload backend is recreated and dynamically registered keys
            // are lost. The watch version changes even if intermediate
            // statuses have already been coalesced back to Ready.
            cache
                .status
                .receiver_mut()
                .has_changed()
                .map_err(|_| "KMS status unavailable")?;
            let current = cache.consume_status();
            if current != ServiceStatus::Ready {
                return Err("KMS service is not ready".into());
            }
            if let Some(kind) = cache.bindings.get(&cache_key).copied() {
                return Ok(kind);
            }
            let key = self.api.public_key(id.clone()).await?;
            if cache
                .status
                .receiver_mut()
                .has_changed()
                .map_err(|_| "KMS status unavailable")?
            {
                continue;
            }
            let kind = match key {
                PublicKeyEncoding::Zk(key) if key == expected => CredentialKind::Spending,
                PublicKeyEncoding::ZkRaw(key) if key == expected => CredentialKind::Raw,
                _ => {
                    return Err(format!(
                        "Leadership credential '{id}' has the wrong type or public key"
                    )
                    .into());
                }
            };
            cache.bindings.insert(cache_key, kind);
            return Ok(kind);
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::watch;

    use super::*;

    #[test]
    fn status_consumption_invalidates_a_transition_after_the_availability_check() {
        let (sender, receiver) = watch::channel(ServiceStatus::Ready);
        let mut cache = CredentialCache {
            status: StatusWatcher::new(receiver),
            bindings: HashMap::from([(("key".into(), ZkPublicKey::zero()), CredentialKind::Raw)]),
        };

        assert!(!cache.status.receiver_mut().has_changed().unwrap());
        sender.send_replace(ServiceStatus::Stopped);
        sender.send_replace(ServiceStatus::Ready);

        assert_eq!(cache.consume_status(), ServiceStatus::Ready);
        assert!(cache.bindings.is_empty());
        assert!(!cache.status.receiver_mut().has_changed().unwrap());
    }
}
