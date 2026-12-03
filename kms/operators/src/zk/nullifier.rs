use std::{
    fmt::{self, Debug, Formatter},
    marker::PhantomData,
};

use async_trait::async_trait;
use lb_core::mantle::{
    Note,
    notes::{NoteCommitment, NoteNullifier, derive_note_nullifier},
};
use lb_groth16::Fr;
use lb_key_management_system_keys::keys::{
    ZkKey, ZkRawKey, errors::KeyError, kdf_public_key, secured_key::SecureKeyOperator,
};
use lb_log_targets::kms;
use tokio::sync::oneshot;
use tracing::debug;

const LOG_TARGET: &str = kms::operators::ZK_NULLIFIER;

/// Derives a note nullifier without granting transaction signing authority.
pub struct DeriveLeadershipNullifier<K> {
    note: Note,
    result_channel: oneshot::Sender<NoteNullifier>,
    key_type: PhantomData<fn() -> K>,
}

impl<K> Debug for DeriveLeadershipNullifier<K> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("DeriveLeadershipNullifier")
    }
}

impl<K> DeriveLeadershipNullifier<K> {
    #[must_use]
    pub const fn new(note: Note, result_channel: oneshot::Sender<NoteNullifier>) -> Self {
        Self {
            note,
            result_channel,
            key_type: PhantomData,
        }
    }

    fn derive(self, secret: Fr) -> Result<(), KeyError> {
        if self.note.public_key != kdf_public_key(&secret) {
            return Err(KeyError::UnsupportedKey(
                "nullifier credential does not match the note".into(),
            ));
        }
        if self
            .result_channel
            .send(derive_note_nullifier(&self.note.commitment(), &secret))
            .is_err()
        {
            debug!(target: LOG_TARGET, "Failed to send leadership nullifier");
        }
        Ok(())
    }
}

#[async_trait]
impl SecureKeyOperator for DeriveLeadershipNullifier<ZkKey> {
    type Key = ZkKey;
    type Error = KeyError;
    async fn execute(self: Box<Self>, key: &ZkKey) -> Result<(), KeyError> {
        self.derive(key.nullifier_key())
    }
}

#[async_trait]
impl SecureKeyOperator for DeriveLeadershipNullifier<ZkRawKey> {
    type Key = ZkRawKey;
    type Error = KeyError;
    async fn execute(self: Box<Self>, key: &ZkRawKey) -> Result<(), KeyError> {
        self.derive(*key.as_fr())
    }
}

pub struct DeriveNullifier {
    commitment: NoteCommitment,
    result_channel: oneshot::Sender<NoteNullifier>,
}

impl Debug for DeriveNullifier {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "DeriveNullifier")
    }
}

impl DeriveNullifier {
    #[must_use]
    pub const fn new(
        commitment: NoteCommitment,
        result_channel: oneshot::Sender<NoteNullifier>,
    ) -> Self {
        Self {
            commitment,
            result_channel,
        }
    }
}

#[async_trait]
impl SecureKeyOperator for DeriveNullifier {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &Self::Key) -> Result<(), Self::Error> {
        let Self {
            commitment,
            result_channel,
        } = *self;
        if result_channel
            .send(derive_note_nullifier(&commitment, &key.nullifier_key()))
            .is_err()
        {
            debug!(target: LOG_TARGET, "Failed to send result via channel");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use lb_key_management_system_keys::keys::secured_key::SecuredKey as _;

    use super::*;

    #[tokio::test]
    async fn derive_nullifier_hashes_the_commitment_with_the_nullifier_key() {
        let key = ZkKey::new(Fr::from(7u64));
        let commitment = NoteCommitment(Fr::from(3u64));
        let (sender, receiver) = oneshot::channel();
        key.execute(DeriveNullifier::new(commitment, sender))
            .await
            .unwrap();
        assert_eq!(
            receiver.await.unwrap(),
            derive_note_nullifier(&commitment, &key.nullifier_key())
        );
    }
}
