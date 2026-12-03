use std::{
    fmt::{self, Debug, Formatter},
    marker::PhantomData,
};

use async_trait::async_trait;
use lb_core::{
    mantle::{Note, Value},
    proofs::leader_proof::{LeaderPrivate, LeaderPublic, check_winning},
};
use lb_groth16::{AdditiveGroup as _, Fr};
use lb_key_management_system_keys::keys::{
    PK0, ZkKey, ZkPublicKey, ZkRawKey, errors::KeyError, kdf_public_key,
    secured_key::SecureKeyOperator,
};
use lb_log_targets::kms;
use lb_pol::PolWalletInputsData;
use tokio::sync::oneshot::Sender;
use tracing::debug;

const LOG_TARGET: &str = kms::operators::ZK_LEADER;

/// Checks the lottery using only the note's staking credential.
pub struct CheckStakeLottery<K> {
    result_channel: Sender<bool>,
    note: Note,
    public_inputs: LeaderPublic,
    key_type: PhantomData<fn() -> K>,
}

impl<K> Debug for CheckStakeLottery<K> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("CheckStakeLottery")
    }
}

impl<K> CheckStakeLottery<K> {
    #[must_use]
    pub const fn new(
        result_channel: Sender<bool>,
        note: Note,
        public_inputs: LeaderPublic,
    ) -> Self {
        Self {
            result_channel,
            note,
            public_inputs,
            key_type: PhantomData,
        }
    }

    fn check(self, secret: Fr) {
        let valid = self.note.stake_public_key != ZkPublicKey::zero()
            && self.note.stake_public_key != *PK0
            && self.note.stake_public_key == kdf_public_key(&secret)
            && self
                .public_inputs
                .check_winning(self.note.value, self.note.commitment().0, secret);
        if self.result_channel.send(valid).is_err() {
            debug!(target: LOG_TARGET, "Failed to send lottery result");
        }
    }
}

#[async_trait]
impl SecureKeyOperator for CheckStakeLottery<ZkKey> {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkKey) -> Result<(), KeyError> {
        self.check(key.nullifier_key());
        Ok(())
    }
}

#[async_trait]
impl SecureKeyOperator for CheckStakeLottery<ZkRawKey> {
    type Key = ZkRawKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkRawKey) -> Result<(), KeyError> {
        self.check(*key.as_fr());
        Ok(())
    }
}

/// Adds the note's nullifier credential to the wallet witness.
pub struct PrepareLeadershipNullifier<K> {
    result_channel: Sender<PolWalletInputsData>,
    note: Note,
    wallet: PolWalletInputsData,
    key_type: PhantomData<fn() -> K>,
}

impl<K> Debug for PrepareLeadershipNullifier<K> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("PrepareLeadershipNullifier")
    }
}

impl<K> PrepareLeadershipNullifier<K> {
    #[must_use]
    pub const fn new(
        result_channel: Sender<PolWalletInputsData>,
        note: Note,
        wallet: PolWalletInputsData,
    ) -> Self {
        Self {
            result_channel,
            note,
            wallet,
            key_type: PhantomData,
        }
    }

    fn prepare(mut self, secret: Fr) -> Result<(), KeyError> {
        if self.note.public_key != kdf_public_key(&secret)
            || self.note.value != self.wallet.note_value
            || self.note.nonce != self.wallet.note_nonce
        {
            return Err(KeyError::UnsupportedKey(
                "nullifier credential does not match the note".into(),
            ));
        }
        self.wallet.nullifier_key = secret;
        if self.result_channel.send(self.wallet).is_err() {
            debug!(target: LOG_TARGET, "Failed to send leadership witness");
        }
        Ok(())
    }
}

#[async_trait]
impl SecureKeyOperator for PrepareLeadershipNullifier<ZkKey> {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkKey) -> Result<(), KeyError> {
        self.prepare(key.nullifier_key())
    }
}

#[async_trait]
impl SecureKeyOperator for PrepareLeadershipNullifier<ZkRawKey> {
    type Key = ZkRawKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkRawKey) -> Result<(), KeyError> {
        self.prepare(*key.as_fr())
    }
}

/// Completes a leadership witness with the note's staking credential.
pub struct CompleteLeadershipWitness<K> {
    result_channel: Sender<LeaderPrivate>,
    note: Note,
    public_inputs: LeaderPublic,
    wallet: PolWalletInputsData,
    reward_value: Value,
    key_type: PhantomData<fn() -> K>,
}

impl<K> Debug for CompleteLeadershipWitness<K> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("CompleteLeadershipWitness")
    }
}

impl<K> CompleteLeadershipWitness<K> {
    #[must_use]
    pub const fn new(
        result_channel: Sender<LeaderPrivate>,
        note: Note,
        public_inputs: LeaderPublic,
        wallet: PolWalletInputsData,
        reward_value: Value,
    ) -> Self {
        Self {
            result_channel,
            note,
            public_inputs,
            wallet,
            reward_value,
            key_type: PhantomData,
        }
    }

    fn complete(mut self, secret: Fr) -> Result<(), KeyError> {
        if self.note.stake_public_key == ZkPublicKey::zero()
            || self.note.stake_public_key == *PK0
            || self.note.stake_public_key != kdf_public_key(&secret)
            || self.note.public_key != kdf_public_key(&self.wallet.nullifier_key)
            || self.note.value != self.wallet.note_value
            || self.note.nonce != self.wallet.note_nonce
        {
            return Err(KeyError::UnsupportedKey(
                "leadership credentials do not match the note".into(),
            ));
        }
        self.wallet.staking_secret_key = secret;
        let private =
            LeaderPrivate::new(self.public_inputs, self.wallet, Fr::ZERO, self.reward_value);
        if self.result_channel.send(private).is_err() {
            debug!(target: LOG_TARGET, "Failed to send leadership witness");
        }
        Ok(())
    }
}

#[async_trait]
impl SecureKeyOperator for CompleteLeadershipWitness<ZkKey> {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkKey) -> Result<(), KeyError> {
        self.complete(key.nullifier_key())
    }
}

#[async_trait]
impl SecureKeyOperator for CompleteLeadershipWitness<ZkRawKey> {
    type Key = ZkRawKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &ZkRawKey) -> Result<(), KeyError> {
        self.complete(*key.as_fr())
    }
}

pub struct CheckLotteryWinning {
    result_channel: Sender<bool>,
    note: Note,
    public_inputs: LeaderPublic,
}

impl Debug for CheckLotteryWinning {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "CheckConditionWithLeaderKey")
    }
}

impl CheckLotteryWinning {
    #[must_use]
    pub const fn new(
        result_channel: Sender<bool>,
        note: Note,
        public_inputs: LeaderPublic,
    ) -> Self {
        Self {
            result_channel,
            note,
            public_inputs,
        }
    }
}

#[async_trait]
impl SecureKeyOperator for CheckLotteryWinning {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &Self::Key) -> Result<(), Self::Error> {
        let Self {
            result_channel,
            note,
            public_inputs,
        } = *self;
        // The wallet stakes with the nullifier key of its spending secret key.
        let nullifier_key = key.nullifier_key();
        if result_channel
            .send(check_winning(
                &note,
                public_inputs,
                nullifier_key,
                nullifier_key,
            ))
            .is_err()
        {
            debug!(target: LOG_TARGET, "Failed to send result via channel");
        }
        Ok(())
    }
}

pub struct BuildPrivateInputsWithLeaderKey {
    result_channel: Sender<LeaderPrivate>,
    leader_public: LeaderPublic,
    wallet: PolWalletInputsData,
    reward_value: Value,
}

impl Debug for BuildPrivateInputsWithLeaderKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "BuildWithLeaderKey")
    }
}

impl BuildPrivateInputsWithLeaderKey {
    #[must_use]
    pub const fn new(
        result_channel: Sender<LeaderPrivate>,
        leader_public: LeaderPublic,
        wallet: PolWalletInputsData,
        reward_value: Value,
    ) -> Self {
        Self {
            result_channel,
            leader_public,
            wallet,
            reward_value,
        }
    }
}

#[async_trait]
impl SecureKeyOperator for BuildPrivateInputsWithLeaderKey {
    type Key = ZkKey;
    type Error = KeyError;

    async fn execute(self: Box<Self>, key: &Self::Key) -> Result<(), Self::Error> {
        let Self {
            result_channel,
            leader_public,
            wallet,
            reward_value,
        } = *self;
        // The proof never takes the spending secret key: the wallet stakes with
        // its nullifier key.
        let nullifier_key = key.nullifier_key();
        let wallet = PolWalletInputsData {
            nullifier_key,
            staking_secret_key: nullifier_key,
            ..wallet
        };
        // Not bound to a block yet: the proposer binds it with `with_msg` to
        // the block ID, which covers the entropy contribution of this
        // witness.
        let private = LeaderPrivate::new(leader_public, wallet, Fr::ZERO, reward_value);
        if result_channel.send(private).is_err() {
            debug!(target: LOG_TARGET, "Failed to send result via channel");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use lb_core::proofs::leader_proof::test_utils::note_set_leader_inputs;
    use lb_key_management_system_keys::keys::secured_key::SecuredKey as _;
    use tokio::sync::oneshot;

    use super::*;

    #[tokio::test]
    async fn build_private_inputs_fills_the_nullifier_key_as_staking_secret_key() {
        let (public, private) = note_set_leader_inputs(
            Fr::from(7u64),
            1000,
            Fr::from(11u64),
            Fr::from(5u64),
            &Note::new(3, Fr::from(13u64), ZkPublicKey::new(Fr::from(17u64))),
        );
        let mut wallet = private.input().wallet.clone();
        wallet.nullifier_key = Fr::ZERO;
        wallet.staking_secret_key = Fr::ZERO;
        let (sender, receiver) = oneshot::channel();
        ZkKey::new(Fr::from(7u64))
            .execute(BuildPrivateInputsWithLeaderKey::new(
                sender, public, wallet, 3,
            ))
            .await
            .unwrap();
        let built = receiver.await.unwrap();
        let nullifier_key = ZkKey::new(Fr::from(7u64)).nullifier_key();
        assert_eq!(
            (
                built.input().wallet.nullifier_key,
                built.input().wallet.staking_secret_key
            ),
            (nullifier_key, nullifier_key)
        );
        assert_eq!(built.input().chain.reward_value, 3);
    }

    #[tokio::test]
    async fn independent_credentials_complete_only_a_matching_witness() {
        let (public, private) = note_set_leader_inputs(
            Fr::from(7u64),
            1000,
            Fr::from(11u64),
            Fr::from(5u64),
            &Note::new(3, Fr::from(13u64), ZkPublicKey::new(Fr::from(17u64))),
        );
        let spending = ZkKey::new(Fr::from(7u64));
        let staking = ZkRawKey::new(Fr::from(19u64));
        let wallet = private.input().wallet.clone();
        let note = Note {
            value: wallet.note_value,
            nonce: wallet.note_nonce,
            public_key: spending.to_public_key(),
            stake_public_key: staking.to_public_key(),
        };
        let (tx, rx) = oneshot::channel();
        spending
            .execute(PrepareLeadershipNullifier::<ZkKey>::new(
                tx,
                note,
                wallet.clone(),
            ))
            .await
            .unwrap();
        let partial = rx.await.unwrap();
        let (tx, rx) = oneshot::channel();
        staking
            .execute(CompleteLeadershipWitness::<ZkRawKey>::new(
                tx,
                note,
                public,
                partial.clone(),
                3,
            ))
            .await
            .unwrap();
        let result = rx.await.unwrap();
        assert_eq!(
            result.input().wallet.nullifier_key,
            spending.nullifier_key()
        );
        assert_eq!(result.input().wallet.staking_secret_key, *staking.as_fr());

        let wrong = ZkRawKey::new(Fr::from(23u64));
        let (tx, rx) = oneshot::channel();
        assert!(
            wrong
                .execute(PrepareLeadershipNullifier::<ZkRawKey>::new(
                    tx, note, wallet
                ))
                .await
                .is_err()
        );
        assert!(rx.await.is_err());
        let (tx, rx) = oneshot::channel();
        assert!(
            wrong
                .execute(CompleteLeadershipWitness::<ZkRawKey>::new(
                    tx, note, public, partial, 3
                ))
                .await
                .is_err()
        );
        assert!(rx.await.is_err());
    }

    #[tokio::test]
    async fn same_raw_and_distinct_spending_credentials_support_both_roles() {
        let (public, private) = note_set_leader_inputs(
            Fr::from(7u64),
            1000,
            Fr::from(11u64),
            Fr::ZERO,
            &Note::new(3, Fr::from(13u64), ZkPublicKey::new(Fr::from(17u64))),
        );
        let raw = ZkRawKey::new(Fr::from(19u64));
        let note = Note::new(
            private.input().wallet.note_value,
            private.input().wallet.note_nonce,
            raw.to_public_key(),
        );
        let (sender, receiver) = oneshot::channel();
        raw.execute(PrepareLeadershipNullifier::<ZkRawKey>::new(
            sender,
            note,
            private.input().wallet.clone(),
        ))
        .await
        .unwrap();
        let (sender, result) = oneshot::channel();
        raw.execute(CompleteLeadershipWitness::<ZkRawKey>::new(
            sender,
            note,
            public,
            receiver.await.unwrap(),
            3,
        ))
        .await
        .unwrap();
        let witness = result.await.unwrap();
        assert_eq!(witness.input().wallet.nullifier_key, *raw.as_fr());
        assert_eq!(witness.input().wallet.staking_secret_key, *raw.as_fr());

        let nf = ZkKey::new(Fr::from(23u64));
        let stake = ZkKey::new(Fr::from(29u64));
        let note = Note {
            public_key: nf.to_public_key(),
            stake_public_key: stake.to_public_key(),
            ..note
        };
        let (sender, receiver) = oneshot::channel();
        nf.execute(PrepareLeadershipNullifier::<ZkKey>::new(
            sender,
            note,
            private.input().wallet.clone(),
        ))
        .await
        .unwrap();
        let (sender, result) = oneshot::channel();
        stake
            .execute(CompleteLeadershipWitness::<ZkKey>::new(
                sender,
                note,
                public,
                receiver.await.unwrap(),
                3,
            ))
            .await
            .unwrap();
        let witness = result.await.unwrap();
        assert_eq!(witness.input().wallet.nullifier_key, nf.nullifier_key());
        assert_eq!(
            witness.input().wallet.staking_secret_key,
            stake.nullifier_key()
        );
    }
}
