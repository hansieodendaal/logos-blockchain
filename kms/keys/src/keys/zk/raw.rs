use core::{
    convert::Infallible,
    fmt::{self, Debug, Formatter},
};
use std::hash::{Hash, Hasher};

use lb_groth16::Fr;
use serde::Deserialize;
use zeroize::ZeroizeOnDrop;

use super::{PublicKey, UnsecuredZkKey, kdf_public_key};
use crate::keys::{errors::KeyError, secured_key::SecuredKey};

/// A ZK secret used as is, such as a nullifier or staking secret key. It
/// cannot spend notes.
#[derive(Deserialize, ZeroizeOnDrop, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "unsafe", derive(serde::Serialize))]
pub struct ZkRawKey(UnsecuredZkKey);

impl ZkRawKey {
    #[must_use]
    pub const fn new(secret: Fr) -> Self {
        Self(UnsecuredZkKey::new(secret))
    }

    #[must_use]
    pub const fn as_fr(&self) -> &Fr {
        self.0.as_fr()
    }

    #[must_use]
    pub fn to_public_key(&self) -> PublicKey {
        kdf_public_key(self.as_fr())
    }
}

impl Hash for ZkRawKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.to_public_key().hash(state);
    }
}

impl Debug for ZkRawKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        #[cfg(feature = "unsafe")]
        write!(f, "ZkRawKey({:?})", self.0)?;

        #[cfg(not(feature = "unsafe"))]
        write!(f, "ZkRawKey(<redacted>)")?;

        Ok(())
    }
}

#[async_trait::async_trait]
impl SecuredKey for ZkRawKey {
    // It signs nothing.
    type Payload = Infallible;
    type Signature = Infallible;
    type PublicKey = PublicKey;
    type Error = KeyError;

    fn sign(&self, _payload: &Self::Payload) -> Result<Self::Signature, Self::Error> {
        Err(KeyError::UnsupportedKey("A raw key cannot sign".into()))
    }

    fn sign_multiple(
        _keys: &[&Self],
        _payload: &Self::Payload,
    ) -> Result<Self::Signature, Self::Error> {
        Err(KeyError::UnsupportedKey("A raw key cannot sign".into()))
    }

    fn as_public_key(&self) -> Self::PublicKey {
        self.to_public_key()
    }
}

#[cfg(test)]
mod tests {
    use lb_zktransfer::ZkTransferWitnessBuilder;

    use super::*;
    use crate::keys::{Key, PayloadEncoding, ZkKey};

    #[test]
    fn the_raw_key_of_a_spending_key_has_its_public_key() {
        let spending = ZkKey::new(Fr::from(7u64));
        let raw = spending.raw_key();
        assert_eq!(*raw.as_fr(), spending.nullifier_key());
        assert_eq!(raw.to_public_key(), spending.to_public_key());
    }

    #[test]
    fn directly_imported_key_uses_its_secret_without_derivation() {
        let secret = Fr::from(123u64);
        let raw = ZkRawKey::new(secret);
        assert_eq!(raw.to_public_key(), kdf_public_key(&secret));
        assert_ne!(raw.to_public_key(), ZkKey::new(secret).to_public_key());
    }

    #[test]
    fn raw_key_cannot_sign_transfers_alone_or_with_spending_keys() {
        let spending = Key::Zk(ZkKey::new(Fr::from(7u64)));
        let raw = Key::ZkRaw(ZkRawKey::new(Fr::from(9u64)));
        let payload = PayloadEncoding::Zk(ZkTransferWitnessBuilder::new(
            Fr::from(0u64),
            Fr::from(0u64),
        ));
        assert!(raw.sign(&payload).is_err());
        assert!(Key::sign_multiple(&[&spending, &raw], &payload).is_err());
        assert!(Key::sign_multiple(&[&raw, &raw], &payload).is_err());
    }

    #[cfg(not(feature = "unsafe"))]
    #[test]
    fn debug_redacts_raw_secret() {
        assert_eq!(
            format!("{:?}", ZkRawKey::new(Fr::from(123u64))),
            "ZkRawKey(<redacted>)"
        );
    }
}
