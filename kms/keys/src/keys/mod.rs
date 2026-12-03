pub mod errors;
pub mod secured_key;

mod ed25519;
mod zk;

use lb_key_management_system_macros::KmsEnumKey;
use serde::Deserialize;
use zeroize::ZeroizeOnDrop;

pub use crate::keys::{
    ed25519::{
        ED25519_PUBLIC_KEY_SIZE, ED25519_SECRET_KEY_SIZE, ED25519_SIGNATURE_SIZE, Ed25519Key,
        PublicKey as Ed25519PublicKey, SharedKey, Signature as Ed25519Signature,
        UnsecuredEd25519Key, UnverifiedPublicKey as UnverifiedEd25519PublicKey,
        UnverifiedX25519PublicKey, X25519PrivateKey,
    },
    zk::{
        PK0, PublicKey as ZkPublicKey, UnsecuredZkKey, ZkKey, ZkRawKey, ZkTransferPayload,
        kdf_public_key,
    },
};

/// Entity that gathers all keys provided by the KMS crate.
///
/// Works as a [`SecuredKey`] over [`Encoding`], delegating requests to the
/// appropriate key.
#[derive(Deserialize, ZeroizeOnDrop, PartialEq, Eq, Clone, Debug, KmsEnumKey)]
#[cfg_attr(feature = "unsafe", derive(serde::Serialize))]
pub enum Key {
    Ed25519(Ed25519Key),
    Zk(ZkKey),
    ZkRaw(ZkRawKey),
}

impl From<Ed25519Key> for Key {
    fn from(value: Ed25519Key) -> Self {
        Self::Ed25519(value)
    }
}

impl From<ZkKey> for Key {
    fn from(value: ZkKey) -> Self {
        Self::Zk(value)
    }
}

impl From<ZkRawKey> for Key {
    fn from(value: ZkRawKey) -> Self {
        Self::ZkRaw(value)
    }
}

#[cfg(test)]
mod dispatch_tests {
    use std::{
        marker::PhantomData,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    use rand::rngs::OsRng;

    use super::{
        Ed25519Key, Key, KeyOperators, ZkKey, ZkRawKey, errors::KeyError,
        secured_key::SecureKeyOperator,
    };

    #[derive(Debug)]
    struct TestOperator<K> {
        secret: &'static str,
        marker: PhantomData<K>,
    }

    #[async_trait::async_trait]
    impl<K: Send + Sync> SecureKeyOperator for TestOperator<K> {
        type Key = K;
        type Error = KeyError;

        async fn execute(self: Box<Self>, _key: &K) -> Result<(), KeyError> {
            assert_eq!(self.secret, "operator-private-payload");
            Ok(())
        }
    }

    fn operator<K>() -> TestOperator<K> {
        TestOperator {
            secret: "operator-private-payload",
            marker: PhantomData,
        }
    }

    fn complete<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("test operator must complete immediately"),
        }
    }

    #[test]
    #[expect(
        clippy::type_complexity,
        reason = "The fixture pairs each operator variant with its constructor"
    )]
    fn incompatible_operator_errors_contain_only_variant_names() {
        let keys = [
            ("Ed25519", Key::Ed25519(Ed25519Key::generate(&mut OsRng))),
            ("Zk", Key::Zk(ZkKey::new(123_456_789u64.into()))),
            ("ZkRaw", Key::ZkRaw(ZkRawKey::new(987_654_321u64.into()))),
        ];
        let operators: [(&str, fn() -> KeyOperators); 3] = [
            ("Ed25519", || {
                KeyOperators::Ed25519(Box::new(operator::<Ed25519Key>()))
            }),
            ("Zk", || KeyOperators::Zk(Box::new(operator::<ZkKey>()))),
            ("ZkRaw", || {
                KeyOperators::ZkRaw(Box::new(operator::<ZkRawKey>()))
            }),
        ];
        for (key_name, key) in &keys {
            let key_debug = format!("{key:?}");
            for (operator_name, make_operator) in operators {
                let result = complete(Box::new(make_operator()).execute(key));
                if operator_name == *key_name {
                    assert!(result.is_ok());
                } else {
                    let error = result.unwrap_err();
                    assert!(!format!("{error:?}").contains("operator-private-payload"));
                    assert!(!format!("{error:?}").contains(&key_debug));
                    assert!(
                        matches!(error, KeyError::UnsupportedKeyOperator { operator, key } if operator == operator_name && key == *key_name)
                    );
                }
            }
        }
    }

    #[cfg(feature = "unsafe")]
    #[test]
    fn incompatible_operator_errors_do_not_include_raw_key_debug() {
        let key = Key::ZkRaw(ZkRawKey::new(987_654_321u64.into()));
        let key_debug = format!("{key:?}");
        let error =
            complete(Box::new(KeyOperators::Zk(Box::new(operator::<ZkKey>()))).execute(&key))
                .unwrap_err();
        assert!(!format!("{error:?}").contains(&key_debug));
    }
}
