//! Manifest signatures.
//!
//! <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#91-scheme-implemented>

use ed25519_dalek::Signature;
use k256::ecdsa::signature::hazmat::PrehashVerifier;
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// A key that a manifest must be signed by. The algorithm follows from the key's length.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicKey {
    /// A 32-byte Ed25519 key.
    Ed25519(ed25519_dalek::VerifyingKey),
    /// A secp256k1 key, compressed (33 bytes) or not (65 bytes).
    Secp256k1(k256::ecdsa::VerifyingKey),
}

impl PublicKey {
    /// Parses a hex-encoded key, with or without `0x`.
    pub fn parse(hex: &str) -> Option<Self> {
        let bytes = hex::decode(hex.strip_prefix("0x").unwrap_or(hex)).ok()?;
        match bytes.len() {
            32 => ed25519_dalek::VerifyingKey::from_bytes(&bytes.try_into().ok()?)
                .ok()
                .map(Self::Ed25519),
            33 | 65 => k256::ecdsa::VerifyingKey::from_sec1_bytes(&bytes)
                .ok()
                .map(Self::Secp256k1),
            _ => None,
        }
    }

    fn algorithm(&self) -> &'static str {
        match self {
            Self::Ed25519(_) => "ed25519",
            Self::Secp256k1(_) => "secp256k1",
        }
    }

    /// Whether `signature`, hex-encoded, is this key's signature of `manifest`.
    fn verifies(&self, manifest: &[u8], signature: &str) -> bool {
        let Some(bytes) = decode::<64>(signature) else {
            return false;
        };
        match self {
            Self::Ed25519(key) => key
                .verify_strict(manifest, &Signature::from_bytes(&bytes))
                .is_ok(),
            // ECDSA signs a digest: SHA-256 applied twice to the manifest. Signatures must be low-S.
            Self::Secp256k1(key) => {
                let digest = Sha256::digest(Sha256::digest(manifest));
                k256::ecdsa::Signature::from_slice(&bytes)
                    .is_ok_and(|signature| key.verify_prehash(&digest, &signature).is_ok())
            }
        }
    }
}

/// `index.json.sigs`. Entries of other algorithms may have any shape.
#[derive(Deserialize)]
struct Envelope {
    signatures: Vec<serde_json::Value>,
}

/// Whether the envelope holds a signature of `manifest` by any of `keys`.
///
/// The `publicKey` field of an entry is only informative: a signature either verifies against one
/// of the caller's keys or doesn't. Entries of algorithms this reader doesn't know are skipped.
pub fn verify_envelope(keys: &[PublicKey], manifest: &[u8], envelope: &[u8]) -> bool {
    let Ok(envelope) = serde_json::from_slice::<Envelope>(envelope) else {
        return false;
    };
    keys.iter().any(|key| {
        envelope
            .signatures
            .iter()
            .filter(|entry| entry["alg"] == key.algorithm())
            .filter_map(|entry| entry["signature"].as_str())
            .any(|signature| key.verifies(manifest, signature))
    })
}

/// Whether the bare signature in `index.json.sig`, which is always Ed25519, is a signature of
/// `manifest` by any of `keys`.
pub fn verify_bare(keys: &[PublicKey], manifest: &[u8], signature: &[u8]) -> bool {
    let Ok(signature) = std::str::from_utf8(signature) else {
        return false;
    };
    keys.iter()
        .filter(|key| matches!(key, PublicKey::Ed25519(_)))
        .any(|key| key.verifies(manifest, signature.trim()))
}

fn decode<const N: usize>(value: &str) -> Option<[u8; N]> {
    let mut bytes = [0; N];
    hex::decode_to_slice(value.strip_prefix("0x").unwrap_or(value), &mut bytes).ok()?;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signer, SigningKey};
    use k256::ecdsa::signature::hazmat::PrehashSigner;
    use serde_json::json;

    use super::*;

    const MANIFEST: &[u8] = b"manifest";

    fn ed25519(seed: u8) -> (SigningKey, PublicKey) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let public = PublicKey::Ed25519(key.verifying_key());
        (key, public)
    }

    fn sign(key: &SigningKey, message: &[u8]) -> String {
        format!("0x{}", hex::encode(key.sign(message).to_bytes()))
    }

    fn secp256k1(seed: u8) -> (k256::ecdsa::SigningKey, PublicKey) {
        let key = k256::ecdsa::SigningKey::from_slice(&[seed; 32]).unwrap();
        let public = PublicKey::Secp256k1(*key.verifying_key());
        (key, public)
    }

    fn sign_secp256k1(key: &k256::ecdsa::SigningKey, message: &[u8]) -> String {
        let digest = Sha256::digest(Sha256::digest(message));
        let signature: k256::ecdsa::Signature = key.sign_prehash(&digest).unwrap();
        format!("0x{}", hex::encode(signature.to_bytes()))
    }

    fn envelope(entries: &serde_json::Value) -> Vec<u8> {
        json!({ "signatures": entries }).to_string().into_bytes()
    }

    #[test]
    fn accepts_only_the_pinned_key() {
        let (_, key) = ed25519(1);
        let (other_secret, other) = ed25519(2);
        let signature = sign(&other_secret, MANIFEST);

        // The entry claims the pinned key, but another one made the signature.
        let forged =
            envelope(&json!([{ "alg": "ed25519", "publicKey": "0x", "signature": signature }]));
        assert!(!verify_envelope(
            std::slice::from_ref(&key),
            MANIFEST,
            &forged
        ));
        assert!(verify_envelope(
            std::slice::from_ref(&other),
            MANIFEST,
            &forged
        ));

        assert!(!verify_bare(
            std::slice::from_ref(&key),
            MANIFEST,
            signature.as_bytes()
        ));
        assert!(verify_bare(
            std::slice::from_ref(&other),
            MANIFEST,
            signature.as_bytes()
        ));
        assert!(!verify_bare(&[other], b"changed", signature.as_bytes()));
    }

    #[test]
    fn verifies_secp256k1_over_the_double_hash() {
        let (secret, key) = secp256k1(1);
        let valid = envelope(
            &json!([{ "alg": "secp256k1", "signature": sign_secp256k1(&secret, MANIFEST) }]),
        );
        assert!(verify_envelope(
            std::slice::from_ref(&key),
            MANIFEST,
            &valid
        ));
        assert!(!verify_envelope(
            std::slice::from_ref(&key),
            b"changed",
            &valid
        ));

        // A signature over a single SHA-256 is not the scheme.
        let digest = Sha256::digest(MANIFEST);
        let single: k256::ecdsa::Signature = secret.sign_prehash(&digest).unwrap();
        let single = envelope(
            &json!([{ "alg": "secp256k1", "signature": format!("0x{}", hex::encode(single.to_bytes())) }]),
        );
        assert!(!verify_envelope(&[key], MANIFEST, &single));
    }

    #[test]
    fn any_pinned_key_is_enough() {
        let (_, unused) = ed25519(1);
        let (secret, key) = secp256k1(2);
        let envelope = envelope(
            &json!([{ "alg": "secp256k1", "signature": sign_secp256k1(&secret, MANIFEST) }]),
        );
        assert!(verify_envelope(&[unused.clone(), key], MANIFEST, &envelope));
        assert!(!verify_envelope(&[unused], MANIFEST, &envelope));
    }

    #[test]
    fn a_key_only_checks_signatures_of_its_algorithm() {
        let (secret, key) = secp256k1(1);
        let signature = sign_secp256k1(&secret, MANIFEST);
        let mislabelled = envelope(&json!([{ "alg": "ed25519", "signature": signature }]));
        assert!(!verify_envelope(
            std::slice::from_ref(&key),
            MANIFEST,
            &mislabelled
        ));
        // The bare file is Ed25519.
        assert!(!verify_bare(&[key], MANIFEST, signature.as_bytes()));
    }

    #[test]
    fn skips_entries_it_cannot_use() {
        let (secret, key) = ed25519(1);
        let envelope = envelope(&json!([
            { "alg": "future", "keys": [1, 2] },
            "not an object",
            { "alg": "ed25519", "signature": "0x1234" },
            { "alg": "ed25519", "signature": sign(&secret, MANIFEST) },
        ]));
        assert!(verify_envelope(
            std::slice::from_ref(&key),
            MANIFEST,
            &envelope
        ));
        assert!(!verify_envelope(&[key], MANIFEST, b"{}"));
    }

    #[test]
    fn parses_keys_by_length() {
        let (_, ed) = ed25519(1);
        let PublicKey::Ed25519(ed) = ed else {
            unreachable!()
        };
        let ed = hex::encode(ed.to_bytes());
        assert!(matches!(PublicKey::parse(&ed), Some(PublicKey::Ed25519(_))));
        assert!(matches!(
            PublicKey::parse(&format!("0x{ed}")),
            Some(PublicKey::Ed25519(_))
        ));

        let (secret, _) = secp256k1(1);
        let point = secret.verifying_key().to_encoded_point(true);
        assert!(matches!(
            PublicKey::parse(&hex::encode(point.as_bytes())),
            Some(PublicKey::Secp256k1(_))
        ));
        let point = secret.verifying_key().to_encoded_point(false);
        assert!(matches!(
            PublicKey::parse(&hex::encode(point.as_bytes())),
            Some(PublicKey::Secp256k1(_))
        ));

        assert!(PublicKey::parse("0x1234").is_none());
        assert!(PublicKey::parse(&"ab".repeat(33)).is_none()); // not a curve point
    }
}
