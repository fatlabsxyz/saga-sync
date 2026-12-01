use ed25519_dalek::{Signature, VerifyingKey};
use serde::Deserialize;

/// `index.json.sigs`. Entries of other algorithms may have any shape.
#[derive(Deserialize)]
struct Envelope {
    signatures: Vec<serde_json::Value>,
}

pub fn parse_public_key(hex: &str) -> Option<VerifyingKey> {
    VerifyingKey::from_bytes(&decode(hex)?).ok()
}

/// Whether an Ed25519 signature in the envelope is `key`'s signature of `manifest`.
///
/// The `publicKey` field of an entry is only informative: a signature either verifies against the
/// caller's key or doesn't.
pub fn verify_envelope(key: &VerifyingKey, manifest: &[u8], envelope: &[u8]) -> bool {
    let Ok(envelope) = serde_json::from_slice::<Envelope>(envelope) else {
        return false;
    };
    envelope
        .signatures
        .iter()
        .filter(|entry| entry["alg"] == "ed25519")
        .filter_map(|entry| entry["signature"].as_str())
        .any(|signature| verify(key, manifest, signature))
}

/// Whether the bare signature in `index.json.sig` is `key`'s signature of `manifest`.
pub fn verify_bare(key: &VerifyingKey, manifest: &[u8], signature: &[u8]) -> bool {
    std::str::from_utf8(signature).is_ok_and(|signature| verify(key, manifest, signature.trim()))
}

fn verify(key: &VerifyingKey, manifest: &[u8], signature: &str) -> bool {
    decode(signature).is_some_and(|bytes| {
        key.verify_strict(manifest, &Signature::from_bytes(&bytes))
            .is_ok()
    })
}

fn decode<const N: usize>(value: &str) -> Option<[u8; N]> {
    let mut bytes = [0; N];
    hex::decode_to_slice(value.strip_prefix("0x").unwrap_or(value), &mut bytes).ok()?;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signer, SigningKey};
    use serde_json::json;

    use super::*;

    const MANIFEST: &[u8] = b"manifest";

    fn sign(key: &SigningKey, message: &[u8]) -> String {
        format!("0x{}", hex::encode(key.sign(message).to_bytes()))
    }

    #[test]
    fn accepts_only_the_pinned_key() {
        let key = SigningKey::from_bytes(&[1; 32]);
        let other = SigningKey::from_bytes(&[2; 32]);
        let signature = sign(&other, MANIFEST);

        // The entry claims the pinned key, but another one made the signature.
        let forged = json!({ "signatures": [{
            "alg": "ed25519",
            "publicKey": hex::encode(key.verifying_key().to_bytes()),
            "signature": signature,
        }]})
        .to_string();
        assert!(!verify_envelope(
            &key.verifying_key(),
            MANIFEST,
            forged.as_bytes()
        ));
        assert!(verify_envelope(
            &other.verifying_key(),
            MANIFEST,
            forged.as_bytes()
        ));

        assert!(!verify_bare(
            &key.verifying_key(),
            MANIFEST,
            signature.as_bytes()
        ));
        assert!(verify_bare(
            &other.verifying_key(),
            MANIFEST,
            signature.as_bytes()
        ));
        assert!(!verify_bare(
            &other.verifying_key(),
            b"changed",
            signature.as_bytes()
        ));
    }

    #[test]
    fn skips_entries_it_cannot_use() {
        let key = SigningKey::from_bytes(&[1; 32]);
        let envelope = json!({ "signatures": [
            { "alg": "future", "keys": [1, 2] },
            "not an object",
            { "alg": "ed25519", "signature": "0x1234" },
            { "alg": "ed25519", "signature": sign(&key, MANIFEST) },
        ]})
        .to_string();
        assert!(verify_envelope(
            &key.verifying_key(),
            MANIFEST,
            envelope.as_bytes()
        ));
        assert!(!verify_envelope(&key.verifying_key(), MANIFEST, b"{}"));
    }

    #[test]
    fn parses_public_keys_with_or_without_prefix() {
        let hex = hex::encode(SigningKey::from_bytes(&[1; 32]).verifying_key().to_bytes());
        assert!(parse_public_key(&hex).is_some());
        assert!(parse_public_key(&format!("0x{hex}")).is_some());
        assert!(parse_public_key("0x1234").is_none());
    }
}
