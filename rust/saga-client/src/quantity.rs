//! Quantities in their canonical form: minimal, lowercase, `0x`-prefixed hex.
//!
//! <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#33-canonical-form-normalization>

use serde::{Deserialize, Deserializer, de::Error};

pub fn parse(value: &str) -> Option<u64> {
    let digits = value.strip_prefix("0x")?;
    let canonical = !digits.is_empty()
        && (digits == "0" || !digits.starts_with('0'))
        && digits
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if !canonical {
        return None;
    }
    u64::from_str_radix(digits, 16).ok()
}

pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let value = String::deserialize(d)?;
    parse(&value).ok_or_else(|| D::Error::custom(format!("invalid quantity {value:?}")))
}

pub fn deserialize_option<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    deserialize(d).map(Some)
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn only_canonical_quantities_parse() {
        assert_eq!(parse("0x0"), Some(0));
        assert_eq!(parse("0x1a2b"), Some(0x1a2b));
        assert_eq!(parse("0xffffffffffffffff"), Some(u64::MAX));

        for invalid in [
            "",
            "0x",
            "1a",
            "0x01",
            "0x00",
            "0xAB",
            "0X1",
            "0x+1",
            "0x-1",
            "0x10000000000000000",
        ] {
            assert_eq!(parse(invalid), None, "{invalid}");
        }
    }
}
