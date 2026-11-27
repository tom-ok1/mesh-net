//! The typed entry's body format (docs/adr/0014, Bodies are derived): one CBOR item,
//! a struct as a map keyed by field name, and the three compatibility rules.

use coordination_proto::{BodyError, decode_body, encode_body};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Drone {
    lat: f64,
    lon: f64,
    battery: f32,
    name: String,
    armed: bool,
    legs: Vec<u8>,
}

fn sample() -> Drone {
    Drone {
        lat: 1.5,
        lon: -2.25,
        battery: 0.5,
        name: "a".to_owned(),
        armed: true,
        legs: vec![1, 2],
    }
}

/// The sample's bytes, written out by hand from RFC 8949, so that an upgrade of the
/// CBOR crate cannot change the format unseen.
const SAMPLE: &[u8] = &[
    0xa6, // map of 6
    0x63, b'l', b'a', b't', 0xf9, 0x3e, 0x00, // "lat": 1.5 as a half float
    0x63, b'l', b'o', b'n', 0xf9, 0xc0, 0x80, // "lon": -2.25 as a half float
    0x67, b'b', b'a', b't', b't', b'e', b'r', b'y', 0xf9, 0x38, 0x00, // "battery": 0.5
    0x64, b'n', b'a', b'm', b'e', 0x61, b'a', // "name": "a"
    0x65, b'a', b'r', b'm', b'e', b'd', 0xf5, // "armed": true
    0x64, b'l', b'e', b'g', b's', 0x82, 0x01, 0x02, // "legs": [1, 2]
];

#[test]
fn a_sample_body_has_the_golden_bytes() -> Result<(), BodyError> {
    assert_eq!(encode_body(&sample())?, SAMPLE);
    assert_eq!(decode_body::<Drone>(SAMPLE)?, sample());
    Ok(())
}

#[test]
fn unit_is_one_item_and_never_empty() -> Result<(), BodyError> {
    let bytes = encode_body(&())?;
    assert_eq!(bytes, [0xf6]);
    decode_body::<()>(&bytes)?;
    assert!(decode_body::<()>(&[]).is_err());
    Ok(())
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct DroneV1 {
    lat: f64,
    lon: f64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct DroneV2 {
    lat: f64,
    lon: f64,
    battery: Option<f32>,
    #[serde(default)]
    legs: Vec<u8>,
}

#[test]
fn a_body_with_a_field_more_decodes_as_the_older_type() -> Result<(), BodyError> {
    let newer = encode_body(&DroneV2 {
        lat: 1.0,
        lon: 2.0,
        battery: Some(0.5),
        legs: vec![3],
    })?;
    assert_eq!(
        decode_body::<DroneV1>(&newer)?,
        DroneV1 { lat: 1.0, lon: 2.0 }
    );
    Ok(())
}

#[test]
fn a_body_without_an_optional_or_defaulted_field_decodes_as_the_newer_type() -> Result<(), BodyError>
{
    let older = encode_body(&DroneV1 { lat: 1.0, lon: 2.0 })?;
    assert_eq!(
        decode_body::<DroneV2>(&older)?,
        DroneV2 {
            lat: 1.0,
            lon: 2.0,
            battery: None,
            legs: Vec::new(),
        }
    );
    Ok(())
}

#[test]
fn a_missing_required_field_and_the_wrong_type_are_errors() -> Result<(), BodyError> {
    let older = encode_body(&DroneV1 { lat: 1.0, lon: 2.0 })?;
    assert!(decode_body::<Drone>(&older).is_err());
    assert!(decode_body::<DroneV1>(&encode_body(&"text")?).is_err());
    Ok(())
}

#[test]
fn bytes_after_the_item_are_an_error() -> Result<(), BodyError> {
    let mut bytes = encode_body(&DroneV1 { lat: 1.0, lon: 2.0 })?;
    bytes.push(0x00);
    let error = decode_body::<DroneV1>(&bytes).err();
    assert_eq!(error, Some(BodyError::new("1 bytes follow the body")));
    let mut two = encode_body(&1u8)?;
    two.extend(encode_body(&2u8)?);
    assert!(decode_body::<u8>(&two).is_err());
    Ok(())
}

#[test]
fn a_truncated_body_is_an_error() {
    for len in 0..SAMPLE.len() {
        assert!(
            decode_body::<Drone>(SAMPLE.get(..len).unwrap_or_default()).is_err(),
            "cut to {len}"
        );
    }
}

mod prop {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        #[test]
        fn decode_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..200)) {
            let _ = decode_body::<Drone>(&bytes);
        }

        #[test]
        fn bodies_round_trip(
            lat in any::<f64>().prop_filter("not NaN", |v| !v.is_nan()),
            lon in any::<f64>().prop_filter("not NaN", |v| !v.is_nan()),
            battery in any::<f32>().prop_filter("not NaN", |v| !v.is_nan()),
            name in ".{0,20}",
            armed in any::<bool>(),
            legs in proptest::collection::vec(any::<u8>(), 0..20),
        ) {
            let drone = Drone { lat, lon, battery, name, armed, legs };
            let bytes = encode_body(&drone).unwrap();
            prop_assert_eq!(decode_body::<Drone>(&bytes).unwrap(), drone);
        }
    }
}
