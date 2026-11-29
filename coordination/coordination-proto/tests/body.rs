//! The typed entry's body format (docs/adr/0027): one protobuf message in its binary
//! encoding, a field that holds its default written as nothing, and protobuf's
//! compatibility rules.

use coordination_proto::{BodyError, decode_body, encode_body};

#[derive(Clone, PartialEq, prost::Message)]
struct Drone {
    #[prost(double, tag = "1")]
    lat: f64,
    #[prost(double, tag = "2")]
    lon: f64,
    #[prost(float, tag = "3")]
    battery: f32,
    #[prost(string, tag = "4")]
    name: String,
    #[prost(bool, tag = "5")]
    armed: bool,
    #[prost(bytes = "vec", tag = "6")]
    legs: Vec<u8>,
    #[prost(uint32, tag = "7")]
    altitude: u32,
}

fn sample() -> Drone {
    Drone {
        lat: 1.5,
        lon: -2.25,
        battery: 0.5,
        name: "a".to_owned(),
        armed: true,
        legs: vec![1, 2],
        altitude: 300,
    }
}

/// The sample's bytes, written out by hand from the protobuf encoding spec, so that
/// an upgrade of prost cannot change the format unseen.
const SAMPLE: &[u8] = &[
    0x09, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f, // 1 lat, fixed64: 1.5
    0x11, 0, 0, 0, 0, 0, 0, 0x02, 0xc0, // 2 lon, fixed64: -2.25
    0x1d, 0, 0, 0, 0x3f, // 3 battery, fixed32: 0.5
    0x22, 0x01, b'a', // 4 name, length 1: "a"
    0x28, 0x01, // 5 armed, varint: true
    0x32, 0x02, 0x01, 0x02, // 6 legs, length 2: [1, 2]
    0x38, 0xac, 0x02, // 7 altitude, varint: 300
];

/// Where each field of [`SAMPLE`] ends.
const FIELD_ENDS: [usize; 7] = [9, 18, 23, 26, 28, 32, 35];

#[test]
fn a_sample_body_has_the_golden_bytes() -> Result<(), BodyError> {
    assert_eq!(encode_body(&sample()), SAMPLE);
    assert_eq!(decode_body::<Drone>(SAMPLE)?, sample());
    Ok(())
}

#[test]
fn unit_and_a_message_whose_fields_are_all_default_encode_to_zero_bytes() {
    assert!(encode_body(&()).is_empty());
    assert!(encode_body(&Drone::default()).is_empty());
    let defaults = Drone {
        lat: 0.0,
        lon: 0.0,
        battery: 0.0,
        name: String::new(),
        armed: false,
        legs: Vec::new(),
        altitude: 0,
    };
    assert!(encode_body(&defaults).is_empty());
}

#[test]
fn empty_bytes_decode_as_the_default_message() -> Result<(), BodyError> {
    decode_body::<()>(&[])?;
    assert_eq!(decode_body::<Drone>(&[])?, Drone::default());
    assert_eq!(decode_body::<u32>(&[])?, 0);
    Ok(())
}

#[derive(Clone, PartialEq, prost::Message)]
struct DroneV1 {
    #[prost(double, tag = "1")]
    lat: f64,
    #[prost(double, tag = "2")]
    lon: f64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct DroneV2 {
    #[prost(double, tag = "1")]
    lat: f64,
    #[prost(double, tag = "2")]
    lon: f64,
    #[prost(float, optional, tag = "3")]
    battery: Option<f32>,
    #[prost(bytes = "vec", tag = "6")]
    legs: Vec<u8>,
}

#[test]
fn a_body_with_a_field_more_decodes_as_the_older_type() -> Result<(), BodyError> {
    let newer = encode_body(&DroneV2 {
        lat: 1.0,
        lon: 2.0,
        battery: Some(0.5),
        legs: vec![3],
    });
    assert_eq!(
        decode_body::<DroneV1>(&newer)?,
        DroneV1 { lat: 1.0, lon: 2.0 }
    );
    Ok(())
}

#[test]
fn a_body_without_a_field_decodes_as_the_newer_type_with_its_default() -> Result<(), BodyError> {
    let older = encode_body(&DroneV1 { lat: 1.0, lon: 2.0 });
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

#[derive(Clone, PartialEq, prost::Message)]
struct Retyped {
    #[prost(string, tag = "1")]
    lat: String,
}

#[test]
fn a_field_number_read_as_another_wire_type_is_an_error() {
    let retyped = encode_body(&Retyped {
        lat: "north".to_owned(),
    });
    assert!(decode_body::<DroneV1>(&retyped).is_err());
}

#[test]
fn a_body_cut_inside_a_field_is_an_error_and_cut_between_fields_decodes_as_fewer_fields() {
    for len in 0..SAMPLE.len() {
        let cut = decode_body::<Drone>(SAMPLE.get(..len).unwrap_or_default());
        if len == 0 || FIELD_ENDS.contains(&len) {
            assert!(cut.is_ok_and(|d| d != sample()), "cut to {len}");
        } else {
            assert!(cut.is_err(), "cut to {len}");
        }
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
            altitude in any::<u32>(),
        ) {
            let drone = Drone { lat, lon, battery, name, armed, legs, altitude };
            let bytes = encode_body(&drone);
            prop_assert_eq!(decode_body::<Drone>(&bytes).unwrap(), drone);
        }
    }
}
