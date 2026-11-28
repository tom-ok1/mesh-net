//! Random and truncated frames never panic, and what decodes re-encodes to the same
//! bytes.

use std::num::NonZeroU64;

use messaging_wire::{ChannelId, ChannelStamp, Class, Data, Frame, NodeId, Payload, RequestId};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *state >> 33
}

fn below(state: &mut u64, n: usize) -> Result<usize, Box<dyn std::error::Error>> {
    Ok(usize::try_from(lcg(state))? % n)
}

#[test]
fn random_and_mutated_frames_roundtrip_or_fail() -> TestResult {
    let base = Frame::Data(Data {
        src: NodeId::from_bytes([1; 32]),
        dst: NodeId::from_bytes([2; 32]),
        ttl: 9,
        class: Class::Request {
            id: RequestId::from_raw(u64::MAX),
            remaining_ms: u64::MAX,
        },
        channel: Some(ChannelStamp {
            id: ChannelId::from_bytes([3; 16]),
            run: u64::MAX,
            number: NonZeroU64::MAX,
        }),
        payload: Payload::new(vec![7; 40])?,
    })
    .encode();
    for cut in 0..base.len() {
        if let Ok(f) = Frame::decode(&base[..cut]) {
            assert_eq!(f.encode(), &base[..cut], "cut {cut}");
        }
    }
    let mut s = 1u64;
    for _ in 0..2_000_000 {
        let mut bytes = base.clone();
        let flips = below(&mut s, 4)? + 1;
        for _ in 0..flips {
            let i = below(&mut s, bytes.len())?;
            bytes[i] = lcg(&mut s).to_le_bytes()[0];
        }
        let cut = below(&mut s, bytes.len() + 1)?;
        let bytes = &bytes[..cut];
        if let Ok(f) = Frame::decode(bytes) {
            assert_eq!(f.encode(), bytes, "{bytes:?}");
        }
    }
    Ok(())
}
