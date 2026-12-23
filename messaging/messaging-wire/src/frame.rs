use crate::attachments::AttachmentTable;
use crate::error::{DecodeError, DecodeErrorKind};
use crate::member::MeshId;
use crate::reader::Reader;
use crate::types::{
    AttachmentId, ChannelId, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, NodeId, Pattern, PatternKind,
    Payload, RequestId, Signature, Subscriptions, Topic,
};
use std::num::NonZeroU64;

pub const VERSION: u8 = 8;

pub const MAX_FRAME_LEN: usize = 65_535;

const FRAME_HEADER_LEN: usize = 2;
const DATA_ADDRESS_LEN: usize = FRAME_HEADER_LEN + 2 * NodeId::LEN + 1;
pub(crate) const MAX_DATA_HEADER_LEN: usize =
    DATA_ADDRESS_LEN + 1 + 8 + 8 + 1 + ChannelId::LEN + 8 + 8;
pub(crate) const PUBLISH_HEADER_LEN: usize =
    FRAME_HEADER_LEN + NodeId::LEN + 8 + 1 + 1 + MAX_TOPIC_LEN + Signature::LEN;

const MAX_HELLO_LEN: usize = FRAME_HEADER_LEN + 1 + 2 + 4 + 12 + Offer::LEN;
const HELLO_HEARD: u8 = 1;
const HELLO_RELEASES: u8 = 2;
const HELLO_NAMES_ORIGIN: u8 = 4;
const HELLO_ECHOES: u8 = 8;
const KIND_HELLO: u8 = 1;
const KIND_LSA: u8 = 2;
const KIND_DATA: u8 = 3;
const KIND_PUBLISH: u8 = 5;
const KIND_LSA_REQUEST: u8 = 6;
const KIND_DRAINED: u8 = 7;

const CLASS_NOTIFICATION: u8 = 0;
const CLASS_REQUEST: u8 = 1;
const CLASS_RESPONSE: u8 = 2;

const LSA_SIGNING_TAG: &[u8] = b"mesh-lsa-v5";
const PUBLISH_SIGNING_TAG: &[u8] = b"mesh-publish-v2";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Hello(Hello),
    Lsa(Lsa),
    Data(Data),
    Publish(Publish),
    LsaRequest(LsaRequest),
    Drained(Round),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LsaRequest {
    pub origin: NodeId,
    pub held_seq: u64,
    pub held_run: u64,
    pub ttl: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    pub heard: bool,
    pub sent: u16,
    pub echo: Option<Echo>,
    pub origin: Option<Origin>,
    pub release: Option<Offer>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Echo {
    pub sent: u16,
    pub held_ms: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Origin {
    pub run: u64,
    pub attachment: AttachmentId,
}

impl Hello {
    fn encode_into(self, out: &mut Vec<u8>) {
        let release = self.release.filter(|_| self.heard);
        let flags = [
            (self.heard, HELLO_HEARD),
            (release.is_some(), HELLO_RELEASES),
            (self.origin.is_some(), HELLO_NAMES_ORIGIN),
            (self.echo.is_some(), HELLO_ECHOES),
        ];
        let set = flags.into_iter().filter(|(is_set, _)| *is_set);
        out.push(set.fold(0, |all, (_, flag)| all | flag));
        out.extend_from_slice(&self.sent.to_be_bytes());
        if let Some(Echo { sent, held_ms }) = self.echo {
            out.extend_from_slice(&sent.to_be_bytes());
            out.extend_from_slice(&held_ms.to_be_bytes());
        }
        if let Some(Origin { run, attachment }) = self.origin {
            out.extend_from_slice(&run.to_be_bytes());
            out.extend_from_slice(&attachment.as_raw().to_be_bytes());
        }
        out.extend(release.into_iter().flat_map(|offer| offer.0.to_be_bytes()));
    }

    fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let flags = r.u8()?;
        let has = |flag| flags & flag != 0;
        let is_known =
            flags & !(HELLO_HEARD | HELLO_RELEASES | HELLO_NAMES_ORIGIN | HELLO_ECHOES) == 0;
        if !is_known || (has(HELLO_RELEASES) && !has(HELLO_HEARD)) {
            return Err(DecodeError::new(DecodeErrorKind::InvalidHeardFlag(flags)));
        }
        let sent = r.u16()?;
        let echo = if has(HELLO_ECHOES) {
            Some(Echo {
                sent: r.u16()?,
                held_ms: r.u16()?,
            })
        } else {
            None
        };
        let origin = if has(HELLO_NAMES_ORIGIN) {
            Some(Origin {
                run: r.u64()?,
                attachment: AttachmentId::from_raw(r.u32()?),
            })
        } else {
            None
        };
        let release = has(HELLO_RELEASES).then(|| r.u32()).transpose()?;
        Ok(Self {
            heard: has(HELLO_HEARD),
            sent,
            echo,
            origin,
            release: release.map(Offer),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offer(u32);

impl Offer {
    const LEN: usize = 4;

    #[must_use]
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Round {
    pub lower: Offer,
    pub higher: Offer,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LsaBody {
    pub origin: NodeId,
    pub seq: u64,
    pub run: u64,
    pub attachments: AttachmentTable,
    pub subscriptions: Subscriptions,
}

impl LsaBody {
    #[must_use]
    pub fn signing_bytes(&self, mesh: &MeshId) -> Vec<u8> {
        let mut out = Vec::with_capacity(LSA_SIGNING_TAG.len() + MeshId::LEN + self.encoded_len());
        out.extend_from_slice(LSA_SIGNING_TAG);
        out.extend_from_slice(mesh.as_bytes());
        self.encode_into(&mut out);
        out
    }

    fn encoded_len(&self) -> usize {
        let patterns: usize = self
            .subscriptions
            .as_slice()
            .iter()
            .map(|p| 2 + p.as_bytes().len())
            .sum();
        NodeId::LEN + 8 + 8 + self.attachments.encoded_len() + 1 + patterns
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.origin.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.run.to_be_bytes());
        self.attachments.encode_into(out);
        out.push(u8::try_from(self.subscriptions.len()).unwrap_or(u8::MAX));
        for pattern in self.subscriptions.as_slice() {
            out.push(kind_code(pattern.kind()));
            out.push(u8::try_from(pattern.as_bytes().len()).unwrap_or(u8::MAX));
            out.extend_from_slice(pattern.as_bytes());
        }
    }

    fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let origin = NodeId::from_be_bytes(r.array()?);
        let seq = r.u64()?;
        let run = r.u64()?;
        let attachments = AttachmentTable::decode_from(r)?;
        let subscriptions = decode_subscriptions(r)?;
        Ok(Self {
            origin,
            seq,
            run,
            attachments,
            subscriptions,
        })
    }
}

fn decode_subscriptions(r: &mut Reader<'_>) -> Result<Subscriptions, DecodeError> {
    let count = r.u8()?;
    if usize::from(count) > MAX_SUBSCRIPTIONS {
        return Err(DecodeError::new(DecodeErrorKind::TooManyPatterns));
    }
    let mut patterns: Vec<Pattern> = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let kind = r.u8()?;
        let len = usize::from(r.u8()?);
        if len > MAX_TOPIC_LEN {
            return Err(DecodeError::new(DecodeErrorKind::InvalidPatternLength));
        }
        let bytes = r.take(len)?.to_vec();
        let pattern = match kind {
            0 => Pattern::exact(bytes),
            1 => Pattern::prefix(bytes),
            other => return Err(DecodeError::new(DecodeErrorKind::InvalidPatternKind(other))),
        }
        .map_err(|_| DecodeError::new(DecodeErrorKind::InvalidPatternLength))?;
        if patterns.last().is_some_and(|prev| *prev >= pattern) {
            return Err(DecodeError::new(DecodeErrorKind::PatternsNotCanonical));
        }
        patterns.push(pattern);
    }
    let count = patterns.len();
    let subscriptions = Subscriptions::new(patterns)
        .map_err(|_| DecodeError::new(DecodeErrorKind::TooManyPatterns))?;
    if subscriptions.len() != count {
        return Err(DecodeError::new(DecodeErrorKind::PatternsNotCanonical));
    }
    Ok(subscriptions)
}

fn kind_code(kind: PatternKind) -> u8 {
    match kind {
        PatternKind::Exact => 0,
        PatternKind::Prefix => 1,
    }
}

fn topic_len(topic: &Topic) -> u8 {
    u8::try_from(topic.as_bytes().len()).unwrap_or(u8::MAX)
}

fn decode_topic(r: &mut Reader<'_>) -> Result<Topic, DecodeError> {
    let len = usize::from(r.u8()?);
    if len == 0 || len > MAX_TOPIC_LEN {
        return Err(DecodeError::new(DecodeErrorKind::InvalidTopicLength));
    }
    Topic::new(r.take(len)?.to_vec())
        .map_err(|_| DecodeError::new(DecodeErrorKind::InvalidTopicLength))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lsa {
    pub lifetime_ms: u32,
    pub body: LsaBody,
    pub signature: Signature,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Data {
    pub src: NodeId,
    pub dst: NodeId,
    pub ttl: u8,
    pub class: Class,
    pub channel: Option<ChannelStamp>,
    pub payload: Payload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    Notification,
    Request { id: RequestId, remaining_ms: u64 },
    Response(RequestId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelStamp {
    pub id: ChannelId,
    pub run: u64,
    pub number: NonZeroU64,
}

impl Data {
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        self.header_len() + self.payload.as_bytes().len()
    }

    fn header_len(&self) -> usize {
        let class = match self.class {
            Class::Notification => 1,
            Class::Request { .. } => 1 + 8 + 8,
            Class::Response(_) => 1 + 8,
        };
        let channel = match self.channel {
            None => 1,
            Some(_) => 1 + ChannelId::LEN + 8 + 8,
        };
        DATA_ADDRESS_LEN + class + channel
    }

    fn encode_header_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.src.to_be_bytes());
        out.extend_from_slice(&self.dst.to_be_bytes());
        out.push(self.ttl);
        match self.class {
            Class::Notification => out.push(CLASS_NOTIFICATION),
            Class::Request { id, remaining_ms } => {
                out.push(CLASS_REQUEST);
                out.extend_from_slice(&id.as_raw().to_be_bytes());
                out.extend_from_slice(&remaining_ms.to_be_bytes());
            }
            Class::Response(id) => {
                out.push(CLASS_RESPONSE);
                out.extend_from_slice(&id.as_raw().to_be_bytes());
            }
        }
        match self.channel {
            None => out.push(0),
            Some(stamp) => {
                out.push(1);
                out.extend_from_slice(stamp.id.as_bytes());
                out.extend_from_slice(&stamp.run.to_be_bytes());
                out.extend_from_slice(&stamp.number.get().to_be_bytes());
            }
        }
    }

    fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let src = NodeId::from_be_bytes(r.array()?);
        let dst = NodeId::from_be_bytes(r.array()?);
        let ttl = r.u8()?;
        let class = match r.u8()? {
            CLASS_NOTIFICATION => Class::Notification,
            CLASS_REQUEST => {
                let id = RequestId::from_raw(r.u64()?);
                let remaining_ms = r.u64()?;
                Class::Request { id, remaining_ms }
            }
            CLASS_RESPONSE => Class::Response(RequestId::from_raw(r.u64()?)),
            other => return Err(DecodeError::new(DecodeErrorKind::InvalidClass(other))),
        };
        let channel = match r.u8()? {
            0 => None,
            1 => {
                let id = ChannelId::from_bytes(r.array()?);
                let run = r.u64()?;
                let number = NonZeroU64::new(r.u64()?)
                    .ok_or_else(|| DecodeError::new(DecodeErrorKind::ZeroChannelNumber))?;
                Some(ChannelStamp { id, run, number })
            }
            flag => return Err(DecodeError::new(DecodeErrorKind::InvalidChannelFlag(flag))),
        };
        let payload = Payload::new(r.take_rest().to_vec())
            .map_err(|_| DecodeError::new(DecodeErrorKind::TooLong))?;
        Ok(Self {
            src,
            dst,
            ttl,
            class,
            channel,
            payload,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PublishBody {
    pub origin: NodeId,
    pub seq: u64,
    pub topic: Topic,
    pub payload: Payload,
}

impl PublishBody {
    #[must_use]
    pub fn signing_bytes(&self, mesh: &MeshId) -> Vec<u8> {
        let topic = self.topic.as_bytes();
        let payload = self.payload.as_bytes();
        let mut out = Vec::with_capacity(
            PUBLISH_SIGNING_TAG.len()
                + MeshId::LEN
                + NodeId::LEN
                + 8
                + 1
                + topic.len()
                + payload.len(),
        );
        out.extend_from_slice(PUBLISH_SIGNING_TAG);
        out.extend_from_slice(mesh.as_bytes());
        out.extend_from_slice(&self.origin.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.push(topic_len(&self.topic));
        out.extend_from_slice(topic);
        out.extend_from_slice(payload);
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub ttl: u8,
    pub body: PublishBody,
    pub signature: Signature,
}

impl Publish {
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        PUBLISH_HEADER_LEN - MAX_TOPIC_LEN
            + self.body.topic.as_bytes().len()
            + self.body.payload.as_bytes().len()
    }
}

impl Frame {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Frame::Hello(hello) => {
                let mut out = header(KIND_HELLO, MAX_HELLO_LEN);
                hello.encode_into(&mut out);
                out
            }
            Frame::Lsa(lsa) => {
                let mut out = header(
                    KIND_LSA,
                    FRAME_HEADER_LEN + 4 + lsa.body.encoded_len() + Signature::LEN,
                );
                out.extend_from_slice(&lsa.lifetime_ms.to_be_bytes());
                lsa.body.encode_into(&mut out);
                out.extend_from_slice(lsa.signature.as_bytes());
                out
            }
            Frame::Data(data) => {
                let mut out = header(KIND_DATA, data.header_len() + data.payload.as_bytes().len());
                data.encode_header_into(&mut out);
                out.extend_from_slice(data.payload.as_bytes());
                out
            }
            Frame::LsaRequest(request) => {
                let mut out = header(KIND_LSA_REQUEST, FRAME_HEADER_LEN + NodeId::LEN + 8 + 8 + 1);
                out.extend_from_slice(&request.origin.to_be_bytes());
                out.extend_from_slice(&request.held_seq.to_be_bytes());
                out.extend_from_slice(&request.held_run.to_be_bytes());
                out.push(request.ttl);
                out
            }
            Frame::Drained(round) => {
                let mut out = header(KIND_DRAINED, FRAME_HEADER_LEN + 2 * Offer::LEN);
                out.extend_from_slice(&round.lower.0.to_be_bytes());
                out.extend_from_slice(&round.higher.0.to_be_bytes());
                out
            }
            Frame::Publish(publish) => {
                let topic = publish.body.topic.as_bytes();
                let payload = publish.body.payload.as_bytes();
                let mut out = header(
                    KIND_PUBLISH,
                    PUBLISH_HEADER_LEN - MAX_TOPIC_LEN + topic.len() + payload.len(),
                );
                out.extend_from_slice(&publish.body.origin.to_be_bytes());
                out.extend_from_slice(&publish.body.seq.to_be_bytes());
                out.push(publish.ttl);
                out.push(topic_len(&publish.body.topic));
                out.extend_from_slice(topic);
                out.extend_from_slice(publish.signature.as_bytes());
                out.extend_from_slice(payload);
                out
            }
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        if bytes.len() > MAX_FRAME_LEN {
            return Err(DecodeError::new(DecodeErrorKind::TooLong));
        }
        let mut r = Reader::new(bytes);
        let version = r.u8()?;
        if version != VERSION {
            return Err(DecodeError::new(DecodeErrorKind::UnsupportedVersion(
                version,
            )));
        }
        let frame = match r.u8()? {
            KIND_HELLO => Frame::Hello(Hello::decode_from(&mut r)?),
            KIND_LSA => {
                let lifetime_ms = r.u32()?;
                let body = LsaBody::decode_from(&mut r)?;
                let signature = Signature::from_bytes(r.array()?);
                Frame::Lsa(Lsa {
                    lifetime_ms,
                    body,
                    signature,
                })
            }
            KIND_DATA => Frame::Data(Data::decode_from(&mut r)?),
            KIND_PUBLISH => {
                let origin = NodeId::from_be_bytes(r.array()?);
                let seq = r.u64()?;
                let ttl = r.u8()?;
                let topic = decode_topic(&mut r)?;
                let signature = Signature::from_bytes(r.array()?);
                let payload = Payload::new(r.take_rest().to_vec())
                    .map_err(|_| DecodeError::new(DecodeErrorKind::TooLong))?;
                Frame::Publish(Publish {
                    ttl,
                    body: PublishBody {
                        origin,
                        seq,
                        topic,
                        payload,
                    },
                    signature,
                })
            }
            KIND_LSA_REQUEST => {
                let origin = NodeId::from_be_bytes(r.array()?);
                let held_seq = r.u64()?;
                let held_run = r.u64()?;
                let ttl = r.u8()?;
                Frame::LsaRequest(LsaRequest {
                    origin,
                    held_seq,
                    held_run,
                    ttl,
                })
            }
            KIND_DRAINED => Frame::Drained(Round {
                lower: Offer(r.u32()?),
                higher: Offer(r.u32()?),
            }),
            kind => return Err(DecodeError::new(DecodeErrorKind::UnknownKind(kind))),
        };
        r.finish()?;
        Ok(frame)
    }
}

fn header(kind: u8, frame_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(frame_len);
    out.push(VERSION);
    out.push(kind);
    out
}
