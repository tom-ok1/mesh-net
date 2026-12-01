use crate::error::{DecodeError, DecodeErrorKind};
use crate::member::MeshId;
use crate::reader::Reader;
use crate::types::{
    COSTS_PER_NEIGHBOR, ChannelId, Cost, MAX_NEIGHBORS, MAX_SUBSCRIPTIONS, MAX_TOPIC_LEN, Neighbor,
    NeighborList, NodeId, Pattern, PatternKind, Payload, RequestId, Signature, Subscriptions,
    Topic,
};
use std::num::NonZeroU64;

/// The only wire version this crate speaks (docs/adr/0021, docs/adr/0030,
/// docs/adr/0042, docs/adr/0044, docs/adr/0048).
pub const VERSION: u8 = 8;

/// The longest frame, in bytes, that [`Frame::decode`] accepts and [`Frame::encode`] can produce.
pub const MAX_FRAME_LEN: usize = 65_535;

const FRAME_HEADER_LEN: usize = 2;
const DATA_ADDRESS_LEN: usize = FRAME_HEADER_LEN + 2 * NodeId::LEN + 1;
pub(crate) const MAX_DATA_HEADER_LEN: usize =
    DATA_ADDRESS_LEN + 1 + 8 + 8 + 1 + ChannelId::LEN + 8 + 8;
pub(crate) const PUBLISH_HEADER_LEN: usize =
    FRAME_HEADER_LEN + NodeId::LEN + 8 + 1 + 1 + MAX_TOPIC_LEN + Signature::LEN;

const KIND_HELLO: u8 = 1;
const KIND_LSA: u8 = 2;
const KIND_DATA: u8 = 3;
const KIND_PUBLISH: u8 = 5;
const KIND_LSA_REQUEST: u8 = 6;
const KIND_HANDOFF: u8 = 7;
const KIND_TAKEOVER: u8 = 8;

const CLASS_NOTIFICATION: u8 = 0;
const CLASS_REQUEST: u8 = 1;
const CLASS_RESPONSE: u8 = 2;

const LSA_SIGNING_TAG: &[u8] = b"mesh-lsa-v5";
const PUBLISH_SIGNING_TAG: &[u8] = b"mesh-publish-v2";

/// One message on a link.
///
/// ```
/// use messaging_wire::{Frame, Hello};
///
/// let hello = Frame::Hello(Hello { heard: false, link: 3 });
/// assert_eq!(Frame::decode(&hello.encode())?, hello);
/// # Ok::<(), messaging_wire::DecodeError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Adjacency keep-alive.
    Hello(Hello),
    /// A signed link-state advertisement.
    Lsa(Lsa),
    /// Application payload being relayed towards `dst`.
    Data(Data),
    /// A signed application payload published to the subscribers of its topic.
    Publish(Publish),
    /// A request for the LSA of `origin`, sent toward it until a node that holds a
    /// newer one answers (docs/adr/0030).
    LsaRequest(LsaRequest),
    /// The last frame of a use of this link: the sender carries its traffic to the
    /// peer on another link from here on (docs/adr/0048).
    Handoff,
    /// The first frame of a use of this link: the traffic that follows comes after
    /// what the sender sent on the use it names (docs/adr/0048).
    Takeover(Takeover),
}

/// Says that the traffic which follows it on this link was sent after everything
/// the sender sent on its link `link` up to that link's Handoff number `handoff`.
/// The receiver handles none of it before it has read that Handoff, or that link
/// has ended (docs/adr/0048).
///
/// ```
/// use messaging_wire::{Frame, Takeover};
///
/// let takeover = Frame::Takeover(Takeover { link: 4, handoff: 2 });
/// assert_eq!(Frame::decode(&takeover.encode())?, takeover);
/// # Ok::<(), messaging_wire::DecodeError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Takeover {
    /// The sender's number for the link it carried the traffic on before, as its
    /// Hellos on that link give it.
    pub link: u64,
    /// The number of the Handoff that ends that use, counted from 1 on that link.
    pub handoff: u64,
}

/// Asks for an LSA of `origin` newer than `held_seq` and of another run than
/// `held_run`. The node that receives it answers with the LSA it holds if that one
/// is, and otherwise sends the request on toward `origin` (docs/adr/0030). Not
/// signed: it carries nothing a node acts on but the answer, which is.
///
/// ```
/// use messaging_wire::{Frame, LsaRequest, NodeId};
///
/// let request = Frame::LsaRequest(LsaRequest {
///     origin: NodeId::from_raw(1),
///     held_seq: 7,
///     held_run: 9,
///     ttl: 64,
/// });
/// assert_eq!(Frame::decode(&request.encode())?, request);
/// # Ok::<(), messaging_wire::DecodeError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LsaRequest {
    /// The node whose LSA is asked for.
    pub origin: NodeId,
    /// The seq of the LSA of `origin` the asking node holds, 0 if it holds none.
    pub held_seq: u64,
    /// The run of that LSA, 0 if it holds none. Means nothing when `held_seq` is 0.
    pub held_run: u64,
    /// Remaining hops before the request is no longer sent on.
    pub ttl: u8,
}

/// Sent periodically on every link to establish and keep a two-way adjacency.
///
/// It names no node: a link has one authenticated peer at each end, so the sender
/// is the peer of the link it came on and the node it heard is the one that reads
/// it (docs/adr/0042).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    /// Whether the sender has heard a Hello of its peer on this link.
    pub heard: bool,
    /// The sender's number for this link, by which a [`Takeover`] on another link
    /// names it (docs/adr/0048). Only the sender gives it a meaning.
    pub link: u64,
}

/// The signed part of an LSA.
///
/// ```
/// use messaging_wire::{LsaBody, MeshId, NeighborList, NodeId, Subscriptions};
///
/// let body = LsaBody {
///     origin: NodeId::from_raw(1),
///     seq: 7,
///     run: 42,
///     neighbors: NeighborList::default(),
///     subscriptions: Subscriptions::default(),
/// };
/// assert!(body.signing_bytes(&MeshId::from_bytes([9; 16])).starts_with(b"mesh-lsa-v5"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LsaBody {
    /// The node whose adjacencies this describes.
    pub origin: NodeId,
    /// Higher replaces lower for the same origin.
    pub seq: u64,
    /// The run of the origin that signed this LSA: drawn at random once per start
    /// (docs/adr/0021).
    pub run: u64,
    /// The origin's up adjacencies, each with its cost.
    pub neighbors: NeighborList,
    /// The patterns the origin subscribes to (docs/adr/0013).
    pub subscriptions: Subscriptions,
}

impl LsaBody {
    /// The exact bytes the origin signs in `mesh`: a domain tag, the mesh, then
    /// origin, seq, run, the number of neighbors, the number of costs each has, the
    /// neighbors with their costs, and subscriptions (docs/adr/0044, docs/adr/0048).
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
        NodeId::LEN
            + 8
            + 8
            + 2
            + 1
            + self.neighbors.len() * (NodeId::LEN + Cost::LEN)
            + 1
            + patterns
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.origin.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.run.to_be_bytes());
        out.extend_from_slice(&self.neighbors.wire_count().to_be_bytes());
        out.push(COSTS_PER_NEIGHBOR);
        for neighbor in self.neighbors.as_slice() {
            out.extend_from_slice(&neighbor.id.to_be_bytes());
            out.extend_from_slice(&neighbor.cost.to_be_bytes());
        }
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
        let count = r.u16()?;
        if usize::from(count) > MAX_NEIGHBORS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyNeighbors));
        }
        let costs = r.u8()?;
        if costs != COSTS_PER_NEIGHBOR {
            return Err(DecodeError::new(DecodeErrorKind::UnsupportedCostCount(
                costs,
            )));
        }
        let mut entries: Vec<Neighbor> = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let id = NodeId::from_be_bytes(r.array()?);
            if entries.last().is_some_and(|prev| prev.id >= id) {
                return Err(DecodeError::new(DecodeErrorKind::NeighborsNotCanonical));
            }
            let cost = Cost::from_be_bytes(r.array()?)
                .ok_or_else(|| DecodeError::new(DecodeErrorKind::ZeroCost))?;
            entries.push(Neighbor { id, cost });
        }
        let subscriptions = decode_subscriptions(r)?;
        Ok(Self {
            origin,
            seq,
            run,
            neighbors: NeighborList::from_canonical(entries, count),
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

/// A link-state advertisement as it travels: the signed body plus a hop-rewritten lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lsa {
    /// Remaining lifetime in milliseconds. Not signed; every hop rewrites it.
    pub lifetime_ms: u32,
    /// The signed content.
    pub body: LsaBody,
    /// The origin's signature over [`LsaBody::signing_bytes`].
    pub signature: Signature,
}

/// Application payload addressed to `dst`, relayed hop by hop. A relay reads `dst`
/// and `ttl` only; the class and the stamp are for the destination (docs/adr/0021).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Data {
    /// The node that originated the payload. Not authenticated: a relay can write
    /// any node here (docs/adr/0012).
    pub src: NodeId,
    /// The node the payload is for.
    pub dst: NodeId,
    /// Remaining hops before the frame is dropped.
    pub ttl: u8,
    /// Whether the payload is a notification, a request or a response.
    pub class: Class,
    /// The channel the payload is sent on, with the sender's run and number.
    pub channel: Option<ChannelStamp>,
    /// Opaque application bytes.
    pub payload: Payload,
}

/// What a Data frame carries (docs/adr/0021).
///
/// ```
/// use messaging_wire::{Class, RequestId};
///
/// let request = Class::Request { id: RequestId::from_raw(1), remaining_ms: 500 };
/// assert_ne!(request, Class::Response(RequestId::from_raw(1)));
/// assert_ne!(Class::Notification, Class::Response(RequestId::from_raw(1)));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    /// A message that expects no answer.
    Notification,
    /// A request, answered by a response that names its id.
    Request {
        /// The id the sender gave the request.
        id: RequestId,
        /// The time the request had left to its deadline when this copy was sent.
        remaining_ms: u64,
    },
    /// The response to the request with this id.
    Response(RequestId),
}

/// The channel a Data frame is sent on, with what orders it: the sender's run and
/// its next number in that run (docs/adr/0021).
///
/// ```
/// use std::num::NonZeroU64;
/// use messaging_wire::{ChannelId, ChannelStamp};
///
/// let stamp = ChannelStamp { id: ChannelId::from_bytes([1; 16]), run: 9, number: NonZeroU64::MIN };
/// assert_eq!(stamp.number.get(), 1);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelStamp {
    /// The channel, chosen by the layer above.
    pub id: ChannelId,
    /// The run of the sender.
    pub run: u64,
    /// The sender's number for this message; numbers start at 1.
    pub number: NonZeroU64,
}

impl Data {
    /// The length of this frame as [`Frame::encode`] writes it, without encoding it.
    ///
    /// ```
    /// use messaging_wire::{Class, Data, Frame, NodeId, Payload};
    ///
    /// let data = Data {
    ///     src: NodeId::from_raw(1),
    ///     dst: NodeId::from_raw(2),
    ///     ttl: 8,
    ///     class: Class::Notification,
    ///     channel: None,
    ///     payload: Payload::new(b"hi".to_vec())?,
    /// };
    /// assert_eq!(data.encoded_len(), Frame::Data(data).encode().len());
    /// # Ok::<(), messaging_wire::CapacityError>(())
    /// ```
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

/// The signed part of a Publish (docs/adr/0013-publish-to-subscribers.md).
///
/// ```
/// use messaging_wire::{MeshId, NodeId, Payload, PublishBody, Topic};
///
/// let body = PublishBody {
///     origin: NodeId::from_raw(1),
///     seq: 7,
///     topic: Topic::new(b"drone-a".to_vec())?,
///     payload: Payload::new(b"hi".to_vec())?,
/// };
/// assert!(body.signing_bytes(&MeshId::from_bytes([9; 16])).starts_with(b"mesh-publish-v2"));
/// # Ok::<(), messaging_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PublishBody {
    /// The node that published the payload.
    pub origin: NodeId,
    /// Distinguishes the origin's publishes; receivers drop a seq they have seen.
    pub seq: u64,
    /// Chosen by the publisher; the mesh matches it against subscriptions byte by byte.
    pub topic: Topic,
    /// Opaque application bytes.
    pub payload: Payload,
}

impl PublishBody {
    /// The exact bytes the origin signs in `mesh`: a domain tag, the mesh, then
    /// origin, seq, topic length, topic and payload (docs/adr/0044).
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

/// A published payload as it travels: the signed body plus a hop-rewritten ttl.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    /// Remaining hops before the frame is no longer forwarded. Not signed; every hop
    /// rewrites it.
    pub ttl: u8,
    /// The signed content.
    pub body: PublishBody,
    /// The origin's signature over [`PublishBody::signing_bytes`].
    pub signature: Signature,
}

impl Publish {
    /// The length of this frame as [`Frame::encode`] writes it, without encoding it.
    ///
    /// ```
    /// use messaging_wire::{Frame, NodeId, Payload, Publish, PublishBody, Signature, Topic};
    ///
    /// let publish = Publish {
    ///     ttl: 8,
    ///     body: PublishBody {
    ///         origin: NodeId::from_raw(1),
    ///         seq: 7,
    ///         topic: Topic::new(b"drone-a".to_vec())?,
    ///         payload: Payload::new(b"hi".to_vec())?,
    ///     },
    ///     signature: Signature::from_bytes([0; 64]),
    /// };
    /// assert_eq!(publish.encoded_len(), Frame::Publish(publish).encode().len());
    /// # Ok::<(), messaging_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        PUBLISH_HEADER_LEN - MAX_TOPIC_LEN
            + self.body.topic.as_bytes().len()
            + self.body.payload.as_bytes().len()
    }
}

impl Frame {
    /// Encodes the frame. Never longer than [`MAX_FRAME_LEN`].
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Frame::Hello(hello) => {
                let mut out = header(KIND_HELLO, FRAME_HEADER_LEN + 1 + 8);
                out.push(u8::from(hello.heard));
                out.extend_from_slice(&hello.link.to_be_bytes());
                out
            }
            Frame::Handoff => header(KIND_HANDOFF, FRAME_HEADER_LEN),
            Frame::Takeover(takeover) => {
                let mut out = header(KIND_TAKEOVER, FRAME_HEADER_LEN + 8 + 8);
                out.extend_from_slice(&takeover.link.to_be_bytes());
                out.extend_from_slice(&takeover.handoff.to_be_bytes());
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

    /// Decodes exactly one frame from `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if `bytes` is not exactly one valid frame; see
    /// [`DecodeErrorKind`] for the cases.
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
            KIND_HELLO => {
                let heard = match r.u8()? {
                    0 => false,
                    1 => true,
                    flag => return Err(DecodeError::new(DecodeErrorKind::InvalidHeardFlag(flag))),
                };
                let link = r.u64()?;
                Frame::Hello(Hello { heard, link })
            }
            KIND_HANDOFF => Frame::Handoff,
            KIND_TAKEOVER => {
                let link = r.u64()?;
                let handoff = r.u64()?;
                Frame::Takeover(Takeover { link, handoff })
            }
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
