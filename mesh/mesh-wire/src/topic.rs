use std::fmt;
use std::str::FromStr;

use crate::error::CapacityError;

/// The longest topic and the longest pattern, in bytes (docs/adr/0012).
pub const MAX_TOPIC_LEN: usize = 64;

/// The most patterns a node holds and an LSA lists (docs/adr/0012).
pub const MAX_SUBSCRIPTIONS: usize = 64;

/// A publish topic: 1 to [`MAX_TOPIC_LEN`] bytes chosen by the publisher. The mesh
/// compares topics byte by byte and gives them no other meaning.
///
/// ```
/// use mesh_wire::{MAX_TOPIC_LEN, Topic};
///
/// let topic = Topic::new(b"drone-a".to_vec())?;
/// assert_eq!(topic.as_bytes(), b"drone-a");
/// assert_eq!(topic.to_string(), "drone-a");
/// assert!(Topic::new(Vec::new()).is_err());
/// assert!(Topic::new(vec![b'x'; MAX_TOPIC_LEN + 1]).is_err());
/// # Ok::<(), mesh_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Topic(Vec<u8>);

impl Topic {
    /// Wraps `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if `bytes` is empty or longer than [`MAX_TOPIC_LEN`].
    pub fn new(bytes: impl Into<Vec<u8>>) -> Result<Self, CapacityError> {
        let bytes = bytes.into();
        if bytes.is_empty() || bytes.len() > MAX_TOPIC_LEN {
            return Err(CapacityError::out_of_range(
                "topic",
                bytes.len(),
                1,
                MAX_TOPIC_LEN,
            ));
        }
        Ok(Self(bytes))
    }

    /// The topic bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn wire_len(&self) -> u8 {
        u8::try_from(self.0.len()).unwrap_or(u8::MAX)
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.0))
    }
}

/// How a [`Pattern`] matches topics. Exact orders before prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PatternKind {
    /// Matches the topic equal to the pattern's bytes.
    Exact,
    /// Matches every topic that starts with the pattern's bytes.
    Prefix,
}

impl PatternKind {
    pub(crate) fn code(self) -> u8 {
        match self {
            PatternKind::Exact => 0,
            PatternKind::Prefix => 1,
        }
    }
}

/// What a node subscribes to: an exact topic of 1 to [`MAX_TOPIC_LEN`] bytes, or a
/// prefix of 0 to [`MAX_TOPIC_LEN`] bytes that matches every topic starting with it.
/// The empty prefix matches every topic.
///
/// In text a pattern that ends in `**` is a prefix and any other is exact.
///
/// ```
/// use mesh_wire::{Pattern, Topic};
///
/// let drones: Pattern = "drone**".parse()?;
/// assert_eq!(drones, Pattern::prefix(b"drone".to_vec())?);
/// assert!(drones.matches(&Topic::new(b"drone".to_vec())?));
/// assert!(drones.matches(&Topic::new(b"drone-a".to_vec())?));
/// assert!(!drones.matches(&Topic::new(b"dron".to_vec())?));
///
/// let one: Pattern = "drone-a".parse()?;
/// assert!(one.matches(&Topic::new(b"drone-a".to_vec())?));
/// assert!(!one.matches(&Topic::new(b"drone-ab".to_vec())?));
/// assert_eq!(one.to_string(), "drone-a");
/// assert_eq!(drones.to_string(), "drone**");
/// # Ok::<(), mesh_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pattern {
    bytes: Vec<u8>,
    kind: PatternKind,
}

impl Pattern {
    /// The pattern that matches exactly the topic `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if `bytes` is empty or longer than [`MAX_TOPIC_LEN`].
    pub fn exact(bytes: impl Into<Vec<u8>>) -> Result<Self, CapacityError> {
        let bytes = bytes.into();
        if bytes.is_empty() || bytes.len() > MAX_TOPIC_LEN {
            return Err(CapacityError::out_of_range(
                "exact pattern",
                bytes.len(),
                1,
                MAX_TOPIC_LEN,
            ));
        }
        Ok(Self {
            bytes,
            kind: PatternKind::Exact,
        })
    }

    /// The pattern that matches every topic starting with `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if `bytes` is longer than [`MAX_TOPIC_LEN`].
    pub fn prefix(bytes: impl Into<Vec<u8>>) -> Result<Self, CapacityError> {
        let bytes = bytes.into();
        if bytes.len() > MAX_TOPIC_LEN {
            return Err(CapacityError::new(
                "prefix pattern",
                bytes.len(),
                MAX_TOPIC_LEN,
            ));
        }
        Ok(Self {
            bytes,
            kind: PatternKind::Prefix,
        })
    }

    /// The pattern that matches exactly `topic`. Cannot fail: a topic is a valid
    /// exact pattern.
    ///
    /// ```
    /// use mesh_wire::{Pattern, Topic};
    ///
    /// let topic = Topic::new(b"pump".to_vec())?;
    /// assert!(Pattern::topic(&topic).matches(&topic));
    /// # Ok::<(), mesh_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn topic(topic: &Topic) -> Self {
        Self {
            bytes: topic.as_bytes().to_vec(),
            kind: PatternKind::Exact,
        }
    }

    /// The pattern's bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Exact or prefix.
    #[must_use]
    pub fn kind(&self) -> PatternKind {
        self.kind
    }

    /// Whether `topic` matches.
    #[must_use]
    pub fn matches(&self, topic: &Topic) -> bool {
        self.matches_bytes(topic.as_bytes())
    }

    /// Whether a topic equal to `bytes` would match.
    ///
    /// ```
    /// use mesh_wire::Pattern;
    ///
    /// assert!(Pattern::prefix(Vec::new())?.matches_bytes(b"anything"));
    /// # Ok::<(), mesh_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn matches_bytes(&self, bytes: &[u8]) -> bool {
        match self.kind {
            PatternKind::Exact => self.bytes == bytes,
            PatternKind::Prefix => bytes.starts_with(&self.bytes),
        }
    }

    /// Whether every topic `other` matches is also matched by this pattern, and the
    /// two differ: this is a prefix of which `other`'s bytes start with.
    ///
    /// ```
    /// use mesh_wire::Pattern;
    ///
    /// let drones = Pattern::prefix(b"drone".to_vec())?;
    /// assert!(drones.covers(&Pattern::exact(b"drone".to_vec())?));
    /// assert!(drones.covers(&Pattern::prefix(b"drone-".to_vec())?));
    /// assert!(!drones.covers(&drones));
    /// # Ok::<(), mesh_wire::CapacityError>(())
    /// ```
    #[must_use]
    pub fn covers(&self, other: &Pattern) -> bool {
        self.kind == PatternKind::Prefix && self != other && other.bytes.starts_with(&self.bytes)
    }
}

impl FromStr for Pattern {
    type Err = CapacityError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.strip_suffix("**") {
            Some(prefix) => Self::prefix(prefix.as_bytes()),
            None => Self::exact(text.as_bytes()),
        }
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.bytes))?;
        match self.kind {
            PatternKind::Exact => Ok(()),
            PatternKind::Prefix => f.write_str("**"),
        }
    }
}

/// The patterns an LSA lists: ascending, with every pattern removed that another
/// one in the set covers, at most [`MAX_SUBSCRIPTIONS`].
///
/// Built from any collection; this is the only form that encodes, so two nodes with
/// the same subscriptions always sign the same bytes.
///
/// ```
/// use mesh_wire::{Pattern, Subscriptions, Topic};
///
/// let subs = Subscriptions::new([
///     Pattern::exact(b"drone-a".to_vec())?,
///     Pattern::prefix(b"drone".to_vec())?,
///     Pattern::exact(b"car".to_vec())?,
///     Pattern::exact(b"car".to_vec())?,
/// ])?;
/// assert_eq!(subs.as_slice(), &[Pattern::exact(b"car".to_vec())?, Pattern::prefix(b"drone".to_vec())?]);
/// assert!(subs.matches(&Topic::new(b"drone-b".to_vec())?));
/// assert!(!subs.matches(&Topic::new(b"cars".to_vec())?));
/// # Ok::<(), mesh_wire::CapacityError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Subscriptions {
    patterns: Vec<Pattern>,
}

impl Subscriptions {
    /// Sorts `patterns`, removes duplicates and every pattern another one covers.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if more than [`MAX_SUBSCRIPTIONS`] patterns remain.
    pub fn new(patterns: impl IntoIterator<Item = Pattern>) -> Result<Self, CapacityError> {
        let patterns = canonical(patterns.into_iter().collect());
        if patterns.len() > MAX_SUBSCRIPTIONS {
            return Err(CapacityError::new(
                "subscriptions",
                patterns.len(),
                MAX_SUBSCRIPTIONS,
            ));
        }
        Ok(Self { patterns })
    }

    pub(crate) fn from_canonical(patterns: Vec<Pattern>) -> Self {
        Self { patterns }
    }

    pub(crate) fn wire_count(&self) -> u8 {
        u8::try_from(self.patterns.len()).unwrap_or(u8::MAX)
    }

    /// The patterns in ascending order.
    #[must_use]
    pub fn as_slice(&self) -> &[Pattern] {
        &self.patterns
    }

    /// Whether some pattern matches `topic`.
    #[must_use]
    pub fn matches(&self, topic: &Topic) -> bool {
        self.patterns.iter().any(|p| p.matches(topic))
    }

    /// The number of patterns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.patterns.len()
    }

    /// Whether no pattern is listed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }
}

pub(crate) fn canonical(mut patterns: Vec<Pattern>) -> Vec<Pattern> {
    patterns.sort_unstable();
    patterns.dedup();
    let covered: Vec<bool> = patterns
        .iter()
        .map(|p| patterns.iter().any(|q| q.covers(p)))
        .collect();
    patterns
        .into_iter()
        .zip(covered)
        .filter(|(_, covered)| !covered)
        .map(|(p, _)| p)
        .collect()
}
