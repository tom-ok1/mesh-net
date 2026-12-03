use std::fmt;
use std::str::FromStr;

use crate::CapacityError;

pub const MAX_TOPIC_LEN: usize = 64;

pub const MAX_SUBSCRIPTIONS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Topic(Vec<u8>);

impl Topic {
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

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.0))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PatternKind {
    Exact,
    Prefix,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pattern {
    bytes: Vec<u8>,
    kind: PatternKind,
}

impl Pattern {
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

    #[must_use]
    pub fn topic(topic: &Topic) -> Self {
        Self {
            bytes: topic.as_bytes().to_vec(),
            kind: PatternKind::Exact,
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[must_use]
    pub fn kind(&self) -> PatternKind {
        self.kind
    }

    #[must_use]
    pub fn matches(&self, topic: &Topic) -> bool {
        self.matches_bytes(topic.as_bytes())
    }

    #[must_use]
    pub fn matches_bytes(&self, bytes: &[u8]) -> bool {
        match self.kind {
            PatternKind::Exact => self.bytes == bytes,
            PatternKind::Prefix => bytes.starts_with(&self.bytes),
        }
    }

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

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Subscriptions {
    patterns: Vec<Pattern>,
}

impl Subscriptions {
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

    #[must_use]
    pub fn as_slice(&self) -> &[Pattern] {
        &self.patterns
    }

    #[must_use]
    pub fn matches(&self, topic: &Topic) -> bool {
        self.patterns.iter().any(|p| p.matches(topic))
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.patterns.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }
}

fn canonical(mut patterns: Vec<Pattern>) -> Vec<Pattern> {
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
