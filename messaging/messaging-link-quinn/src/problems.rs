use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;

use messaging_link::{AttachmentId, NetworkName};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Duty {
    Look,
    Announce,
    Hear,
}

impl fmt::Display for Duty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Look => "look again",
            Self::Announce => "announce this node",
            Self::Hear => "hear of peers",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum About {
    Interfaces,
    Conflict(String, (NetworkName, NetworkName)),
    Socket(NetworkName, AttachmentId, SocketAddr),
    Discovery(NetworkName, AttachmentId),
    Beacon(NetworkName, AttachmentId, Duty),
}

#[derive(Debug)]
pub(crate) struct Problem {
    about: About,
    detail: String,
}

impl Problem {
    pub(crate) fn new(about: About, detail: impl fmt::Display) -> Self {
        Self {
            about,
            detail: detail.to_string(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Problems {
    pub(crate) fatal_at_start: Vec<Problem>,
    pub(crate) passing: Vec<Problem>,
}

pub(crate) fn said_as_one(problems: &[Problem]) -> Option<String> {
    let details: Vec<&str> = problems.iter().map(|on| on.detail.as_str()).collect();
    (!details.is_empty()).then(|| details.join("; "))
}

#[derive(Default)]
pub(crate) struct Reported(BTreeSet<About>);

impl Reported {
    pub(crate) fn news(&mut self, mut problems: Vec<Problem>) -> Vec<Problem> {
        let mut standing: BTreeSet<About> = problems.iter().map(|on| on.about.clone()).collect();
        problems.retain(|on| !self.0.contains(&on.about));
        if standing.contains(&About::Interfaces) {
            standing.append(&mut self.0);
        }
        self.0 = standing;
        problems
    }
}
