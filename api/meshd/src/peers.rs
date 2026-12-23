use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use api_grpc::mesh::admin::v1::peer_candidate::Source;
use api_grpc::mesh::admin::v1::{
    CandidateState, DialFailure, ListPeerCandidatesResponse, PeerCandidate,
};

pub(crate) fn render(answer: &ListPeerCandidatesResponse) -> String {
    let mut seeds: BTreeMap<u32, Vec<&PeerCandidate>> = BTreeMap::new();
    let mut found = Vec::new();
    for candidate in &answer.candidates {
        match &candidate.source {
            Some(Source::StaticAddress(seed)) => {
                seeds.entry(seed.index).or_default().push(candidate);
            }
            Some(Source::Discovered(_)) | None => found.push(candidate),
        }
    }
    let mut text = format!("candidates {}\n", seeds.len().saturating_add(found.len()));
    for (index, rows) in seeds {
        line(&mut text, &format!("seed={index}"), &rows);
    }
    for candidate in found {
        line(&mut text, "discovered", &[candidate]);
    }
    text
}

fn line(text: &mut String, source: &str, rows: &[&PeerCandidate]) {
    let Some(best) = rows.iter().map(|row| standing(row)).min() else {
        return;
    };
    let shown: Vec<&PeerCandidate> = rows
        .iter()
        .copied()
        .filter(|row| standing(row) == best)
        .collect();
    let _ = write!(text, "  {source}");
    let peers: BTreeSet<u32> = shown.iter().filter_map(|row| row.peer).collect();
    if !peers.is_empty() {
        let _ = write!(text, " peer={}", joined(peers));
    }
    if let Some(first) = shown.first() {
        let _ = write!(text, " state={}", first.state().as_str_name());
    }
    if let Some(retry_in_ms) = shown.iter().filter_map(|row| row.retry_in_ms).min() {
        let _ = write!(text, " retry_in_ms={retry_in_ms}");
    }
    let failures: BTreeSet<&str> = shown
        .iter()
        .filter(|row| row.last_failure.is_some())
        .map(|row| row.last_failure().as_str_name())
        .collect();
    if !failures.is_empty() {
        let _ = write!(text, " last_failure={}", joined(failures));
    }
    let _ = match (rows.len(), shown.len()) {
        (1, _) => writeln!(text, " on={}", joined(shown.into_iter().map(place))),
        (all, best) if all == best => writeln!(text, " on=every of={all}"),
        (all, _) => writeln!(
            text,
            " on={} of={all}",
            joined(shown.into_iter().map(place))
        ),
    };
}

fn standing(row: &PeerCandidate) -> u8 {
    let distrusted = row.last_failure() == DialFailure::Untrusted;
    match row.state() {
        CandidateState::Linked => 0,
        CandidateState::NotSelected => 1,
        CandidateState::Dialing | CandidateState::Waiting if distrusted => 2,
        CandidateState::Dialing => 3,
        CandidateState::Waiting => 4,
        CandidateState::Full => 5,
        CandidateState::NoAddress => 6,
        CandidateState::Unspecified => 7,
    }
}

fn place(row: &PeerCandidate) -> String {
    match &row.interface {
        Some(name) => format!("{}({name})", row.attachment),
        None => row.attachment.to_string(),
    }
}

fn joined<T: ToString>(items: impl IntoIterator<Item = T>) -> String {
    let items: Vec<String> = items.into_iter().map(|item| item.to_string()).collect();
    items.join(",")
}

#[cfg(test)]
mod tests {
    use api_grpc::mesh::admin::v1::{DiscoveredPeer, StaticAddress};

    use super::*;

    fn seed(index: u32, attachment: u32, state: CandidateState) -> PeerCandidate {
        PeerCandidate {
            attachment,
            source: Some(Source::StaticAddress(StaticAddress { index })),
            state: state.into(),
            ..PeerCandidate::default()
        }
    }

    fn rendered(candidates: Vec<PeerCandidate>) -> String {
        render(&ListPeerCandidatesResponse { candidates })
    }

    #[test]
    fn a_seed_is_one_line_with_its_best_state_and_where_it_is_in_it() {
        let named = |row: PeerCandidate, name: &str| PeerCandidate {
            interface: Some(name.to_owned()),
            ..row
        };
        let linked = |attachment| PeerCandidate {
            peer: Some(4),
            ..seed(0, attachment, CandidateState::Linked)
        };
        let waiting = |index, attachment, retry_in_ms| PeerCandidate {
            retry_in_ms: Some(retry_in_ms),
            last_failure: Some(DialFailure::Unreachable.into()),
            ..seed(index, attachment, CandidateState::Waiting)
        };
        let printed = rendered(vec![
            waiting(0, 1, 90),
            named(linked(14), "en0"),
            linked(17),
            waiting(1, 1, 900),
            waiting(1, 14, 350),
            waiting(1, 17, 800),
            waiting(2, 14, 700),
        ]);
        assert_eq!(
            printed,
            "candidates 3\n  \
               seed=0 peer=4 state=CANDIDATE_STATE_LINKED on=14(en0),17 of=3\n  \
               seed=1 state=CANDIDATE_STATE_WAITING retry_in_ms=350 \
             last_failure=DIAL_FAILURE_UNREACHABLE on=every of=3\n  \
               seed=2 state=CANDIDATE_STATE_WAITING retry_in_ms=700 \
             last_failure=DIAL_FAILURE_UNREACHABLE on=14\n"
        );
    }

    #[test]
    fn a_seed_whose_key_is_not_trusted_somewhere_says_so_before_what_does_not_answer() {
        let distrusted = PeerCandidate {
            last_failure: Some(DialFailure::Untrusted.into()),
            retry_in_ms: Some(30_000),
            ..seed(0, 14, CandidateState::Waiting)
        };
        let printed = rendered(vec![
            seed(0, 1, CandidateState::Dialing),
            distrusted.clone(),
        ]);
        assert_eq!(
            printed,
            "candidates 1\n  seed=0 state=CANDIDATE_STATE_WAITING retry_in_ms=30000 \
             last_failure=DIAL_FAILURE_UNTRUSTED on=14 of=2\n"
        );
        let reached = rendered(vec![distrusted, seed(0, 1, CandidateState::NotSelected)]);
        assert_eq!(
            reached,
            "candidates 1\n  seed=0 state=CANDIDATE_STATE_NOT_SELECTED on=1 of=2\n"
        );
    }

    #[test]
    fn a_peer_found_on_two_interfaces_is_a_line_for_each() {
        let found = |attachment, state: CandidateState| PeerCandidate {
            peer: Some(2),
            source: Some(Source::Discovered(DiscoveredPeer {})),
            ..seed(0, attachment, state)
        };
        assert_eq!(
            rendered(vec![
                found(3, CandidateState::Full),
                found(5, CandidateState::Linked)
            ]),
            "candidates 2\n  \
               discovered peer=2 state=CANDIDATE_STATE_FULL on=3\n  \
               discovered peer=2 state=CANDIDATE_STATE_LINKED on=5\n"
        );
    }
}
