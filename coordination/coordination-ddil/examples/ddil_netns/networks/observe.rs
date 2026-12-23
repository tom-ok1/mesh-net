use std::collections::BTreeMap;

use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct Link {
    pub(crate) id: u64,
    pub(crate) peer: u32,
    pub(crate) attachment: u32,
    pub(crate) interface: Option<String>,
    pub(crate) peer_attachment: Option<u32>,
    pub(crate) cost: u32,
    pub(crate) two_way: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub(crate) struct Route {
    pub(crate) destination: u32,
    pub(crate) next_hop: u32,
    pub(crate) link: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Stated {
    pub(crate) origin: u32,
    pub(crate) attachment: u32,
    pub(crate) peer: u32,
    pub(crate) peer_attachment: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Seen {
    pub(crate) id: u32,
    pub(crate) links: Vec<Link>,
    pub(crate) routes: Vec<Route>,
    pub(crate) stated: Vec<Stated>,
}

pub(crate) type Round = BTreeMap<usize, Result<Seen, String>>;

#[derive(Deserialize)]
struct Dump {
    status: Status,
    links: Links,
    routes: Routes,
    lsdb: LinkState,
}

#[derive(Deserialize)]
struct Status {
    id: u32,
}

#[derive(Deserialize)]
struct Links {
    links: Vec<Link>,
}

#[derive(Deserialize)]
struct Routes {
    routes: Vec<Route>,
}

#[derive(Deserialize)]
struct LinkState {
    records: Vec<Statement>,
}

#[derive(Deserialize)]
struct Statement {
    origin: u32,
    attachments: Vec<StatedAttachment>,
}

#[derive(Deserialize)]
struct StatedAttachment {
    attachment: u32,
    links: Vec<StatedLink>,
}

#[derive(Deserialize)]
struct StatedLink {
    peer: u32,
    peer_attachment: u32,
}

pub(crate) fn dump(json: &str) -> Result<Seen, String> {
    let dump: Dump = serde_json::from_str(json).map_err(|e| format!("not a `meshd dump`: {e}"))?;
    let mut stated = Vec::new();
    for record in &dump.lsdb.records {
        for on in &record.attachments {
            stated.extend(on.links.iter().map(|link| Stated {
                origin: record.origin,
                attachment: on.attachment,
                peer: link.peer,
                peer_attachment: link.peer_attachment,
            }));
        }
    }
    Ok(Seen {
        id: dump.status.id,
        links: dump.links.links,
        routes: dump.routes.routes,
        stated,
    })
}

pub(crate) fn delivered(stdout: &str, number: usize) -> Result<(), String> {
    let wanted = format!(" Done Ok Arrived {{ x: {number}, y: 0 }}");
    let last = stdout.lines().last().unwrap_or("nothing");
    if last.starts_with("run: ") && last.ends_with(&wanted) {
        Ok(())
    } else {
        Err(format!("the last it said was `{last}`"))
    }
}

pub(crate) fn serves(line: &str) -> bool {
    line.contains(" meshd is serving ")
}

pub(crate) fn loses_a_route(line: &str) -> bool {
    line.contains(": node unreachable ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const DUMP: &str = r#"{
      "status": {"id": 2, "adjacent": [1], "reachable": [1], "known": [1, 2]},
      "links": {"links": [
        {"id": 7, "peer": 1, "origin": "LINK_ORIGIN_ACCEPTED", "attachment": 3,
         "interface": "wlan0", "peer_attachment": 14, "cost": 24, "rtt_us": 40000,
         "heard": true, "two_way": true, "up_for_ms": 19479, "heard_ago_ms": 468,
         "queued_frames": 0, "queued_bytes": 0, "transport": {"rtt_us": 590}},
        {"id": 8, "peer": 1, "attachment": 4, "interface": null,
         "peer_attachment": null, "cost": 10, "rtt_us": null, "two_way": false}
      ]},
      "routes": {"routes": [{"destination": 1, "next_hop": 1, "link": 7}]},
      "lsdb": {"records": [
        {"origin": 1, "sequence": 1798031474813, "run": 7636276602744797165,
         "attachments": [{"attachment": 14, "interface": null,
           "links": [{"peer": 2, "peer_attachment": 3, "cost": 24}]}],
         "subscriptions": ["drone/1"], "age_ms": 505},
        {"origin": 2, "sequence": 1798031474813, "run": 14538389541318725103,
         "attachments": [], "subscriptions": [], "age_ms": 498}
      ]},
      "peers": {"candidates": []}
    }"#;

    #[test]
    fn a_dump_gives_the_links_the_routes_and_what_every_node_states() {
        let seen = dump(DUMP).unwrap();
        assert_eq!(seen.id, 2);
        assert_eq!(
            seen.links,
            [
                Link {
                    id: 7,
                    peer: 1,
                    attachment: 3,
                    interface: Some("wlan0".into()),
                    peer_attachment: Some(14),
                    cost: 24,
                    two_way: true,
                },
                Link {
                    id: 8,
                    peer: 1,
                    attachment: 4,
                    interface: None,
                    peer_attachment: None,
                    cost: 10,
                    two_way: false,
                },
            ]
        );
        assert_eq!(
            seen.routes,
            [Route {
                destination: 1,
                next_hop: 1,
                link: 7
            }]
        );
        assert_eq!(
            seen.stated,
            [Stated {
                origin: 1,
                attachment: 14,
                peer: 2,
                peer_attachment: 3
            }]
        );
        assert!(dump("{}").is_err());
        assert!(dump(&DUMP.replace("two_way", "twoway")).is_err());
    }

    #[test]
    fn a_task_is_delivered_when_its_own_end_came_back() {
        let done = "run: node 1\nrun: acme.GoTo 48 Pending Unspecified \nrun: acme.GoTo 48 Done Ok Arrived { x: 19, y: 0 }\n";
        assert_eq!(delivered(done, 19), Ok(()));
        assert!(delivered(done, 9).is_err(), "the answer to another task");
        let running =
            "run: node 1\nrun: acme.GoTo 48 Running Unspecified Progress { percent: 50 }\n";
        assert!(delivered(running, 19).unwrap_err().contains("percent: 50"));
        let failed = "run: acme.GoTo 48 Done Failed Arrived { x: 19, y: 0 }\n";
        assert!(delivered(failed, 19).is_err());
        assert!(delivered("", 19).is_err());
    }

    #[test]
    fn the_log_says_when_a_node_serves_and_when_it_loses_a_route() {
        let serving =
            "2026-12-23T13:11:14.803203Z  INFO meshd: meshd is serving node_id=1 listen=[::]:7300";
        let lost = "2026-12-23T13:11:14.810052Z  INFO node{node=2 run=1}: messaging_runtime: node unreachable origin=1";
        let found = "2026-12-23T13:11:14.810052Z  INFO node{node=2 run=1}: messaging_runtime: node reachable origin=1";
        assert_eq!([serving, lost, found].map(serves), [true, false, false]);
        assert_eq!(
            [serving, lost, found].map(loses_a_route),
            [false, true, false]
        );
    }
}
