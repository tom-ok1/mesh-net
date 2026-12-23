use std::convert::Infallible;
use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use api_grpc::mesh::admin::v1 as pb;
use coordination_node::CoordinationHandle;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{ALLOW, CONTENT_TYPE, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;

use crate::admin::snapshot;
use crate::status::counters;

const EXPOSITION: &str = "text/plain; version=0.0.4; charset=utf-8";
const CONNECTIONS: usize = 16;
const CONNECTION_LASTS: Duration = Duration::from_secs(5);
const HEADER_LASTS: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct Metrics {
    listener: TcpListener,
}

impl Metrics {
    pub async fn bind(address: SocketAddr) -> io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(address).await?,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

pub async fn serve_metrics(
    node: CoordinationHandle,
    metrics: Metrics,
) -> Result<Infallible, io::Error> {
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = metrics.listener.accept(), if connections.len() < CONNECTIONS => {
                let stream = match accepted {
                    Ok((stream, _)) => stream,
                    Err(e) if is_one_connection(&e) => continue,
                    Err(e) => return Err(e),
                };
                let node = node.clone();
                let answer = service_fn(move |request| answer(node.clone(), request));
                connections.push(tokio::time::timeout(
                    CONNECTION_LASTS,
                    http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(HEADER_LASTS)
                        .serve_connection(TokioIo::new(stream), answer),
                ));
            }
            Some(_) = connections.next() => {}
        }
    }
}

fn is_one_connection(error: &io::Error) -> bool {
    use nix::errno::Errno;
    let Some(code) = error.raw_os_error() else {
        return matches!(error.kind(), io::ErrorKind::Interrupted);
    };
    let errno = Errno::from_raw(code);
    #[cfg(target_os = "linux")]
    if errno == Errno::ENONET {
        return true;
    }
    matches!(
        errno,
        Errno::ECONNABORTED
            | Errno::ECONNRESET
            | Errno::EINTR
            | Errno::ENETDOWN
            | Errno::EPROTO
            | Errno::ENOPROTOOPT
            | Errno::EHOSTDOWN
            | Errno::EHOSTUNREACH
            | Errno::EOPNOTSUPP
            | Errno::ENETUNREACH
    )
}

async fn answer(
    node: CoordinationHandle,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if request.uri().path() != "/metrics" {
        return Ok(reply(
            StatusCode::NOT_FOUND,
            "meshd serves /metrics only\n".to_owned(),
        ));
    }
    if request.method() != Method::GET {
        let mut refused = reply(
            StatusCode::METHOD_NOT_ALLOWED,
            "/metrics takes GET only\n".to_owned(),
        );
        refused
            .headers_mut()
            .insert(ALLOW, HeaderValue::from_static("GET"));
        return Ok(refused);
    }
    Ok(match snapshot(&node).await {
        Ok(status) => {
            let mut page = reply(StatusCode::OK, render(&status));
            page.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static(EXPOSITION));
            page
        }
        Err(e) => reply(StatusCode::SERVICE_UNAVAILABLE, format!("{e}\n")),
    })
}

fn reply(code: StatusCode, text: String) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(text)));
    *response.status_mut() = code;
    response
}

fn count(held: usize) -> u64 {
    u64::try_from(held).unwrap_or(u64::MAX)
}

fn render(status: &pb::NodeStatus) -> String {
    let gauges = [
        ("mesh_node_id", "This node's id", u64::from(status.id)),
        (
            "mesh_nodes_adjacent",
            "The nodes with an up, two-way link to this one",
            count(status.adjacent.len()),
        ),
        (
            "mesh_nodes_reachable",
            "The nodes this node has a route to",
            count(status.reachable.len()),
        ),
        (
            "mesh_nodes_known",
            "The nodes whose link state this node holds, itself among them",
            count(status.known.len()),
        ),
        (
            "mesh_nodes_discovered",
            "The nodes discovery knows on some interface, or linked",
            count(status.discovered.len()),
        ),
        (
            "mesh_subscriptions",
            "The patterns the node subscribes to on the mesh now",
            status.subscriptions,
        ),
        (
            "mesh_pending_requests",
            "The requests of this node that have not ended",
            status.pending_requests,
        ),
        (
            "mesh_open_channels",
            "The channels this node holds open toward other nodes",
            status.open_channels,
        ),
    ];
    let mut page = String::new();
    for (name, help, value) in gauges {
        sample(&mut page, name, help, "gauge", value);
    }
    for (name, value) in counters(status) {
        let metric = format!("mesh_{}_total", name.replace('.', "_"));
        let help = format!("NodeStatus.{name} of GetStatus in admin.proto, since the node started");
        sample(&mut page, &metric, &help, "counter", value);
    }
    page
}

fn sample(page: &mut String, name: &str, help: &str, kind: &str, value: u64) {
    let _ = writeln!(page, "# HELP {name} {help}");
    let _ = writeln!(page, "# TYPE {name} {kind}");
    let _ = writeln!(page, "{name} {value}");
}

#[cfg(test)]
mod tests {
    use nix::errno::Errno;

    use super::*;

    #[test]
    fn an_error_accept_returns_for_one_connection_is_that_connections_alone() {
        let everywhere = [
            Errno::ECONNABORTED,
            Errno::ECONNRESET,
            Errno::EINTR,
            Errno::ENETDOWN,
            Errno::EPROTO,
            Errno::ENOPROTOOPT,
            Errno::EHOSTDOWN,
            Errno::EHOSTUNREACH,
            Errno::EOPNOTSUPP,
            Errno::ENETUNREACH,
        ];
        #[cfg(target_os = "linux")]
        let linux_only = [Errno::ENONET];
        #[cfg(not(target_os = "linux"))]
        let linux_only: [Errno; 0] = [];
        for errno in everywhere.into_iter().chain(linux_only) {
            let error = io::Error::from(errno);
            assert!(is_one_connection(&error), "{errno:?}");
        }
        for errno in [Errno::EMFILE, Errno::ENFILE, Errno::ENOBUFS, Errno::ENOMEM] {
            let error = io::Error::from(errno);
            assert!(!is_one_connection(&error), "{errno:?}");
        }
    }

    fn status() -> pb::NodeStatus {
        pb::NodeStatus {
            id: 7,
            adjacent: vec![2, 3],
            reachable: vec![2, 3, 4],
            known: vec![2, 3, 4, 7],
            discovered: vec![2],
            subscriptions: 5,
            pending_requests: 1,
            open_channels: 6,
            messaging: Some(pb::MessagingCounters {
                links_refused: 4,
                lsa_requests_dropped: 9,
                incoming_requests_full: 12,
                ..pb::MessagingCounters::default()
            }),
            coordination: Some(pb::CoordinationCounters {
                bodies_undecodable: 3,
                ..pb::CoordinationCounters::default()
            }),
            link_state_digest: 0xdead_beef,
        }
    }

    fn samples(page: &str) -> Vec<(&str, &str)> {
        page.lines()
            .filter(|line| !line.starts_with('#'))
            .map(|line| line.split_once(' ').unwrap())
            .collect()
    }

    #[test]
    fn each_count_of_the_status_is_a_gauge_or_a_counter_under_its_help_and_type() {
        let page = render(&status());
        let expected_gauges = [
            ("mesh_node_id", "7"),
            ("mesh_nodes_adjacent", "2"),
            ("mesh_nodes_reachable", "3"),
            ("mesh_nodes_known", "4"),
            ("mesh_nodes_discovered", "1"),
            ("mesh_subscriptions", "5"),
            ("mesh_pending_requests", "1"),
            ("mesh_open_channels", "6"),
        ];
        let samples = samples(&page);
        assert_eq!(samples[..expected_gauges.len()], expected_gauges);
        for (name, _) in expected_gauges {
            assert!(page.contains(&format!("# TYPE {name} gauge\n")), "{name}");
        }
        for (name, value) in [
            ("mesh_messaging_links_refused_total", "4"),
            ("mesh_messaging_lsa_requests_dropped_total", "9"),
            ("mesh_messaging_incoming_requests_full_total", "12"),
            ("mesh_coordination_bodies_undecodable_total", "3"),
            ("mesh_messaging_publishes_without_subscriber_total", "0"),
            ("mesh_coordination_entities_dropped_total", "0"),
        ] {
            assert!(samples.contains(&(name, value)), "{name} {value}\n{page}");
            assert!(page.contains(&format!("# TYPE {name} counter\n")), "{name}");
        }
        let pool = prost_reflect::DescriptorPool::decode(api_grpc::FILE_DESCRIPTOR_SET).unwrap();
        let mut every_count: Vec<String> = [
            ("messaging", "mesh.admin.v1.MessagingCounters"),
            ("coordination", "mesh.admin.v1.CoordinationCounters"),
        ]
        .into_iter()
        .flat_map(|(layer, message)| {
            pool.get_message_by_name(message)
                .unwrap()
                .fields()
                .map(|field| format!("mesh_{layer}_{}_total", field.name()))
                .collect::<Vec<_>>()
        })
        .collect();
        let mut counters: Vec<String> = samples[expected_gauges.len()..]
            .iter()
            .map(|(name, _)| (*name).to_owned())
            .collect();
        every_count.sort();
        counters.sort();
        assert_eq!(counters, every_count);
        assert!(!page.contains("digest"), "a digest is no count");
    }

    #[test]
    fn every_sample_follows_its_own_help_and_type_lines_and_names_are_unique() {
        let page = render(&status());
        let lines: Vec<&str> = page.lines().collect();
        let mut names = std::collections::BTreeSet::new();
        for triple in lines.chunks(3) {
            let [help, kind, sample] = triple else {
                panic!("a sample without its help and type: {triple:?}");
            };
            let (name, value) = sample.split_once(' ').unwrap();
            assert!(help.starts_with(&format!("# HELP {name} ")), "{help}");
            assert!(
                *kind == format!("# TYPE {name} gauge")
                    || *kind == format!("# TYPE {name} counter"),
                "{kind}"
            );
            assert!(name.starts_with("mesh_"), "{name}");
            assert!(
                name.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "{name}"
            );
            assert!(value.parse::<u64>().is_ok(), "{sample}");
            assert!(names.insert(name), "{name} twice");
        }
    }
}
