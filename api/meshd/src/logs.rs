use std::io::{ErrorKind, Write};
use std::path::Path;

use api_grpc::mesh::admin::v1 as pb;
use pb::log_event::Event as Logged;
use prost::Message as _;
use prost_reflect::{DynamicMessage, MessageDescriptor};

use crate::Failure;
use crate::cli::Logs;
use crate::inspect::{ANSWERS_WITHIN, JsonMessage, connect, one_line, refused, said, service};

const RPC: &str = "WatchLog";

pub async fn print(logs: Logs, out: &mut impl Write) -> Result<(), Failure> {
    printed(logs, out)
        .await
        .map_err(|failure| Failure::new(one_line(&failure.to_string())))
}

async fn printed(logs: Logs, out: &mut impl Write) -> Result<(), Failure> {
    let socket = logs.target.socket()?;
    let format = Format::new(logs.json)?;
    let request = pb::WatchLogRequest {
        filter: logs.filter,
        recent: logs.recent,
    };
    let mut stream = tokio::time::timeout(ANSWERS_WITHIN, async {
        connect(&socket)
            .await?
            .watch_log(request)
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| refused(RPC, &socket, &status))
    })
    .await
    .map_err(|_| {
        Failure::new(format!(
            "no answer within {} s from {}",
            ANSWERS_WITHIN.as_secs(),
            socket.display()
        ))
    })??;
    let streaming = async {
        loop {
            let event = stream
                .message()
                .await
                .map_err(|status| ended(&socket, &said(&status)))?
                .ok_or_else(|| ended(&socket, "it stopped"))?;
            let Some(line) = format.line(&event)? else {
                continue;
            };
            match writeln!(out, "{line}").and_then(|()| out.flush()) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::BrokenPipe => return Ok(()),
                Err(e) => return Err(Failure::new(format!("cannot write the log: {e}"))),
            }
        }
    };
    match logs.lasting {
        Some(lasting) => tokio::time::timeout(lasting, streaming)
            .await
            .unwrap_or(Ok(())),
        None => streaming.await,
    }
}

fn ended(socket: &Path, why: &str) -> Failure {
    Failure::new(format!(
        "the meshd on {} ended the log: {why}",
        socket.display()
    ))
}

enum Format {
    Text,
    Json(MessageDescriptor),
}

impl Format {
    fn new(json: bool) -> Result<Self, Failure> {
        if !json {
            return Ok(Self::Text);
        }
        service()?
            .methods()
            .find(|method| method.name() == RPC)
            .map(|method| Self::Json(method.output()))
            .ok_or_else(|| Failure::new(format!("the admin.proto built into meshd has no {RPC}")))
    }

    fn line(&self, event: &pb::LogEvent) -> Result<Option<String>, Failure> {
        match self {
            Self::Text => Ok(text(event)),
            Self::Json(output) => {
                let message =
                    DynamicMessage::decode(output.clone(), event.encode_to_vec().as_slice())
                        .map_err(|e| {
                            Failure::new(format!("an event of {RPC} does not decode: {e}"))
                        })?;
                serde_json::to_string(&JsonMessage(&message))
                    .map(Some)
                    .map_err(|e| Failure::new(format!("cannot write an event as JSON: {e}")))
            }
        }
    }
}

fn text(event: &pb::LogEvent) -> Option<String> {
    match event.event.as_ref()? {
        Logged::Record(record) => Some(record_text(record)),
        Logged::Skipped(skipped) => Some(format!(
            "skipped {} events: this reader fell behind the node",
            skipped.count
        )),
    }
}

fn record_text(record: &pb::LogRecord) -> String {
    let mut line = format!("{} {:>5} ", record.time, level(record.level()));
    for span in &record.spans {
        line.push_str(&span.name);
        if !span.fields.is_empty() {
            line.push('{');
            line.push_str(&pairs(&span.fields).join(" "));
            line.push('}');
        }
        line.push(':');
    }
    if !record.spans.is_empty() {
        line.push(' ');
    }
    line.push_str(&record.target);
    line.push_str(": ");
    line.push_str(&record.name);
    for pair in pairs(&record.fields) {
        line.push(' ');
        line.push_str(&pair);
    }
    line
}

fn pairs(fields: &[pb::LogField]) -> Vec<String> {
    fields
        .iter()
        .map(|field| format!("{}={}", field.name, field.value))
        .collect()
}

fn level(level: pb::LogLevel) -> &'static str {
    match level {
        pb::LogLevel::Trace => "TRACE",
        pb::LogLevel::Debug => "DEBUG",
        pb::LogLevel::Info => "INFO",
        pb::LogLevel::Warn => "WARN",
        pb::LogLevel::Error => "ERROR",
        pb::LogLevel::Unspecified => "?",
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn field(name: &str, value: &str) -> pb::LogField {
        pb::LogField {
            name: name.into(),
            value: value.into(),
        }
    }

    fn link_up() -> pb::LogEvent {
        pb::LogEvent {
            event: Some(Logged::Record(pb::LogRecord {
                time: "2026-12-06T09:30:00.123456Z".into(),
                level: pb::LogLevel::Info.into(),
                target: "messaging_runtime".into(),
                name: "link up".into(),
                fields: vec![field("len", "4")],
                spans: vec![
                    pb::LogSpan {
                        target: "messaging_runtime".into(),
                        name: "node".into(),
                        fields: vec![field("node", "1"), field("run", "17")],
                    },
                    pb::LogSpan {
                        target: "messaging_runtime".into(),
                        name: "link".into(),
                        fields: vec![field("link", "3"), field("peer", "2")],
                    },
                ],
            })),
        }
    }

    fn skipped(count: u64) -> pb::LogEvent {
        pb::LogEvent {
            event: Some(Logged::Skipped(pb::Skipped { count })),
        }
    }

    #[test]
    fn a_record_is_one_line_of_text_as_meshd_run_writes_its_log_and_a_skip_says_how_many() {
        assert_eq!(
            text(&link_up()).as_deref(),
            Some(
                "2026-12-06T09:30:00.123456Z  INFO node{node=1 run=17}:link{link=3 peer=2}: messaging_runtime: link up len=4"
            )
        );
        let bare = pb::LogEvent {
            event: Some(Logged::Record(pb::LogRecord {
                time: "t".into(),
                level: pb::LogLevel::Debug.into(),
                target: "meshd".into(),
                name: "stream opened".into(),
                ..pb::LogRecord::default()
            })),
        };
        assert_eq!(text(&bare).as_deref(), Some("t DEBUG meshd: stream opened"));
        assert_eq!(
            text(&skipped(12)).as_deref(),
            Some("skipped 12 events: this reader fell behind the node")
        );
        assert_eq!(text(&pb::LogEvent::default()), None);
    }

    #[test]
    fn with_json_each_event_is_one_value_on_one_line_named_as_mesh_proto_names_it() {
        let json = Format::new(true).unwrap();
        let line = json.line(&link_up()).unwrap().unwrap();
        assert!(!line.contains('\n'), "{line}");
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap(),
            json!({
                "record": {
                    "time": "2026-12-06T09:30:00.123456Z",
                    "level": "LOG_LEVEL_INFO",
                    "target": "messaging_runtime",
                    "name": "link up",
                    "fields": [{"name": "len", "value": "4"}],
                    "spans": [
                        {"target": "messaging_runtime", "name": "node", "fields": [
                            {"name": "node", "value": "1"}, {"name": "run", "value": "17"}
                        ]},
                        {"target": "messaging_runtime", "name": "link", "fields": [
                            {"name": "link", "value": "3"}, {"name": "peer", "value": "2"}
                        ]}
                    ]
                },
                "skipped": null
            })
        );
        let skip = json.line(&skipped(u64::MAX)).unwrap().unwrap();
        assert_eq!(
            skip,
            format!("{{\"record\":null,\"skipped\":{{\"count\":{}}}}}", u64::MAX)
        );
    }
}
