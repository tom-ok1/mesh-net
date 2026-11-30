//! What a run records, and the commands a player hands an application, each with a
//! plain line format (`Display` and `FromStr`), so a node process can write records
//! to its stdout and read commands from its stdin (docs/adr/0023, The netns run).
//!
//! A record is one line: the time since the start of the run in milliseconds, the
//! node as `n<index>`, a tag, then `key=value` fields separated by spaces. Values hold
//! no spaces: ids are the scenario's, bytes are hex (`-` for none), node lists are
//! `n0,n2` (`-` for none), booleans are `0` or `1`. A command is a tag and fields, with
//! no time and no node: the player sends it to one node when it is due.
//!
//! ```text
//! 12000 n2 entity-changed id=ddil/e1 owner=n1 version=1764300000000012 live=1
//! 12000 n2 call op=create target=ddil/e3 lifetime=60000 result=ok task=… state=pending …
//! create assignee=ddil/e3 size=100 lifetime=60000 work=3/1000
//! ```

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::str::FromStr;

/// Milliseconds: a time since the start of the run, or a length of time.
pub(crate) type Millis = u64;

/// How an agent treats the tasks it is offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Policy {
    /// Take each one and work as its spec says, or as this says when the spec says
    /// nothing.
    Take(Work),
    /// Take none.
    Never,
}

/// Start the task, report `reports` times `every` apart (the first at once), then end
/// it ok `every` after the last report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Work {
    pub(crate) reports: u32,
    pub(crate) every: Millis,
}

/// What a player hands one node's application.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    Subscribe {
        pattern: String,
    },
    Publish {
        entity: String,
        size: usize,
        lifetime: Millis,
    },
    Create {
        assignee: String,
        size: usize,
        lifetime: Millis,
        work: Option<Work>,
        cancel_after: Option<Millis>,
    },
    Agent {
        policy: Policy,
    },
    /// Record a sample now.
    Sample,
    /// Record the last sample and stop the application.
    Final,
    /// Stop the node now.
    Stop,
}

/// One line of a transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) at: Millis,
    pub(crate) node: usize,
    pub(crate) what: What,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum What {
    /// Something the scenario did, recorded by the player.
    Mark(Mark),
    /// An entity event as a subscription handed it to the application.
    EntityChanged(Held),
    EntityExpired {
        id: String,
        owner: usize,
    },
    /// A task event as the application saw it.
    Task(TaskEvent, TaskRec),
    /// The result of a call the scenario made.
    Call(Call),
    /// A sample's head: `messaging_status()`, and whether it is the last.
    Status(Status),
    /// A sample's coordination `counters()`.
    Counters(Counters),
    /// A sample's task, one line each.
    SampledTask(TaskRec),
    /// A sample's entity, one line each.
    SampledEntity(Held),
    /// The most memory the node's process has held so far, in KiB (`VmHWM`), with
    /// a sample; only a node that is a process of its own records it.
    Memory {
        peak_kib: u64,
    },
    /// Something the player noticed that is not the application's: the rest of the
    /// line, free text.
    Note(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mark {
    /// The node and `peer` went out of range.
    OutOfRange {
        peer: usize,
    },
    /// The node and `peer` came back into range.
    InRange {
        peer: usize,
    },
    Stop,
    /// A run of the node started; `id` is its `NodeId`, hex.
    Start {
        run: u32,
        id: String,
    },
    /// What the node sends to `peer` stalled from now for `length`: nothing arrives
    /// and nothing is lost (docs/adr/0023, Shaping the in-memory radio).
    Stall {
        peer: usize,
        length: Millis,
    },
    /// The condition the run was played under, recorded once at its start: the
    /// profile's name, the rate of its links in bit/s if it limits them, the load's
    /// name, and whether that load is above what such a link carries
    /// (docs/adr/0023, Conditions and load); the one-way delay of its links, how
    /// often the load publishes an entity, and the packets and the beacons the links
    /// lose, per thousand: what the bounds of docs/adr/0031 are figured from.
    Condition {
        profile: String,
        rate_bps: Option<u64>,
        load: String,
        over: bool,
        delay: Millis,
        every: Option<Millis>,
        loss_permille: u16,
        beacon_loss_permille: u16,
    },
}

/// An entity as a node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) id: String,
    pub(crate) owner: usize,
    pub(crate) version: u64,
    pub(crate) live: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskEvent {
    /// Handed to the agent.
    Offered,
    Changed,
    CancelRequested,
    Lost,
}

/// Where a task is, in the transcript's own terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum State {
    Pending,
    Running,
    Ok,
    Cancelled,
    Failed(Failure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Failure {
    Agent,
    Expired,
    KindNotAccepted,
    SpecUndecodable,
}

impl State {
    pub(crate) fn is_done(self) -> bool {
        !matches!(self, State::Pending | State::Running)
    }

    /// PENDING, then RUNNING, then DONE: the order a task moves in.
    pub(crate) fn rank(self) -> u8 {
        match self {
            State::Pending => 0,
            State::Running => 1,
            _ => 2,
        }
    }
}

/// A task as a node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskRec {
    /// The task id, 32 hex digits.
    pub(crate) task: String,
    pub(crate) author: usize,
    pub(crate) owner: usize,
    pub(crate) assignee: String,
    pub(crate) state: State,
    pub(crate) lost: bool,
    pub(crate) cancel: bool,
    pub(crate) detail: Vec<u8>,
}

impl TaskRec {
    /// The report number the loads' agent writes as the detail of a RUNNING task:
    /// four bytes, big-endian.
    pub(crate) fn report(&self) -> Option<u32> {
        let bytes: [u8; 4] = self.detail.as_slice().try_into().ok()?;
        Some(u32::from_be_bytes(bytes))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Subscribe,
    Publish,
    Create,
    Update,
    Cancel,
    Agent,
}

/// The result of one call the scenario made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Call {
    pub(crate) op: Op,
    /// The pattern, entity or task the call was about.
    pub(crate) target: String,
    /// The lifetime the call asked for, if it asked for one.
    pub(crate) lifetime: Option<Millis>,
    pub(crate) result: Result<Answer, String>,
}

/// What a call that succeeded gave back.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) version: Option<u64>,
    pub(crate) task: Option<TaskRec>,
}

/// `messaging_status()`, as a sample holds it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Status {
    pub(crate) last: bool,
    pub(crate) adjacent: Vec<usize>,
    pub(crate) reachable: Vec<usize>,
    pub(crate) pending_requests: u64,
    pub(crate) open_channels: u64,
    pub(crate) links_ended_full_queue: u64,
    pub(crate) publishes_dropped: u64,
    pub(crate) publishes_without_subscriber: u64,
    pub(crate) requests_timed_out: u64,
    pub(crate) request_retransmissions: u64,
    pub(crate) frames_unroutable: u64,
    pub(crate) messages_old_run: u64,
    /// Events the application's readers skipped because they fell behind.
    pub(crate) skipped: u64,
}

/// Coordination `counters()`, as a sample holds them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub(crate) entities_dropped: u64,
    pub(crate) creates_dropped: u64,
    pub(crate) cancels_dropped: u64,
    pub(crate) statuses_dropped: u64,
    pub(crate) answers_dropped: u64,
    pub(crate) undecodable: u64,
    pub(crate) unsubscribed: u64,
}

/// A line that does not parse, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParseError(pub(crate) String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseError {}

fn bad(what: impl fmt::Display) -> ParseError {
    ParseError(what.to_string())
}

/// The `key=value` fields of a line.
struct Fields<'a>(BTreeMap<&'a str, &'a str>);

impl<'a> Fields<'a> {
    fn of<'b>(tokens: impl Iterator<Item = &'b str>) -> Result<Self, ParseError>
    where
        'b: 'a,
    {
        let mut map = BTreeMap::new();
        for token in tokens {
            let (key, value) = token
                .split_once('=')
                .ok_or_else(|| bad(format!("`{token}` is not key=value")))?;
            map.insert(key, value);
        }
        Ok(Self(map))
    }

    fn text(&self, key: &str) -> Result<&'a str, ParseError> {
        self.0
            .get(key)
            .copied()
            .ok_or_else(|| bad(format!("no field `{key}`")))
    }

    fn maybe(&self, key: &str) -> Option<&'a str> {
        self.0.get(key).copied()
    }

    fn string(&self, key: &str) -> Result<String, ParseError> {
        self.text(key).map(str::to_owned)
    }

    fn number<T: FromStr>(&self, key: &str) -> Result<T, ParseError> {
        let text = self.text(key)?;
        text.parse()
            .map_err(|_| bad(format!("`{key}={text}` is not a number")))
    }

    fn maybe_number<T: FromStr>(&self, key: &str) -> Result<Option<T>, ParseError> {
        self.maybe(key).map(|_| self.number(key)).transpose()
    }

    fn flag(&self, key: &str) -> Result<bool, ParseError> {
        match self.text(key)? {
            "0" => Ok(false),
            "1" => Ok(true),
            other => Err(bad(format!("`{key}={other}` is not 0 or 1"))),
        }
    }

    fn node(&self, key: &str) -> Result<usize, ParseError> {
        parse_node(self.text(key)?)
    }

    fn nodes(&self, key: &str) -> Result<Vec<usize>, ParseError> {
        match self.text(key)? {
            "-" => Ok(Vec::new()),
            list => list.split(',').map(parse_node).collect(),
        }
    }

    fn bytes(&self, key: &str) -> Result<Vec<u8>, ParseError> {
        parse_hex(self.text(key)?)
    }
}

fn parse_node(text: &str) -> Result<usize, ParseError> {
    text.strip_prefix('n')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| bad(format!("`{text}` is not a node")))
}

fn parse_hex(text: &str) -> Result<Vec<u8>, ParseError> {
    if text == "-" {
        return Ok(Vec::new());
    }
    if !text.len().is_multiple_of(2) {
        return Err(bad(format!("`{text}` is not hex")));
    }
    (0..text.len())
        .step_by(2)
        .map(|i| {
            text.get(i..i + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| bad(format!("`{text}` is not hex")))
        })
        .collect()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    bytes.iter().fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

fn nodes(list: &[usize]) -> String {
    if list.is_empty() {
        return "-".into();
    }
    list.iter()
        .map(|n| format!("n{n}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn flag(on: bool) -> u8 {
    u8::from(on)
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            State::Pending => "pending",
            State::Running => "running",
            State::Ok => "ok",
            State::Cancelled => "cancelled",
            State::Failed(Failure::Agent) => "failed:agent",
            State::Failed(Failure::Expired) => "failed:expired",
            State::Failed(Failure::KindNotAccepted) => "failed:kind-not-accepted",
            State::Failed(Failure::SpecUndecodable) => "failed:spec-undecodable",
        })
    }
}

impl FromStr for State {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, ParseError> {
        Ok(match s {
            "pending" => State::Pending,
            "running" => State::Running,
            "ok" => State::Ok,
            "cancelled" => State::Cancelled,
            "failed:agent" => State::Failed(Failure::Agent),
            "failed:expired" => State::Failed(Failure::Expired),
            "failed:kind-not-accepted" => State::Failed(Failure::KindNotAccepted),
            "failed:spec-undecodable" => State::Failed(Failure::SpecUndecodable),
            other => return Err(bad(format!("`{other}` is not a task state"))),
        })
    }
}

impl fmt::Display for TaskRec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "task={} author=n{} owner=n{} assignee={} state={} lost={} cancel={} detail={}",
            self.task,
            self.author,
            self.owner,
            self.assignee,
            self.state,
            flag(self.lost),
            flag(self.cancel),
            hex(&self.detail)
        )
    }
}

impl TaskRec {
    fn parse(fields: &Fields<'_>) -> Result<Self, ParseError> {
        Ok(Self {
            task: fields.string("task")?,
            author: fields.node("author")?,
            owner: fields.node("owner")?,
            assignee: fields.string("assignee")?,
            state: fields.text("state")?.parse()?,
            lost: fields.flag("lost")?,
            cancel: fields.flag("cancel")?,
            detail: fields.bytes("detail")?,
        })
    }
}

impl fmt::Display for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "id={} owner=n{} version={} live={}",
            self.id,
            self.owner,
            self.version,
            flag(self.live)
        )
    }
}

impl Held {
    fn parse(fields: &Fields<'_>) -> Result<Self, ParseError> {
        Ok(Self {
            id: fields.string("id")?,
            owner: fields.node("owner")?,
            version: fields.number("version")?,
            live: fields.flag("live")?,
        })
    }
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::Subscribe => "subscribe",
            Op::Publish => "publish",
            Op::Create => "create",
            Op::Update => "update",
            Op::Cancel => "cancel",
            Op::Agent => "agent",
        }
    }
}

impl FromStr for Op {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, ParseError> {
        [
            Op::Subscribe,
            Op::Publish,
            Op::Create,
            Op::Update,
            Op::Cancel,
            Op::Agent,
        ]
        .into_iter()
        .find(|op| op.name() == s)
        .ok_or_else(|| bad(format!("`{s}` is not a call")))
    }
}

impl fmt::Display for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "op={} target={}", self.op.name(), self.target)?;
        if let Some(lifetime) = self.lifetime {
            write!(f, " lifetime={lifetime}")?;
        }
        match &self.result {
            Err(error) => write!(f, " result={error}"),
            Ok(answer) => {
                f.write_str(" result=ok")?;
                if let Some(version) = answer.version {
                    write!(f, " version={version}")?;
                }
                if let Some(task) = &answer.task {
                    write!(f, " {task}")?;
                }
                Ok(())
            }
        }
    }
}

impl Call {
    fn parse(fields: &Fields<'_>) -> Result<Self, ParseError> {
        let result = match fields.text("result")? {
            "ok" => Ok(Answer {
                version: fields.maybe_number("version")?,
                task: fields
                    .maybe("task")
                    .map(|_| TaskRec::parse(fields))
                    .transpose()?,
            }),
            error => Err(error.to_owned()),
        };
        Ok(Self {
            op: fields.text("op")?.parse()?,
            target: fields.string("target")?,
            lifetime: fields.maybe_number("lifetime")?,
            result,
        })
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "last={} adjacent={} reachable={} pending_requests={} open_channels={} \
             links_ended_full_queue={} publishes_dropped={} publishes_without_subscriber={} \
             requests_timed_out={} request_retransmissions={} frames_unroutable={} \
             messages_old_run={} skipped={}",
            flag(self.last),
            nodes(&self.adjacent),
            nodes(&self.reachable),
            self.pending_requests,
            self.open_channels,
            self.links_ended_full_queue,
            self.publishes_dropped,
            self.publishes_without_subscriber,
            self.requests_timed_out,
            self.request_retransmissions,
            self.frames_unroutable,
            self.messages_old_run,
            self.skipped
        )
    }
}

impl Status {
    fn parse(fields: &Fields<'_>) -> Result<Self, ParseError> {
        Ok(Self {
            last: fields.flag("last")?,
            adjacent: fields.nodes("adjacent")?,
            reachable: fields.nodes("reachable")?,
            pending_requests: fields.number("pending_requests")?,
            open_channels: fields.number("open_channels")?,
            links_ended_full_queue: fields.number("links_ended_full_queue")?,
            publishes_dropped: fields.number("publishes_dropped")?,
            publishes_without_subscriber: fields.number("publishes_without_subscriber")?,
            requests_timed_out: fields.number("requests_timed_out")?,
            request_retransmissions: fields.number("request_retransmissions")?,
            frames_unroutable: fields.number("frames_unroutable")?,
            messages_old_run: fields.number("messages_old_run")?,
            skipped: fields.number("skipped")?,
        })
    }
}

impl fmt::Display for Counters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "entities_dropped={} creates_dropped={} cancels_dropped={} statuses_dropped={} \
             answers_dropped={} undecodable={} unsubscribed={}",
            self.entities_dropped,
            self.creates_dropped,
            self.cancels_dropped,
            self.statuses_dropped,
            self.answers_dropped,
            self.undecodable,
            self.unsubscribed
        )
    }
}

impl Counters {
    fn parse(fields: &Fields<'_>) -> Result<Self, ParseError> {
        Ok(Self {
            entities_dropped: fields.number("entities_dropped")?,
            creates_dropped: fields.number("creates_dropped")?,
            cancels_dropped: fields.number("cancels_dropped")?,
            statuses_dropped: fields.number("statuses_dropped")?,
            answers_dropped: fields.number("answers_dropped")?,
            undecodable: fields.number("undecodable")?,
            unsubscribed: fields.number("unsubscribed")?,
        })
    }
}

impl TaskEvent {
    fn tag(self) -> &'static str {
        match self {
            TaskEvent::Offered => "task-offered",
            TaskEvent::Changed => "task-changed",
            TaskEvent::CancelRequested => "task-cancel-requested",
            TaskEvent::Lost => "task-lost",
        }
    }
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} n{} ", self.at, self.node)?;
        match &self.what {
            What::Mark(Mark::OutOfRange { peer }) => write!(f, "mark-out peer=n{peer}"),
            What::Mark(Mark::InRange { peer }) => write!(f, "mark-in peer=n{peer}"),
            What::Mark(Mark::Stop) => f.write_str("mark-stop"),
            What::Mark(Mark::Start { run, id }) => write!(f, "mark-start run={run} id={id}"),
            What::Mark(Mark::Stall { peer, length }) => {
                write!(f, "mark-stall peer=n{peer} length={length}")
            }
            What::Mark(Mark::Condition {
                profile,
                rate_bps,
                load,
                over,
                delay,
                every,
                loss_permille,
                beacon_loss_permille,
            }) => write!(
                f,
                "mark-condition profile={profile} rate={} load={load} over={} delay={delay} \
                 every={} loss={loss_permille} beacon_loss={beacon_loss_permille}",
                rate_bps.map_or("-".to_owned(), |r| r.to_string()),
                flag(*over),
                every.map_or("-".to_owned(), |e| e.to_string()),
            ),
            What::EntityChanged(held) => write!(f, "entity-changed {held}"),
            What::EntityExpired { id, owner } => {
                write!(f, "entity-expired id={id} owner=n{owner}")
            }
            What::Task(event, task) => write!(f, "{} {task}", event.tag()),
            What::Call(call) => write!(f, "call {call}"),
            What::Status(status) => write!(f, "status {status}"),
            What::Counters(counters) => write!(f, "counters {counters}"),
            What::SampledTask(task) => write!(f, "task {task}"),
            What::SampledEntity(held) => write!(f, "entity {held}"),
            What::Memory { peak_kib } => write!(f, "memory peak_kib={peak_kib}"),
            What::Note(text) => write!(f, "note {text}"),
        }
    }
}

impl FromStr for Record {
    type Err = ParseError;

    fn from_str(line: &str) -> Result<Self, ParseError> {
        let mut tokens = line.split_whitespace();
        let at = tokens
            .next()
            .and_then(|t| t.parse().ok())
            .ok_or_else(|| bad(format!("`{line}` does not start with a time")))?;
        let node = parse_node(tokens.next().unwrap_or_default())?;
        let tag = tokens.next().unwrap_or_default();
        if tag == "note" {
            let text = line
                .splitn(4, ' ')
                .nth(3)
                .unwrap_or_default()
                .trim()
                .to_owned();
            return Ok(Self {
                at,
                node,
                what: What::Note(text),
            });
        }
        let fields = Fields::of(tokens)?;
        let task_event = |event| Ok::<_, ParseError>(What::Task(event, TaskRec::parse(&fields)?));
        let what = match tag {
            "mark-out" => What::Mark(Mark::OutOfRange {
                peer: fields.node("peer")?,
            }),
            "mark-in" => What::Mark(Mark::InRange {
                peer: fields.node("peer")?,
            }),
            "mark-stop" => What::Mark(Mark::Stop),
            "mark-start" => What::Mark(Mark::Start {
                run: fields.number("run")?,
                id: fields.string("id")?,
            }),
            "mark-stall" => What::Mark(Mark::Stall {
                peer: fields.node("peer")?,
                length: fields.number("length")?,
            }),
            "mark-condition" => What::Mark(Mark::Condition {
                profile: fields.string("profile")?,
                rate_bps: match fields.text("rate")? {
                    "-" => None,
                    _ => Some(fields.number("rate")?),
                },
                load: fields.string("load")?,
                over: fields.flag("over")?,
                delay: fields.maybe_number("delay")?.unwrap_or(0),
                every: match fields.maybe("every") {
                    None | Some("-") => None,
                    Some(_) => Some(fields.number("every")?),
                },
                loss_permille: fields.maybe_number("loss")?.unwrap_or(0),
                beacon_loss_permille: fields.maybe_number("beacon_loss")?.unwrap_or(0),
            }),
            "entity-changed" => What::EntityChanged(Held::parse(&fields)?),
            "entity-expired" => What::EntityExpired {
                id: fields.string("id")?,
                owner: fields.node("owner")?,
            },
            "task-offered" => task_event(TaskEvent::Offered)?,
            "task-changed" => task_event(TaskEvent::Changed)?,
            "task-cancel-requested" => task_event(TaskEvent::CancelRequested)?,
            "task-lost" => task_event(TaskEvent::Lost)?,
            "call" => What::Call(Call::parse(&fields)?),
            "status" => What::Status(Status::parse(&fields)?),
            "counters" => What::Counters(Counters::parse(&fields)?),
            "task" => What::SampledTask(TaskRec::parse(&fields)?),
            "entity" => What::SampledEntity(Held::parse(&fields)?),
            "memory" => What::Memory {
                peak_kib: fields.number("peak_kib")?,
            },
            other => return Err(bad(format!("`{other}` is not a record"))),
        };
        Ok(Self { at, node, what })
    }
}

impl fmt::Display for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Policy::Never => f.write_str("policy=never"),
            Policy::Take(work) => write!(f, "policy=take work={work}"),
        }
    }
}

impl fmt::Display for Work {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.reports, self.every)
    }
}

impl FromStr for Work {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, ParseError> {
        let (reports, every) = s
            .split_once('/')
            .ok_or_else(|| bad(format!("`{s}` is not reports/every")))?;
        Ok(Self {
            reports: reports.parse().map_err(|_| bad(s))?,
            every: every.parse().map_err(|_| bad(s))?,
        })
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Command::Subscribe { pattern } => write!(f, "subscribe pattern={pattern}"),
            Command::Publish {
                entity,
                size,
                lifetime,
            } => write!(f, "publish entity={entity} size={size} lifetime={lifetime}"),
            Command::Create {
                assignee,
                size,
                lifetime,
                work,
                cancel_after,
            } => {
                write!(
                    f,
                    "create assignee={assignee} size={size} lifetime={lifetime}"
                )?;
                if let Some(work) = work {
                    write!(f, " work={work}")?;
                }
                if let Some(after) = cancel_after {
                    write!(f, " cancel_after={after}")?;
                }
                Ok(())
            }
            Command::Agent { policy } => write!(f, "agent {policy}"),
            Command::Sample => f.write_str("sample"),
            Command::Final => f.write_str("final"),
            Command::Stop => f.write_str("stop"),
        }
    }
}

impl FromStr for Command {
    type Err = ParseError;

    fn from_str(line: &str) -> Result<Self, ParseError> {
        let mut tokens = line.split_whitespace();
        let tag = tokens.next().unwrap_or_default();
        let fields = Fields::of(tokens)?;
        Ok(match tag {
            "subscribe" => Command::Subscribe {
                pattern: fields.string("pattern")?,
            },
            "publish" => Command::Publish {
                entity: fields.string("entity")?,
                size: fields.number("size")?,
                lifetime: fields.number("lifetime")?,
            },
            "create" => Command::Create {
                assignee: fields.string("assignee")?,
                size: fields.number("size")?,
                lifetime: fields.number("lifetime")?,
                work: fields.maybe("work").map(str::parse).transpose()?,
                cancel_after: fields.maybe_number("cancel_after")?,
            },
            "agent" => Command::Agent {
                policy: match fields.text("policy")? {
                    "never" => Policy::Never,
                    "take" => Policy::Take(fields.text("work")?.parse()?),
                    other => return Err(bad(format!("`{other}` is not a policy"))),
                },
            },
            "sample" => Command::Sample,
            "final" => Command::Final,
            "stop" => Command::Stop,
            other => return Err(bad(format!("`{other}` is not a command"))),
        })
    }
}

/// Every record of one run, in order of time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Transcript {
    pub(crate) records: Vec<Record>,
}

impl Transcript {
    /// The lines of the transcript, one record each.
    pub(crate) fn lines(&self) -> Vec<String> {
        self.records.iter().map(ToString::to_string).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINES: &str = "\
0 n0 mark-start run=0 id=ab01
0 n0 mark-condition profile=limited-9k6 rate=9600 load=nominal over=1 delay=0 every=1000 loss=0 beacon_loss=0
0 n0 mark-condition profile=lossy-100ms rate=- load=light over=0 delay=100 every=- loss=100 beacon_loss=500
0 n1 mark-out peer=n3
3 n1 mark-stall peer=n2 length=2000
5 n1 mark-in peer=n3
6 n2 mark-stop
7 n2 entity-changed id=ddil/e1 owner=n1 version=1764300000000012 live=1
8 n2 entity-expired id=ddil/e1 owner=n1
9 n4 task-offered task=0011223344556677889900aabbccddeeff author=n0 owner=n4 assignee=ddil/e4 state=pending lost=0 cancel=0 detail=-
9 n0 task-changed task=0011223344556677889900aabbccddeeff author=n0 owner=n4 assignee=ddil/e4 state=running lost=0 cancel=0 detail=00000002
9 n4 task-cancel-requested task=00 author=n0 owner=n4 assignee=ddil/e4 state=running lost=0 cancel=1 detail=-
9 n0 task-lost task=00 author=n0 owner=n4 assignee=ddil/e4 state=failed:expired lost=1 cancel=1 detail=-
10 n0 call op=create target=ddil/e4 lifetime=60000 result=ok task=00 author=n0 owner=n4 assignee=ddil/e4 state=pending lost=0 cancel=0 detail=-
10 n0 call op=create target=ddil/e9 lifetime=60000 result=unknown-assignee
10 n0 call op=publish target=ddil/e0 lifetime=10000 result=ok version=17
10 n0 call op=subscribe target=ddil/** result=ok
10 n0 call op=update target=00 result=invalid-transition
11 n0 status last=1 adjacent=n1 reachable=n1,n2,n3 pending_requests=1 open_channels=2 links_ended_full_queue=0 publishes_dropped=3 publishes_without_subscriber=4 requests_timed_out=5 request_retransmissions=6 frames_unroutable=7 messages_old_run=8 skipped=9
11 n0 counters entities_dropped=1 creates_dropped=2 cancels_dropped=3 statuses_dropped=4 answers_dropped=5 undecodable=6 unsubscribed=7
11 n0 task task=00 author=n0 owner=n4 assignee=ddil/e4 state=cancelled lost=0 cancel=1 detail=0a
11 n0 entity id=ddil/e0 owner=n0 version=17 live=0
11 n0 memory peak_kib=20480
12 n3 note the runner stopped: an error with spaces
";

    #[test]
    fn every_record_reads_back_as_it_was_written() -> Result<(), ParseError> {
        let read = |text: &str| -> Result<Transcript, ParseError> {
            let records = text.lines().map(str::parse).collect::<Result<_, _>>()?;
            Ok(Transcript { records })
        };
        let transcript = read(LINES)?;
        assert_eq!(transcript.records.len(), LINES.lines().count());
        let written = transcript.lines();
        assert_eq!(written, LINES.lines().collect::<Vec<_>>());
        let again = read(&written.join("\n"))?;
        assert_eq!(again, transcript);
        Ok(())
    }

    #[test]
    fn a_condition_written_before_its_figures_reads_as_clear_links() -> Result<(), ParseError> {
        let record: Record =
            "0 n0 mark-condition profile=clear rate=- load=light over=0".parse()?;
        assert_eq!(
            record.what,
            What::Mark(Mark::Condition {
                profile: "clear".into(),
                rate_bps: None,
                load: "light".into(),
                over: false,
                delay: 0,
                every: None,
                loss_permille: 0,
                beacon_loss_permille: 0,
            })
        );
        Ok(())
    }

    #[test]
    fn every_command_reads_back_as_it_was_written() -> Result<(), ParseError> {
        let commands = [
            Command::Subscribe {
                pattern: "ddil/**".into(),
            },
            Command::Publish {
                entity: "ddil/e0".into(),
                size: 200,
                lifetime: 10_000,
            },
            Command::Create {
                assignee: "ddil/e3".into(),
                size: 100,
                lifetime: 60_000,
                work: None,
                cancel_after: None,
            },
            Command::Create {
                assignee: "ddil/e3".into(),
                size: 7,
                lifetime: 1,
                work: Some(Work {
                    reports: 20,
                    every: 10_000,
                }),
                cancel_after: Some(5_000),
            },
            Command::Agent {
                policy: Policy::Never,
            },
            Command::Agent {
                policy: Policy::Take(Work {
                    reports: 3,
                    every: 1_000,
                }),
            },
            Command::Sample,
            Command::Final,
            Command::Stop,
        ];
        for command in commands {
            let line = command.to_string();
            assert_eq!(line.parse::<Command>()?, command, "{line}");
        }
        Ok(())
    }

    #[test]
    fn a_line_that_is_not_a_record_or_a_command_is_refused() {
        for line in [
            "",
            "x n0 mark-stop",
            "1 0 mark-stop",
            "1 n0 nothing",
            "1 n0 mark-out peer=3",
            "1 n0 entity id=a owner=n1 version=x live=1",
            "1 n0 entity id=a owner=n1 version=1 live=2",
            "1 n0 task task=0 author=n0 owner=n1 assignee=a state=gone lost=0 cancel=0 detail=-",
            "1 n0 task task=0 author=n0 owner=n1 assignee=a state=ok lost=0 cancel=0 detail=abc",
        ] {
            assert!(line.parse::<Record>().is_err(), "{line}");
        }
        for line in ["", "publish entity=a", "agent policy=sometimes", "fly"] {
            assert!(line.parse::<Command>().is_err(), "{line}");
        }
    }
}
