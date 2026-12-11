//! Every order of events, within the bounds below, for one task between an author
//! and an owner. Both sides run the real `Engine`; between them sits the messaging
//! contract that `contract.rs` states (a request copy is handed over any number of
//! times, a request ends once with the answer of one copy or a timeout, the author
//! may give up its Create while copies are on their way, a notification or a response
//! older than one already handed over on the channel is dropped). The search is
//! breadth first, so the trace of a broken property is a shortest one.
//!
//! `.claude/skills/verify-task-lifecycle/SKILL.md` says what each property promises,
//! what the bounds leave out, and how to tell a defect from a modelling error.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt::Write as _;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    Engine, EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, Output, Pattern, Purpose,
    TaskId, TaskKind, TaskState, Time,
};
use model::{ChannelId, Event as MessagingEvent, NodeId, RequestId, ResponseToken};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const KIND: TaskKind = TaskKind::from_raw(7);

const MAX_STATES: usize = 1_500_000;

/// The scope of one exploration. Time moves in steps of `step_ms`, or to the next
/// deadline or timer if that comes sooner, up to `horizon_ms`. `wire_ms` is how long
/// a copy may spend between two nodes after the last one computed its remaining time:
/// messaging recomputes the remaining time at each hop when it takes the copy off its
/// queue and drops a copy with none left, but not the time on the link itself. With 0
/// a copy arrives with exactly the time its request has left and never after its
/// deadline. `copies` bounds how many copies of one request are handed over, and
/// `notices` how many times messaging tells the author the owner became unreachable
/// or reachable again.
#[derive(Debug, Clone, Copy)]
struct Bounds {
    name: &'static str,
    lifetime_ms: u64,
    horizon_ms: u64,
    step_ms: u64,
    wire_ms: u64,
    copies: u8,
    notices: u8,
}

const EXACT: Bounds = Bounds {
    name: "exact remaining",
    lifetime_ms: 90_000,
    horizon_ms: 270_000,
    step_ms: 30_000,
    wire_ms: 0,
    copies: 2,
    notices: 2,
};

const WIRE: Bounds = Bounds {
    name: "1 s on the wire",
    lifetime_ms: 60_000,
    horizon_ms: 180_000,
    step_ms: 30_000,
    wire_ms: 1_000,
    copies: 2,
    notices: 0,
};

/// A property broken under these bounds at the sync commit of the skill, and only after
/// a request copy reached an owner which had already forgotten the task. Each entry is
/// a finding, not an accepted behaviour: a break on a path where no such copy arrived
/// still fails the test, and once the engine is fixed the test fails until the entry
/// is removed.
const KNOWN_FINDINGS: &[(&str, Property)] = &[
    ("exact remaining", Property::AuthorReportsTheOwnersEnd),
    ("1 s on the wire", Property::OfferedOnce),
    ("1 s on the wire", Property::NoOfferAfterCancel),
    ("1 s on the wire", Property::AuthorReportsTheOwnersEnd),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Property {
    OfferedOnce,
    NoOfferAfterCancel,
    OwnerEndIsFinal,
    CancelledOnlyOnRequest,
    AuthorNeverGoesBack,
    AuthorReportsTheOwnersEnd,
}

const PROPERTIES: [Property; 6] = [
    Property::OfferedOnce,
    Property::NoOfferAfterCancel,
    Property::OwnerEndIsFinal,
    Property::CancelledOnlyOnRequest,
    Property::AuthorNeverGoesBack,
    Property::AuthorReportsTheOwnersEnd,
];

impl Property {
    fn says(self) -> &'static str {
        match self {
            Property::OfferedOnce => {
                "the owner offers a task to its agent at most once, even after it forgot the task"
            }
            Property::NoOfferAfterCancel => {
                "once the owner has handled the author's Cancel, it never offers the task"
            }
            Property::OwnerEndIsFinal => {
                "while the owner holds a task that ended, its end never changes"
            }
            Property::CancelledOnlyOnRequest => {
                "the owner ends a task Cancelled only after the author asked to cancel it"
            }
            Property::AuthorNeverGoesBack => {
                "the author's state of a task never moves back, and never changes once it ended"
            }
            Property::AuthorReportsTheOwnersEnd => {
                "an end the author reports is the first end the owner reached"
            }
        }
    }
}

/// States the search must reach, or a pass would say nothing about what they lead to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Witness {
    OwnerForgotAnEndedTask,
    CopyReachedAnOwnerThatForgot,
    CancelReachedTheOwner,
    CancelBeforeCreateAtTheOwner,
    AuthorLost,
    AuthorEndedOk,
    AuthorEndedCancelled,
    AuthorForgot,
}

const WITNESSES: [Witness; 8] = [
    Witness::OwnerForgotAnEndedTask,
    Witness::CopyReachedAnOwnerThatForgot,
    Witness::CancelReachedTheOwner,
    Witness::CancelBeforeCreateAtTheOwner,
    Witness::AuthorLost,
    Witness::AuthorEndedOk,
    Witness::AuthorEndedCancelled,
    Witness::AuthorForgot,
];

/// What happened so far that a property or the next choice depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Mark {
    CreateReachedOwner,
    CancelReachedOwner,
    CopyAfterForget,
    CancelCalled,
    AgentProgressed,
    OwnerUnreachable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Who {
    Author,
    Owner,
}

impl Who {
    fn other(self) -> Self {
        match self {
            Who::Author => Who::Owner,
            Who::Owner => Who::Author,
        }
    }

    fn node(self) -> NodeId {
        match self {
            Who::Author => NodeId::from_raw(1),
            Who::Owner => NodeId::from_raw(2),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Who::Author => "author",
            Who::Owner => "owner",
        }
    }
}

#[derive(Debug, Clone)]
struct Side {
    engine: Engine,
    open: BTreeSet<ChannelId>,
    high: BTreeMap<ChannelId, u64>,
    next_number: u64,
}

impl Side {
    fn new(engine: Engine) -> Self {
        Self {
            engine,
            open: BTreeSet::new(),
            high: BTreeMap::new(),
            next_number: 1,
        }
    }

    fn stamp(&mut self) -> u64 {
        let n = self.next_number;
        self.next_number += 1;
        n
    }
}

/// The engine's state as its derived `Debug` prints it, without the diagnostic tally,
/// which counts what was dropped and changes nothing the engine does next.
fn engine_print(engine: &Engine) -> String {
    let mut printed = format!("{engine:?}");
    if let Some(end) = printed.find(", tally: ") {
        printed.truncate(end);
    }
    printed
}

#[derive(Debug, Clone)]
struct Flight {
    from: Who,
    id: u64,
    payload: Vec<u8>,
    number: u64,
    sent_at: u64,
    deadline_at: u64,
    copies: u8,
    responses: Vec<(Vec<u8>, Option<u64>)>,
    ended: bool,
}

impl Flight {
    /// The time a copy handed over now carries, if one can be handed over. Before the
    /// deadline it carries exactly the time left. At or after it, a copy can still
    /// arrive if it left a node less than `wire_ms` ago, while it had time left; it
    /// carries what it had when it left, and the search takes the earliest it can
    /// have left, so the most time. A copy late by its time on the wire is what can
    /// reach an owner that already forgot the task. One that arrives early with a
    /// little more time only makes the owner hold the task a little longer, and the
    /// bounds leave it out to keep the search short.
    fn remaining(&self, now: u64, wire_ms: u64) -> Option<u64> {
        if now < self.deadline_at {
            return Some(self.deadline_at - now);
        }
        let left = self.sent_at.max(now.saturating_sub(wire_ms));
        (now < self.deadline_at + wire_ms && left < self.deadline_at)
            .then(|| self.deadline_at - left)
    }
}

#[derive(Debug, Clone)]
struct Note {
    from: Who,
    payload: Vec<u8>,
    number: u64,
}

#[derive(Debug, Clone, Default, Hash)]
struct History {
    offers: u8,
    owner_first_end: Option<TaskState>,
    owner_last: Option<TaskState>,
    author_last: Option<TaskState>,
    notices_left: u8,
    marks: BTreeSet<Mark>,
}

#[derive(Debug, Clone, Copy)]
enum Action {
    Copy(usize),
    Answer(usize, usize),
    Note(usize),
    TimeOut(usize),
    Timer(Who),
    Agent(TaskState, u8),
    Cancel,
    Notice,
    Advance(u64),
}

#[derive(Debug, Clone)]
struct World {
    now: u64,
    task: TaskId,
    author: Side,
    owner: Side,
    flights: Vec<Flight>,
    notes: Vec<Note>,
    sent: BTreeMap<(Who, u8), u8>,
    history: History,
    broken: Vec<Property>,
    witnessed: Vec<Witness>,
}

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn seconds(ms: u64) -> String {
    if ms.is_multiple_of(1_000) {
        format!("{}s", ms / 1_000)
    } else {
        format!("{ms}ms")
    }
}

fn describe(payload: &[u8]) -> String {
    match Message::decode(payload) {
        Ok(Message::Create(_)) => "Create".to_owned(),
        Ok(Message::Cancel(c)) => format!(
            "Cancel(before_status: {}, remaining_ms: {})",
            c.before_status, c.remaining_ms
        ),
        Ok(Message::Status(s)) => format!("Status({:?})", s.state),
        Ok(Message::Unknown(_)) => "Unknown".to_owned(),
        Ok(Message::Receipt(_)) => "Receipt".to_owned(),
        Ok(Message::Entity(_)) => "Entity".to_owned(),
        Err(_) => "nothing".to_owned(),
    }
}

fn purpose_index(purpose: Purpose) -> u8 {
    match purpose {
        Purpose::Create => 0,
        Purpose::Cancel => 1,
        Purpose::Done => 2,
    }
}

impl World {
    fn new(bounds: &Bounds) -> TestResult<Self> {
        let mut author = Engine::new(Who::Author.node(), 1_000, [1; 32]);
        author.subscribe(Pattern::prefix(Vec::new())?)?;
        let mut owner = Engine::new(Who::Owner.node(), 1_000, [2; 32]);
        owner.publish_entity(
            at(0),
            NewEntity {
                id: EntityId::new("e")?,
                kind: EntityKind::from_raw(1),
                lifetime: Duration::from_secs(1_000_000),
                accepts: vec![KIND],
                live: true,
                body: Vec::new(),
            },
        )?;
        while let Some(o) = owner.poll_output() {
            if let Output::Publish { topic, payload } = o {
                author.handle_published(at(0), Who::Owner.node(), &topic, &payload);
            }
        }
        while author.poll_output().is_some() {}
        author.handle_reachable(at(0), Who::Owner.node());
        owner.handle_reachable(at(0), Who::Author.node());
        let view = author.create_task(
            at(0),
            NewTask {
                assignee: EntityId::new("e")?,
                kind: KIND,
                lifetime: Duration::from_millis(bounds.lifetime_ms),
                spec: b"go".to_vec(),
            },
        )?;
        let mut world = World {
            now: 0,
            task: view.id,
            author: Side::new(author),
            owner: Side::new(owner),
            flights: Vec::new(),
            notes: Vec::new(),
            sent: BTreeMap::new(),
            history: History {
                notices_left: bounds.notices,
                ..History::default()
            },
            broken: Vec::new(),
            witnessed: Vec::new(),
        };
        world.drain(Who::Author);
        world.check_author();
        Ok(world)
    }

    fn side(&mut self, who: Who) -> &mut Side {
        match who {
            Who::Author => &mut self.author,
            Who::Owner => &mut self.owner,
        }
    }

    fn marked(&self, mark: Mark) -> bool {
        self.history.marks.contains(&mark)
    }

    fn mark(&mut self, mark: Mark) {
        self.history.marks.insert(mark);
    }

    /// Two worlds that differ only in the channel numbers they stamped, but not in
    /// how those numbers compare, behave alike: messaging only compares a number
    /// with the highest one handed over, and a new one is above all. So the numbers
    /// each side stamped are hashed by their rank.
    fn ranks(&self, stamper: Who) -> BTreeMap<u64, u64> {
        let mut values = BTreeSet::from([0]);
        for f in &self.flights {
            if f.from == stamper {
                values.insert(f.number);
            } else {
                values.extend(f.responses.iter().filter_map(|r| r.1));
            }
        }
        values.extend(
            self.notes
                .iter()
                .filter(|n| n.from == stamper)
                .map(|n| n.number),
        );
        let (stamping, receiving) = match stamper {
            Who::Author => (&self.author, &self.owner),
            Who::Owner => (&self.owner, &self.author),
        };
        values.extend(receiving.high.values().copied());
        values.insert(stamping.next_number);
        values.into_iter().zip(0..).collect()
    }

    fn fingerprint(&self) -> u128 {
        let ranks = [self.ranks(Who::Author), self.ranks(Who::Owner)];
        let [author_ranks, owner_ranks] = &ranks;
        let rank = |stamper: Who, n: u64| {
            let ranks = match stamper {
                Who::Author => author_ranks,
                Who::Owner => owner_ranks,
            };
            ranks.get(&n).copied().unwrap_or(u64::MAX)
        };
        let author = engine_print(&self.author.engine);
        let owner = engine_print(&self.owner.engine);
        let mut first = DefaultHasher::new();
        let mut second = DefaultHasher::new();
        0xA5u8.hash(&mut second);
        for hasher in [&mut first, &mut second] {
            self.now.hash(hasher);
            for (who, side, print) in [
                (Who::Author, &self.author, &author),
                (Who::Owner, &self.owner, &owner),
            ] {
                print.hash(hasher);
                side.open.hash(hasher);
                for (channel, n) in &side.high {
                    (channel, rank(who.other(), *n)).hash(hasher);
                }
                rank(who, side.next_number).hash(hasher);
            }
            for f in &self.flights {
                (f.from, f.id, &f.payload, rank(f.from, f.number)).hash(hasher);
                (f.sent_at, f.deadline_at, f.copies, f.ended).hash(hasher);
                for (payload, n) in &f.responses {
                    (payload, n.map(|n| rank(f.from.other(), n))).hash(hasher);
                }
            }
            for n in &self.notes {
                (n.from, &n.payload, rank(n.from, n.number)).hash(hasher);
            }
            self.sent.hash(hasher);
            self.history.hash(hasher);
        }
        (u128::from(first.finish()) << 64) | u128::from(second.finish())
    }

    /// Carries out what an engine gave back, as coordination-node does, and checks
    /// the owner's events.
    fn drain(&mut self, who: Who) {
        loop {
            let Some(output) = self.side(who).engine.poll_output() else {
                return;
            };
            match output {
                Output::Request {
                    payload,
                    deadline,
                    tag,
                    ..
                } => {
                    let purpose = purpose_index(tag.purpose);
                    let count = self.sent.entry((who, purpose)).or_insert(0);
                    *count += 1;
                    let base = match who {
                        Who::Author => 1_000,
                        Who::Owner => 2_000,
                    };
                    let id = base + 10 * u64::from(purpose) + u64::from(*count);
                    let now = self.now;
                    let side = self.side(who);
                    side.engine.request_sent(tag, RequestId::from_raw(id));
                    let number = side.stamp();
                    self.flights.push(Flight {
                        from: who,
                        id,
                        payload,
                        number,
                        sent_at: now,
                        deadline_at: now + millis(deadline),
                        copies: 0,
                        responses: Vec::new(),
                        ended: false,
                    });
                }
                Output::Abandon { request, .. } => {
                    if let Some(f) = self
                        .flights
                        .iter_mut()
                        .find(|f| f.from == who && f.id == request.as_raw())
                    {
                        f.ended = true;
                        f.responses.clear();
                    }
                }
                Output::Notify { payload, .. } => {
                    let number = self.side(who).stamp();
                    self.notes.push(Note {
                        from: who,
                        payload,
                        number,
                    });
                }
                Output::OpenChannel { channel, .. } => {
                    let side = self.side(who);
                    if side.open.insert(channel) {
                        side.high.insert(channel, 0);
                    }
                }
                Output::CloseChannel { channel, .. } => {
                    let side = self.side(who);
                    side.open.remove(&channel);
                    side.high.remove(&channel);
                    if who == Who::Owner {
                        if self.history.owner_first_end.is_some() {
                            self.witnessed.push(Witness::OwnerForgotAnEndedTask);
                        }
                        self.history.owner_last = None;
                    }
                }
                Output::Event(event) if who == Who::Owner => self.owner_event(&event),
                _ => {}
            }
        }
    }

    fn owner_event(&mut self, event: &Event) {
        match event {
            Event::TaskOffered(_) => {
                self.history.offers = self.history.offers.saturating_add(1);
                if self.history.offers > 1 {
                    self.broken.push(Property::OfferedOnce);
                }
                if self.marked(Mark::CancelReachedOwner) {
                    self.broken.push(Property::NoOfferAfterCancel);
                }
            }
            Event::TaskChanged(view) => {
                if let Some(last @ TaskState::Done(_)) = self.history.owner_last
                    && view.state != last
                {
                    self.broken.push(Property::OwnerEndIsFinal);
                }
                if view.state == TaskState::Done(Outcome::Cancelled)
                    && !self.marked(Mark::CancelCalled)
                {
                    self.broken.push(Property::CancelledOnlyOnRequest);
                }
                if view.state.is_done() && self.history.owner_first_end.is_none() {
                    self.history.owner_first_end = Some(view.state);
                }
                self.history.owner_last = Some(view.state);
            }
            _ => {}
        }
    }

    fn check_author(&mut self) {
        let view = self.author.engine.task(&self.task);
        let state = view.as_ref().map(|v| v.state);
        if let (Some(before), Some(now)) = (self.history.author_last, state)
            && (now < before || (before.is_done() && now != before))
        {
            self.broken.push(Property::AuthorNeverGoesBack);
        }
        if let Some(end @ TaskState::Done(outcome)) = state {
            if self.history.owner_first_end != Some(end) {
                self.broken.push(Property::AuthorReportsTheOwnersEnd);
            }
            match outcome {
                Outcome::Ok => self.witnessed.push(Witness::AuthorEndedOk),
                Outcome::Cancelled => self.witnessed.push(Witness::AuthorEndedCancelled),
                Outcome::Failed(_) => {}
            }
        }
        if view.as_ref().is_some_and(|v| v.lost) {
            self.witnessed.push(Witness::AuthorLost);
        }
        if self.history.author_last.is_some() && state.is_none() {
            self.witnessed.push(Witness::AuthorForgot);
        }
        self.history.author_last = state;
    }

    fn timers_due(&self) -> Vec<Action> {
        let mut due = Vec::new();
        for (k, f) in self.flights.iter().enumerate() {
            if !f.ended && f.deadline_at <= self.now {
                due.push(Action::TimeOut(k));
            }
        }
        for (who, side) in [(Who::Author, &self.author), (Who::Owner, &self.owner)] {
            if side
                .engine
                .poll_timeout()
                .is_some_and(|t| t.as_millis() <= self.now)
            {
                due.push(Action::Timer(who));
            }
        }
        due
    }

    fn agent_choices(&self) -> Vec<Action> {
        let Some(view) = self.owner.engine.task(&self.task) else {
            return Vec::new();
        };
        let ok = Action::Agent(TaskState::Done(Outcome::Ok), 0);
        match view.state {
            TaskState::Pending => vec![Action::Agent(TaskState::Running, 0), ok],
            TaskState::Running => {
                let mut choices = vec![ok];
                if !self.marked(Mark::AgentProgressed) {
                    choices.push(Action::Agent(TaskState::Running, 1));
                }
                choices.push(Action::Agent(TaskState::Done(Outcome::Cancelled), 0));
                choices
            }
            TaskState::Done(_) => Vec::new(),
        }
    }

    fn actions(&self, bounds: &Bounds) -> Vec<Action> {
        let mut out = Vec::new();
        for (k, f) in self.flights.iter().enumerate() {
            if f.copies < bounds.copies && f.remaining(self.now, bounds.wire_ms).is_some() {
                out.push(Action::Copy(k));
            }
            if !f.ended {
                out.extend((0..f.responses.len()).map(|pick| Action::Answer(k, pick)));
            }
        }
        out.extend((0..self.notes.len()).map(Action::Note));
        let due = self.timers_due();
        let idle = due.is_empty();
        out.extend(due);
        out.extend(self.agent_choices());
        if !self.marked(Mark::CancelCalled)
            && self
                .author
                .engine
                .task(&self.task)
                .is_some_and(|v| !v.state.is_done())
        {
            out.push(Action::Cancel);
        }
        if self.history.notices_left > 0 {
            out.push(Action::Notice);
        }
        if idle {
            let next_due = self
                .flights
                .iter()
                .filter(|f| !f.ended)
                .map(|f| f.deadline_at)
                .chain(
                    [&self.author.engine, &self.owner.engine]
                        .into_iter()
                        .filter_map(Engine::poll_timeout)
                        .map(Time::as_millis),
                )
                .filter(|&t| t > self.now)
                .min()
                .unwrap_or(u64::MAX);
            let next_step = (self.now / bounds.step_ms + 1) * bounds.step_ms;
            let to = next_step.min(next_due);
            if to <= bounds.horizon_ms {
                out.push(Action::Advance(to));
            }
        }
        out
    }

    fn apply(&mut self, action: Action, bounds: &Bounds) -> String {
        let label = match action {
            Action::Copy(k) => self.hand_over_copy(k, bounds),
            Action::Answer(k, pick) => self.answer(k, pick),
            Action::Note(k) => self.hand_over_note(k),
            Action::TimeOut(k) => self.time_out(k),
            Action::Timer(who) => {
                let now = at(self.now);
                self.side(who).engine.handle_timeout(now);
                self.drain(who);
                format!("the {}'s handle_timeout runs", who.name())
            }
            Action::Agent(state, detail) => self.agent(state, detail),
            Action::Cancel => {
                self.mark(Mark::CancelCalled);
                let result = self.author.engine.cancel_task(at(self.now), self.task);
                self.drain(Who::Author);
                let refused = if result.is_err() { ", refused" } else { "" };
                format!("the author calls cancel_task{refused}")
            }
            Action::Notice => self.notice(),
            Action::Advance(to) => {
                self.now = to;
                String::new()
            }
        };
        self.check_author();
        let now = self.now;
        self.flights.retain(|f| {
            !f.ended || (f.copies < bounds.copies && f.remaining(now, bounds.wire_ms).is_some())
        });
        if label.is_empty() {
            format!("time passes to t={}", seconds(now))
        } else {
            format!("t={}: {label}", seconds(now))
        }
    }

    fn hand_over_copy(&mut self, k: usize, bounds: &Bounds) -> String {
        let now = self.now;
        let Some(f) = self.flights.get_mut(k) else {
            return "nothing (no such request)".to_owned();
        };
        f.copies += 1;
        let f = f.clone();
        let Some(remaining) = f.remaining(now, bounds.wire_ms) else {
            return "nothing (the copy has no time left)".to_owned();
        };
        let to = f.from.other();
        let channel = self.task.channel();
        let owner_forgot = to == Who::Owner
            && self.history.owner_first_end.is_some()
            && self.owner.engine.task(&self.task).is_none();
        if owner_forgot {
            self.mark(Mark::CopyAfterForget);
            self.witnessed.push(Witness::CopyReachedAnOwnerThatForgot);
        }
        let request = Message::decode(&f.payload);
        let is_cancel = to == Who::Owner && matches!(request, Ok(Message::Cancel(_)));
        if to == Who::Owner && matches!(request, Ok(Message::Create(_))) {
            self.mark(Mark::CreateReachedOwner);
        }
        if is_cancel {
            if !self.marked(Mark::CreateReachedOwner) {
                self.witnessed.push(Witness::CancelBeforeCreateAtTheOwner);
            }
            self.mark(Mark::CancelReachedOwner);
            self.witnessed.push(Witness::CancelReachedTheOwner);
        }
        let side = self.side(to);
        if let Some(high) = side.high.get_mut(&channel) {
            *high = (*high).max(f.number);
        }
        let reply = side.engine.handle_event(
            at(now),
            MessagingEvent::Request {
                claimed: f.from.node(),
                channel: Some(channel),
                token: ResponseToken::new(f.from.node(), RequestId::from_raw(f.id), Some(channel)),
                remaining: Duration::from_millis(remaining),
                payload: f.payload.clone(),
            },
        );
        self.drain(to);
        let payload = reply.map(|r| r.payload).unwrap_or_default();
        let side = self.side(to);
        let number = side.open.contains(&channel).then(|| side.stamp());
        let answer = describe(&payload);
        if let Some(f) = self.flights.get_mut(k)
            && !f.ended
        {
            f.responses.push((payload, number));
        }
        let forgot = if owner_forgot {
            ", the owner had forgotten the task"
        } else {
            ""
        };
        format!(
            "the {} handles a copy of the {}'s {} (remaining {}{forgot}) and answers {answer}",
            to.name(),
            f.from.name(),
            describe(&f.payload),
            seconds(remaining),
        )
    }

    fn answer(&mut self, k: usize, pick: usize) -> String {
        let channel = self.task.channel();
        let Some(f) = self.flights.get_mut(k) else {
            return "nothing (no such request)".to_owned();
        };
        f.ended = true;
        let response = f.responses.get(pick).cloned();
        f.responses.clear();
        let (from, id, request_was) = (f.from, f.id, describe(&f.payload));
        let Some((payload, number)) = response else {
            return "nothing (no such response)".to_owned();
        };
        let now = at(self.now);
        let side = self.side(from);
        let delivered = match (number, side.high.get_mut(&channel)) {
            (Some(n), Some(high)) if n <= *high => None,
            (Some(n), Some(high)) => {
                *high = n;
                Some(payload)
            }
            _ => Some(payload),
        };
        let what = delivered
            .as_deref()
            .map_or("no payload (stale on the channel)".to_owned(), describe);
        side.engine.handle_event(
            now,
            MessagingEvent::Answered {
                request: RequestId::from_raw(id),
                payload: delivered,
            },
        );
        self.drain(from);
        format!(
            "the {}'s {request_was} request is answered with {what}",
            from.name()
        )
    }

    fn hand_over_note(&mut self, k: usize) -> String {
        if k >= self.notes.len() {
            return "nothing (no such notification)".to_owned();
        }
        let note = self.notes.remove(k);
        let channel = self.task.channel();
        let to = note.from.other();
        let now = at(self.now);
        let side = self.side(to);
        let fresh = match side.high.get_mut(&channel) {
            Some(high) if note.number > *high => {
                *high = note.number;
                true
            }
            _ => false,
        };
        if fresh {
            side.engine
                .handle_notification(now, note.from.node(), Some(channel), &note.payload);
            self.drain(to);
        }
        let stale = if fresh {
            ""
        } else {
            ", which drops it as stale"
        };
        format!(
            "the {}'s notification {} reaches the {}{stale}",
            note.from.name(),
            describe(&note.payload),
            to.name(),
        )
    }

    fn time_out(&mut self, k: usize) -> String {
        let Some(f) = self.flights.get_mut(k) else {
            return "nothing (no such request)".to_owned();
        };
        f.ended = true;
        f.responses.clear();
        let (from, id, request_was) = (f.from, f.id, describe(&f.payload));
        let now = at(self.now);
        self.side(from).engine.handle_event(
            now,
            MessagingEvent::TimedOut {
                request: RequestId::from_raw(id),
            },
        );
        self.drain(from);
        format!("the {}'s {request_was} request times out", from.name())
    }

    fn agent(&mut self, state: TaskState, detail: u8) -> String {
        if state == TaskState::Running && detail == 1 {
            self.mark(Mark::AgentProgressed);
        }
        let result = self
            .owner
            .engine
            .update_task(at(self.now), self.task, state, vec![detail]);
        self.drain(Who::Owner);
        let refused = if result.is_err() { ", refused" } else { "" };
        format!("the owner's agent calls update_task({state:?}){refused}")
    }

    fn notice(&mut self) -> String {
        self.history.notices_left = self.history.notices_left.saturating_sub(1);
        let now = at(self.now);
        let owner = Who::Owner.node();
        let label = if self.marked(Mark::OwnerUnreachable) {
            self.history.marks.remove(&Mark::OwnerUnreachable);
            self.author.engine.handle_reachable(now, owner);
            "messaging tells the author the owner is reachable"
        } else {
            self.mark(Mark::OwnerUnreachable);
            self.author
                .engine
                .handle_event(now, MessagingEvent::Unreachable(owner));
            "messaging tells the author the owner is unreachable"
        };
        self.drain(Who::Author);
        label.to_owned()
    }
}

#[derive(Debug, Default)]
struct Report {
    states: usize,
    truncated: bool,
    broken: BTreeMap<(Property, bool), String>,
    witnessed: BTreeSet<Witness>,
}

fn trace(seen: &BTreeMap<u128, (u128, String)>, mut at: u128, last: &str) -> String {
    let mut steps = vec![last.to_owned()];
    while let Some((parent, label)) = seen.get(&at) {
        if *parent == at {
            break;
        }
        steps.push(label.clone());
        at = *parent;
    }
    steps.reverse();
    let mut text = String::new();
    for (i, step) in steps.iter().enumerate() {
        let _ = writeln!(text, "  {}. {step}", i + 1);
    }
    text
}

fn explore(bounds: &Bounds) -> TestResult<Report> {
    let mut report = Report::default();
    let start = World::new(bounds)?;
    let root = start.fingerprint();
    let mut seen: BTreeMap<u128, (u128, String)> = BTreeMap::new();
    seen.insert(root, (root, String::new()));
    let mut queue = VecDeque::from([(start, root)]);
    while let Some((world, parent)) = queue.pop_front() {
        for action in world.actions(bounds) {
            let mut next = world.clone();
            next.broken.clear();
            next.witnessed.clear();
            let label = next.apply(action, bounds);
            report.witnessed.extend(next.witnessed.iter().copied());
            let after_forget = next.marked(Mark::CopyAfterForget);
            for property in &next.broken {
                report
                    .broken
                    .entry((*property, after_forget))
                    .or_insert_with(|| trace(&seen, parent, &label));
            }
            let fingerprint = next.fingerprint();
            if seen.contains_key(&fingerprint) {
                continue;
            }
            seen.insert(fingerprint, (parent, label));
            if seen.len() > MAX_STATES {
                report.truncated = true;
                report.states = seen.len();
                return Ok(report);
            }
            queue.push_back((next, fingerprint));
        }
    }
    report.states = seen.len();
    Ok(report)
}

fn verdicts(bounds: &Bounds) -> TestResult<Vec<String>> {
    let report = explore(bounds)?;
    let name = bounds.name;
    let mut failures = Vec::new();
    if report.truncated {
        failures.push(format!(
            "[{name}] the search stopped after {MAX_STATES} states, so a pass would cover only part of the bounds: tighten them, or find what made the state space grow"
        ));
    }
    for w in WITNESSES {
        if !report.witnessed.contains(&w) {
            failures.push(format!(
                "[{name}] the search never reached {w:?}, so a pass says nothing about it"
            ));
        }
    }
    for p in PROPERTIES {
        let known = KNOWN_FINDINGS.contains(&(name, p));
        for after_forget in [false, true] {
            let how = if after_forget {
                "by a copy that reached an owner which had forgotten the task"
            } else {
                "while no copy reached an owner which had forgotten the task"
            };
            match (report.broken.get(&(p, after_forget)), known && after_forget) {
                (Some(steps), false) => failures.push(format!(
                    "[{name}] {p:?} is broken {how}: {}.\n  Shortest trace ({} states explored; the author created the task at t=0s with a {} lifetime):\n{steps}",
                    p.says(),
                    report.states,
                    seconds(bounds.lifetime_ms),
                )),
                (None, true) if !report.truncated => failures.push(format!(
                    "[{name}] the known finding {p:?} no longer reproduces: remove it from KNOWN_FINDINGS and from the skill"
                )),
                _ => {}
            }
        }
    }
    Ok(failures)
}

#[test]
fn with_exact_remaining_times_every_order_of_events_keeps_the_task_lifecycle_promises() -> TestResult
{
    let failures = verdicts(&EXACT)?;
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    Ok(())
}

#[test]
fn with_one_second_on_the_wire_every_order_of_events_keeps_the_task_lifecycle_promises()
-> TestResult {
    let failures = verdicts(&WIRE)?;
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    Ok(())
}
