use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::Duration;

use coordination_proto::wire::Message;
use coordination_proto::{
    Cause, Engine, EntityId, EntityKind, Event, NewEntity, NewTask, Outcome, Output, Purpose,
    RequestTag, TaskId, TaskKind, TaskState, Time,
};
use model::{ChannelId, Event as MessagingEvent, NodeId, Pattern, RequestId};
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;

const KIND: TaskKind = TaskKind::from_raw(7);

type Check<T = ()> = Result<T, TestCaseError>;

fn ok<T, E: Debug>(result: Result<T, E>) -> Check<T> {
    result.map_err(|e| TestCaseError::fail(format!("{e:?}")))
}

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn id_of(tag: RequestTag) -> RequestId {
    let mut first = [0u8; 8];
    first.copy_from_slice(&tag.task.as_bytes()[..8]);
    let purpose = match tag.purpose {
        Purpose::Create => 0,
        Purpose::Cancel => 1,
        Purpose::Done => 2,
    };
    RequestId::from_raw(
        u64::from_le_bytes(first)
            .wrapping_mul(3)
            .wrapping_add(purpose),
    )
}

fn task_of(channel: ChannelId) -> TaskId {
    TaskId::from_channel(channel)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn entity(lifetime_ms: u64) -> Check<NewEntity> {
    Ok(NewEntity {
        id: ok(EntityId::new("e"))?,
        kind: EntityKind::from_raw(1),
        lifetime: Duration::from_millis(lifetime_ms),
        accepts: vec![KIND],
        live: true,
        body: Vec::new(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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
}

#[derive(Debug, Clone)]
struct Flight {
    from: Who,
    channel: ChannelId,
    payload: Vec<u8>,
    tag: RequestTag,
    number: u64,
    sent_at: u64,
    deadline_at: u64,
    responses: Vec<(Vec<u8>, Option<u64>)>,
    ended: bool,
}

#[derive(Debug, Clone)]
struct Note {
    from: Who,
    channel: ChannelId,
    payload: Vec<u8>,
    number: u64,
    done: bool,
}

#[derive(Debug)]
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

    fn outputs(&mut self) -> Vec<Output> {
        let mut out = Vec::new();
        while let Some(o) = self.engine.poll_output() {
            if let Output::Request { tag, .. } = &o {
                self.engine.request_sent(*tag, id_of(*tag));
            }
            out.push(o);
        }
        out
    }
}

/// One author and one owner over a model of the messaging contract and
/// Every copy of a request is handed over, a request ends once, with the
/// answer of one delivered copy or a timeout, and a notification or a response on a
/// channel is dropped once a newer message of its sender on that channel was handed
/// over. A copy carries the time its request had left when it left the node that
/// sent it last, so never less than the request has left when the copy is handed
/// over, and one handed over at or after the deadline carries none. The owner may publish its entity again with a lifetime short enough to
/// expire, so a Create or a Cancel can reach an owner that holds no live record of
/// it. The model never replaces the owner's engine, it only tells each side that the
/// other restarted (`notice`): an owner restart is checked by the engine test
/// `a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task`,
/// which builds the restarted owner's engine anew, and by the DDIL test
/// `a_node_started_again_rejoins_and_its_tasks_are_lost_at_their_authors` of
/// coordination-ddil. What each property catches, shown by breaking the
/// engine:
/// T1 the DONE guard of `apply_status`; T2 the held check of `on_create`; T3 the
/// cancelled flag of `store_owned` and a record check in `on_cancel`; T10 the "already requested" return of
/// `cancel_task`; T6 the `owner_cancel` call of `on_cancel`. The state rank check of
/// `apply_status` is not reachable here, since the channel order already keeps an
/// older Status away; the engine test
/// `duplicated_and_reordered_statuses_never_move_a_task_backwards` catches it.
/// O5: once the owner has handled a Cancel for a task it held PENDING, the task is
/// never offered again and never RUNNING while it is held, caught by the PENDING arm
/// of `owner_cancel`; once it handled one for a RUNNING task, the agent was told
/// exactly once, caught by the `cancel_requested` guard and the
/// `TaskCancelRequested` event of `owner_cancel`.
/// A11: the author gives up only a Create whose result it still waits for, and the
/// model then hands it no result, as messaging promises (Giving up a
/// request); every property above must hold with that.
#[derive(Debug)]
struct Model {
    now: u64,
    author: Side,
    owner: Side,
    flights: Vec<Flight>,
    notes: Vec<Note>,
    tasks: Vec<TaskId>,
    author_states: BTreeMap<TaskId, TaskState>,
    offers: BTreeMap<TaskId, u32>,
    create_seen: BTreeSet<TaskId>,
    cancel_first: BTreeSet<TaskId>,
    cancelled_pending: BTreeSet<TaskId>,
    told: BTreeMap<TaskId, u32>,
    sent: BTreeMap<(Who, RequestTag), u32>,
}

impl Model {
    fn new() -> Check<Self> {
        let mut author = Engine::new(Who::Author.node(), 1_000, [1; 32]);
        ok(author.subscribe(ok(Pattern::prefix(Vec::new()))?))?;
        let mut owner = Engine::new(Who::Owner.node(), 1_000, [2; 32]);
        ok(owner.publish_entity(at(0), entity(1_000_000_000)?))?;
        while let Some(o) = owner.poll_output() {
            if let Output::Publish { topic, payload } = o {
                author.handle_published(at(0), Who::Owner.node(), &topic, &payload);
            }
        }
        while author.poll_output().is_some() {}
        author.handle_reachable(at(0), Who::Owner.node());
        owner.handle_reachable(at(0), Who::Author.node());
        Ok(Self {
            now: 0,
            author: Side::new(author),
            owner: Side::new(owner),
            flights: Vec::new(),
            notes: Vec::new(),
            tasks: Vec::new(),
            author_states: BTreeMap::new(),
            offers: BTreeMap::new(),
            create_seen: BTreeSet::new(),
            cancel_first: BTreeSet::new(),
            cancelled_pending: BTreeSet::new(),
            told: BTreeMap::new(),
            sent: BTreeMap::new(),
        })
    }

    fn side(&mut self, who: Who) -> &mut Side {
        match who {
            Who::Author => &mut self.author,
            Who::Owner => &mut self.owner,
        }
    }

    fn flush(&mut self, who: Who, from_timer: bool) -> Check {
        for o in self.side(who).outputs() {
            match o {
                Output::OpenChannel { peer, channel } => {
                    prop_assert_eq!(peer, who.other().node());
                    let side = self.side(who);
                    if side.open.insert(channel) {
                        side.high.insert(channel, 0);
                    }
                }
                Output::CloseChannel { peer, channel } => {
                    prop_assert_eq!(peer, who.other().node());
                    let side = self.side(who);
                    side.open.remove(&channel);
                    side.high.remove(&channel);
                    if who == Who::Owner {
                        let task = task_of(channel);
                        self.offers.remove(&task);
                        self.cancelled_pending.remove(&task);
                        self.told.remove(&task);
                        self.sent.remove(&(
                            Who::Owner,
                            RequestTag {
                                task,
                                purpose: Purpose::Done,
                            },
                        ));
                    }
                }
                Output::Request {
                    dst,
                    channel,
                    payload,
                    deadline,
                    tag,
                } => {
                    prop_assert_eq!(dst, who.other().node());
                    prop_assert_eq!(channel, tag.task.channel());
                    self.on_request(who, from_timer, payload, deadline, tag)?;
                }
                Output::Abandon { request, tag } => {
                    prop_assert_eq!(request, id_of(tag));
                    self.on_abandon(who, tag)?;
                }
                Output::Notify {
                    dst,
                    channel,
                    payload,
                } => {
                    prop_assert!(!from_timer, "T10: a timer notified");
                    prop_assert_eq!((who, dst), (Who::Owner, Who::Author.node()));
                    let side = self.side(who);
                    prop_assert!(
                        side.open.contains(&channel),
                        "a notification on a closed channel"
                    );
                    let number = side.stamp();
                    self.notes.push(Note {
                        from: who,
                        channel,
                        payload,
                        number,
                        done: false,
                    });
                }
                Output::Event(Event::TaskOffered(view)) => {
                    prop_assert_eq!(who, Who::Owner);
                    prop_assert!(
                        !self.cancel_first.contains(&view.id),
                        "T3: a task cancelled before its Create was offered"
                    );
                    prop_assert!(
                        !self.cancelled_pending.contains(&view.id),
                        "O5: a task the owner cancelled PENDING was offered again"
                    );
                    let count = self.offers.entry(view.id).or_insert(0);
                    *count += 1;
                    prop_assert!(*count <= 1, "T2: offered twice while held");
                }
                Output::Event(Event::TaskChanged(view)) if who == Who::Owner => {
                    prop_assert!(
                        view.state != TaskState::Running
                            || !self.cancelled_pending.contains(&view.id),
                        "O5: a task the owner cancelled PENDING became RUNNING"
                    );
                }
                Output::Event(Event::TaskCancelRequested(view)) => {
                    prop_assert_eq!(who, Who::Owner);
                    let count = self.told.entry(view.id).or_insert(0);
                    *count += 1;
                    prop_assert!(*count <= 1, "O5: the agent was told of a cancel twice");
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn on_request(
        &mut self,
        who: Who,
        from_timer: bool,
        payload: Vec<u8>,
        deadline: Duration,
        tag: RequestTag,
    ) -> Check {
        let channel = tag.task.channel();
        prop_assert!(
            self.side(who).open.contains(&channel),
            "a request on a closed channel"
        );
        if from_timer {
            prop_assert_eq!(
                (who, tag.purpose),
                (Who::Owner, Purpose::Done),
                "T10: a timer sent"
            );
            prop_assert_eq!(
                self.owner.engine.task(&tag.task).map(|v| v.state),
                Some(TaskState::Done(Outcome::Failed(Cause::Expired))),
                "T10: a timer sent for a task it did not fail"
            );
        }
        let expected = match who {
            Who::Author => [Purpose::Create, Purpose::Cancel].contains(&tag.purpose),
            Who::Owner => tag.purpose == Purpose::Done,
        };
        prop_assert!(expected, "{:?} from {:?}", tag, who);
        let count = self.sent.entry((who, tag)).or_insert(0);
        *count += 1;
        prop_assert!(*count <= 1, "T10: {:?} requested twice", tag);
        let number = self.side(who).stamp();
        self.flights.push(Flight {
            from: who,
            channel,
            payload,
            tag,
            number,
            sent_at: self.now,
            deadline_at: self.now + millis(deadline),
            responses: Vec::new(),
            ended: false,
        });
        Ok(())
    }

    /// A11: only the author gives up a request, only its Create, and only one whose
    /// result it still waits for. The request then ends with no result; its copies
    /// already on their way may still arrive.
    fn on_abandon(&mut self, who: Who, tag: RequestTag) -> Check {
        prop_assert_eq!(
            (who, tag.purpose),
            (Who::Author, Purpose::Create),
            "A11: abandoned {:?} from {:?}",
            tag,
            who
        );
        let flight = self
            .flights
            .iter_mut()
            .find(|f| f.from == who && f.tag == tag && !f.ended);
        prop_assert!(
            flight.is_some(),
            "A11: abandoned {:?}, which had ended",
            tag
        );
        if let Some(f) = flight {
            f.ended = true;
        }
        Ok(())
    }

    fn check_author(&mut self) -> Check {
        for id in self.tasks.clone() {
            let now = self.author.engine.task(&id).map(|v| v.state);
            match (self.author_states.get(&id).copied(), now) {
                (Some(before), Some(now)) => {
                    prop_assert!(now >= before, "T1: {:?} moved back to {:?}", before, now);
                    if before.is_done() {
                        prop_assert_eq!(now, before, "T1: changed after DONE");
                    }
                    self.author_states.insert(id, now);
                }
                (_, Some(now)) => {
                    self.author_states.insert(id, now);
                }
                (_, None) => {
                    self.author_states.remove(&id);
                }
            }
        }
        Ok(())
    }

    fn create(&mut self, lifetime_ms: u64) -> Check {
        if self.tasks.len() >= 5 {
            return Ok(());
        }
        let view = ok(self.author.engine.create_task(
            at(self.now),
            NewTask {
                assignee: ok(EntityId::new("e"))?,
                kind: KIND,
                lifetime: Duration::from_millis(lifetime_ms),
                spec: b"go".to_vec(),
            },
        ))?;
        self.tasks.push(view.id);
        self.flush(Who::Author, false)
    }

    fn deliver_copy(&mut self, k: usize, in_links_pick: u64) -> Check {
        let Some(f) = self.flights.get(k).cloned() else {
            return Ok(());
        };
        let to = f.from.other();
        let time_left = f.deadline_at.saturating_sub(self.now);
        let in_links = if time_left == 0 {
            0
        } else {
            in_links_pick % (self.now - f.sent_at + 1)
        };
        let remaining = time_left + in_links;
        if let Some(h) = self.side(to).high.get_mut(&f.channel) {
            *h = (*h).max(f.number);
        }
        let id = f.tag.task;
        let before = self.owner.engine.task(&id).map(|v| v.state);
        let held_before = before.is_some();
        if to == Who::Owner && f.tag.purpose == Purpose::Create {
            self.create_seen.insert(id);
        }
        let now = at(self.now);
        let response = self.side(to).engine.handle_request(
            now,
            f.from.node(),
            Some(f.channel),
            Duration::from_millis(remaining),
            &f.payload,
        );
        prop_assert!(
            Message::decode(&response).is_ok(),
            "a request was not answered"
        );
        if to == Who::Owner
            && f.tag.purpose == Purpose::Cancel
            && !held_before
            && !self.create_seen.contains(&id)
        {
            self.cancel_first.insert(id);
        }
        let cancels = to == Who::Owner && f.tag.purpose == Purpose::Cancel;
        if cancels && before == Some(TaskState::Pending) {
            self.cancelled_pending.insert(id);
        }
        self.flush(to, false)?;
        if cancels {
            match before {
                Some(TaskState::Pending) => {
                    prop_assert!(
                        self.owner
                            .engine
                            .task(&id)
                            .is_some_and(|v| v.state.is_done()),
                        "O5: a PENDING task did not end at its cancel"
                    );
                }
                Some(TaskState::Running) => prop_assert_eq!(
                    self.told.get(&id).copied(),
                    Some(1),
                    "O5: the agent of a RUNNING task was not told of its cancel once"
                ),
                _ => {}
            }
        }
        let side = self.side(to);
        let number = side.open.contains(&f.channel).then(|| side.stamp());
        if let Some(f) = self.flights.get_mut(k) {
            f.responses.push((response, number));
        }
        Ok(())
    }

    fn answer(&mut self, k: usize, pick: usize) -> Check {
        let Some(f) = self.flights.get_mut(k) else {
            return Ok(());
        };
        if f.ended || f.responses.is_empty() {
            return Ok(());
        }
        f.ended = true;
        let Some((payload, number)) = f.responses.get(pick % f.responses.len()).cloned() else {
            return Ok(());
        };
        let (from, channel, tag) = (f.from, f.channel, f.tag);
        let delivered = match (number, self.side(from).high.get_mut(&channel)) {
            (Some(n), Some(h)) if n <= *h => None,
            (Some(n), Some(h)) => {
                *h = n;
                Some(payload)
            }
            _ => Some(payload),
        };
        let now = at(self.now);
        let answered = MessagingEvent::Answered {
            request: id_of(tag),
            payload: delivered,
        };
        self.side(from).engine.handle_event(now, answered);
        self.flush(from, false)
    }

    fn time_out(&mut self, k: usize) -> Check {
        let Some(f) = self.flights.get_mut(k) else {
            return Ok(());
        };
        if f.ended {
            return Ok(());
        }
        f.ended = true;
        let (from, tag) = (f.from, f.tag);
        let now = at(self.now);
        let timed_out = MessagingEvent::TimedOut {
            request: id_of(tag),
        };
        self.side(from).engine.handle_event(now, timed_out);
        self.flush(from, false)
    }

    fn deliver_note(&mut self, k: usize, lose: bool) -> Check {
        let Some(n) = self.notes.get_mut(k) else {
            return Ok(());
        };
        if n.done {
            return Ok(());
        }
        n.done = true;
        let n = n.clone();
        if lose {
            return Ok(());
        }
        let to = n.from.other();
        let Some(h) = self.side(to).high.get_mut(&n.channel) else {
            return Ok(());
        };
        if n.number <= *h {
            return Ok(());
        }
        *h = n.number;
        let now = at(self.now);
        self.side(to)
            .engine
            .handle_notification(now, n.from.node(), Some(n.channel), &n.payload);
        self.flush(to, false)
    }

    fn agent(&mut self, pick: usize, state: TaskState, detail: Vec<u8>) -> Check {
        let held = self.owner.engine.tasks();
        if let Some(view) = held.get(pick % held.len().max(1)) {
            let _ = self
                .owner
                .engine
                .update_task(at(self.now), view.id, state, detail);
            self.flush(Who::Owner, false)?;
        }
        Ok(())
    }

    fn cancel(&mut self, pick: usize) -> Check {
        if let Some(id) = self.tasks.get(pick % self.tasks.len().max(1)).copied() {
            let _ = self.author.engine.cancel_task(at(self.now), id);
            self.flush(Who::Author, false)?;
        }
        Ok(())
    }

    fn republish(&mut self, lifetime_ms: u64) -> Check {
        ok(self
            .owner
            .engine
            .publish_entity(at(self.now), entity(lifetime_ms)?))?;
        self.flush(Who::Owner, false)
    }

    fn notice(&mut self, which: u16, pick: usize) -> Check {
        let channel = self
            .tasks
            .get(pick % self.tasks.len().max(1))
            .map(TaskId::channel);
        let now = at(self.now);
        let (author, owner) = (Who::Author.node(), Who::Owner.node());
        match which % 7 {
            0 => {
                let unreachable = MessagingEvent::Unreachable(owner);
                self.author.engine.handle_event(now, unreachable);
            }
            1 => self.author.engine.handle_reachable(now, owner),
            2 => {
                let unreachable = MessagingEvent::Unreachable(author);
                self.owner.engine.handle_event(now, unreachable);
            }
            3 => self.owner.engine.handle_reachable(now, author),
            4 => {
                let restarted = MessagingEvent::Restarted(owner);
                self.author.engine.handle_event(now, restarted);
            }
            5 => {
                if let Some(channel) = channel {
                    let peer_restarted = MessagingEvent::ChannelPeerRestarted {
                        peer: owner,
                        channel,
                    };
                    self.author.engine.handle_event(now, peer_restarted);
                }
            }
            _ => {
                let restarted = MessagingEvent::Restarted(author);
                self.owner.engine.handle_event(now, restarted);
                if let Some(channel) = channel {
                    let peer_restarted = MessagingEvent::ChannelPeerRestarted {
                        peer: author,
                        channel,
                    };
                    self.owner.engine.handle_event(now, peer_restarted);
                }
            }
        }
        self.flush(Who::Author, false)?;
        self.flush(Who::Owner, false)
    }

    fn advance(&mut self, dt: u64) -> Check {
        self.now += dt;
        for k in 0..self.flights.len() {
            if self
                .flights
                .get(k)
                .is_some_and(|f| !f.ended && f.deadline_at <= self.now)
            {
                self.time_out(k)?;
            }
        }
        for who in [Who::Author, Who::Owner] {
            let now = at(self.now);
            self.side(who).engine.handle_timeout(now);
            self.flush(who, true)?;
        }
        Ok(())
    }

    fn step(&mut self, op: u8, a: u16, b: u16) -> Check {
        let pick = |len: usize| usize::from(a) % len.max(1);
        match op {
            0 => self.create(u64::from(a) * 4)?,
            1 => self.deliver_copy(pick(self.flights.len()), u64::from(b) * 8)?,
            2 => self.answer(pick(self.flights.len()), usize::from(b))?,
            3 => self.time_out(pick(self.flights.len()))?,
            4 | 5 => self.deliver_note(pick(self.notes.len()), op == 5)?,
            6 => self.agent(
                usize::from(a),
                TaskState::Running,
                vec![ok(u8::try_from(b % 4))?],
            )?,
            7 => {
                let state = match b % 3 {
                    0 => TaskState::Done(Outcome::Ok),
                    1 => TaskState::Done(Outcome::Failed(Cause::Agent)),
                    _ => TaskState::Done(Outcome::Cancelled),
                };
                self.agent(usize::from(a), state, Vec::new())?;
            }
            8 => self.cancel(usize::from(a))?,
            9 => self.notice(b, usize::from(a))?,
            10 => self.republish(u64::from(b % 64) * 1_000 + 1)?,
            _ => self.advance(u64::from(a % 30_000))?,
        }
        self.check_author()
    }

    fn settle(&mut self) -> Check<Vec<Flight>> {
        let mut delivered = Vec::new();
        loop {
            let mut progressed = false;
            for k in 0..self.notes.len() {
                if self.notes.get(k).is_some_and(|n| !n.done) {
                    self.deliver_note(k, false)?;
                    progressed = true;
                }
            }
            for k in 0..self.flights.len() {
                let Some(f) = self.flights.get(k) else {
                    continue;
                };
                if f.ended {
                    continue;
                }
                progressed = true;
                if f.deadline_at > self.now {
                    self.deliver_copy(k, 0)?;
                    self.answer(k, usize::MAX)?;
                    if let Some(f) = self.flights.get(k) {
                        delivered.push(f.clone());
                    }
                } else {
                    self.time_out(k)?;
                }
            }
            self.check_author()?;
            if !progressed {
                return Ok(delivered);
            }
        }
    }

    fn heal(&mut self) -> Check {
        self.republish(1_000_000_000)?;
        let now = at(self.now);
        self.author.engine.handle_reachable(now, Who::Owner.node());
        self.owner.engine.handle_reachable(now, Who::Author.node());
        self.flush(Who::Author, false)?;
        self.flush(Who::Owner, false)?;

        let creates: Vec<TaskId> = self
            .flights
            .iter()
            .filter(|f| !f.ended && f.tag.purpose == Purpose::Create && f.deadline_at > self.now)
            .map(|f| f.tag.task)
            .collect();
        self.settle()?;
        for id in creates {
            prop_assert!(
                self.owner.engine.task(&id).is_some(),
                "T6: a Create within its deadline did not reach the owner"
            );
        }

        for id in self.tasks.clone() {
            if self
                .author
                .engine
                .task(&id)
                .is_some_and(|v| !v.state.is_done())
            {
                let _ = self.author.engine.cancel_task(now, id);
                self.flush(Who::Author, false)?;
            }
        }
        for f in self.settle()? {
            if f.tag.purpose == Purpose::Cancel
                && let Some(owned) = self.owner.engine.task(&f.tag.task)
            {
                prop_assert!(
                    owned.state.is_done() || owned.cancel_requested,
                    "T6: a cancel did not reach the owner: {:?}",
                    owned
                );
            }
        }

        for view in self.owner.engine.tasks() {
            if !view.state.is_done() {
                let _ = self.owner.engine.update_task(
                    now,
                    view.id,
                    TaskState::Done(Outcome::Ok),
                    Vec::new(),
                );
                self.flush(Who::Owner, false)?;
            }
        }
        for f in self.settle()? {
            if f.tag.purpose == Purpose::Done
                && let Some(authored) = self.author.engine.task(&f.tag.task)
            {
                prop_assert!(
                    authored.state.is_done(),
                    "T6: the end did not reach the author: {:?}",
                    authored
                );
            }
        }
        prop_assert!(self.owner.engine.tasks().iter().all(|v| v.state.is_done()));
        prop_assert!(self.author.engine.requests().is_empty());
        prop_assert!(self.owner.engine.requests().is_empty());
        Ok(())
    }
}

#[test]
fn an_owner_holds_a_task_that_ended_while_its_create_can_still_arrive() -> Check {
    let mut m = Model::new()?;
    for (op, a, b) in [
        (0, 18_515, 0),
        (1, 0, 1),
        (6, 0, 0),
        (7, 0, 0),
        (11, 29_999, 0),
        (11, 29_999, 0),
        (11, 2, 0),
    ] {
        m.step(op, a, b)?;
    }
    m.heal()
}

fn schedule() -> impl Strategy<Value = Vec<(u8, u16, u16)>> {
    proptest::collection::vec((0u8..12, any::<u16>(), any::<u16>()), 1..160)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn under_the_messaging_contract_a_task_never_goes_back_is_offered_once_and_never_runs_after_its_cancel(
        ops in schedule(),
    ) {
        let mut m = Model::new()?;
        for (op, a, b) in ops {
            m.step(op, a, b)?;
        }
    }

    #[test]
    fn once_faults_stop_the_create_a_cancel_and_the_end_of_a_task_get_through(
        ops in schedule(),
    ) {
        let mut m = Model::new()?;
        for (op, a, b) in ops {
            m.step(op, a, b)?;
        }
        m.heal()?;
    }
}
