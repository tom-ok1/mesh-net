//! Messages published the way coordination spreads its entities: each mobile node
//! publishes on a topic of its own, over and over, and a subscriber holds the pattern of
//! all of them.
use super::{Case, Result, medium::Graph};
use messaging_sim::{Event, IncomingEvent, Sim, SplitMix64, Time, Traffic};
use messaging_wire::Topic;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

/// The deadline of a notification in the same field.
const TIMELY_MS: u64 = 500;

/// A subscriber that has a path again hears from the origin within this. A crossing of
/// the field takes a dead interval of 4 s to see and a hold-down of 1 s to announce, and
/// one publish of four is lost on the way.
const REJOIN_MS: u64 = 12_000;

/// What every mobile node publishes, and to how many of the nodes.
#[derive(Debug, Clone, Copy)]
pub(super) struct Load {
    pub(super) bytes: usize,
    pub(super) every_ticks: u32,
    pub(super) subscribers_percent: u64,
}

struct Message {
    from: usize,
    at: Time,
    connected: BTreeSet<usize>,
    received: BTreeMap<usize, u64>,
}

impl Message {
    fn delays(&self) -> impl Iterator<Item = u64> + '_ {
        self.connected
            .iter()
            .filter_map(|to| self.received.get(to).copied())
    }

    fn timely(&self) -> usize {
        self.delays().filter(|ms| *ms <= TIMELY_MS).count()
    }
}

/// Whether a physical path leads from an origin to a subscriber, as seen each time the
/// origin is due to publish.
#[derive(Clone, Copy)]
enum Contact {
    Kept,
    Apart,
    Rejoined(Time),
}

pub(super) struct Publishing {
    load: Load,
    subscribers: BTreeSet<usize>,
    log: Vec<Message>,
    contacts: BTreeMap<(usize, usize), Contact>,
    rejoined_ms: Vec<u64>,
}

impl Publishing {
    pub(super) fn start(s: &mut Sim, c: Case, load: Load) -> Result<Self> {
        let mut rng = SplitMix64::new(c.seed ^ 0x7ab1);
        let started = Self {
            load,
            subscribers: (0..s.len())
                .filter(|_| rng.below(100) < load.subscribers_percent)
                .collect(),
            log: Vec::new(),
            contacts: BTreeMap::new(),
            rejoined_ms: Vec::new(),
        };
        for node in 0..s.len() {
            started.subscribe(s, node)?;
        }
        Ok(started)
    }

    /// A node that starts holds no pattern until its application asks again.
    pub(super) fn subscribe(&self, s: &mut Sim, node: usize) -> Result {
        if self.subscribers.contains(&node) && s.is_running(node) {
            s.subscribe(node, "entity/**".parse()?)?;
        }
        Ok(())
    }

    pub(super) fn tick(&mut self, s: &mut Sim, g: &Graph, tick: u32) -> Result {
        for from in 0..s.len() - 1 {
            if (tick + u32::try_from(from)?).is_multiple_of(self.load.every_ticks) {
                self.observe(s, g, from);
                if s.is_running(from) {
                    self.publish(s, g, from)?;
                }
            }
        }
        Ok(())
    }

    fn observe(&mut self, s: &Sim, g: &Graph, from: usize) {
        for &to in self.subscribers.iter().filter(|to| **to != from) {
            let contact = self.contacts.entry((from, to)).or_insert(Contact::Kept);
            *contact = match (*contact, g.connected(from, to)) {
                (_, false) => Contact::Apart,
                (Contact::Apart, true) => Contact::Rejoined(s.now()),
                (held, true) => held,
            };
        }
    }

    pub(super) fn publish(&mut self, s: &mut Sim, g: &Graph, from: usize) -> Result {
        let mut payload = u64::try_from(self.log.len())?.to_be_bytes().to_vec();
        payload.resize(self.load.bytes, 0);
        self.log.push(Message {
            from,
            at: s.now(),
            connected: self
                .subscribers
                .iter()
                .copied()
                .filter(|to| *to != from && g.connected(from, *to))
                .collect(),
            received: BTreeMap::new(),
        });
        s.publish(from, topic(from)?, &payload)?;
        Ok(())
    }

    pub(super) fn deliver(&mut self, s: &Sim, node: usize, event: IncomingEvent) -> Result {
        let Event::Published {
            origin,
            topic: on,
            payload,
        } = event
        else {
            return Err("not a publish".into());
        };
        let index = super::workload::sequence(&payload)?;
        let message = self.log.get_mut(index).ok_or("unknown publish")?;
        if !self.subscribers.contains(&node) {
            return Err(format!("publish {index} handed to {node}, which holds no pattern").into());
        }
        if s.id(message.from) != Some(origin)
            || node == message.from
            || on != topic(message.from)?
            || payload.len() != self.load.bytes
        {
            return Err(format!("bad publish {index} at {node}").into());
        }
        let delay = s.now().millis_since(message.at);
        if message.received.insert(node, delay).is_some() {
            return Err(format!("publish {index} delivered twice at {node}").into());
        }
        if delay <= TIMELY_MS
            && let Some(contact) = self.contacts.get_mut(&(message.from, node))
            && let Contact::Rejoined(at) = *contact
            && message.at >= at
        {
            self.rejoined_ms.push(s.now().millis_since(at));
            *contact = Contact::Kept;
        }
        Ok(())
    }

    pub(super) fn report(&mut self, key: &str, start: Traffic, end: Traffic) -> Result {
        let connected: usize = self.log.iter().map(|m| m.connected.len()).sum();
        let timely: usize = self.log.iter().map(Message::timely).sum();
        let mut delays: Vec<u64> = self.log.iter().flat_map(Message::delays).collect();
        delays.sort_unstable();
        self.rejoined_ms.sort_unstable();
        let waiting = self.waiting();
        let spread = |sorted: &[u64]| [50, 95, 100].map(|p| super::percentile(sorted, p));
        writeln!(
            std::io::stderr(),
            "{key} publish {:?} subscribers={} published={} connected={connected} received={} timely={timely} delay_ms={:?} rejoined={} rejoined_ms={:?} waiting={} waiting_ms={:?} data_us={} data_congestion={}",
            self.load,
            self.subscribers.len(),
            self.log.len(),
            self.log.iter().map(|m| m.received.len()).sum::<usize>(),
            spread(&delays),
            self.rejoined_ms.len(),
            spread(&self.rejoined_ms),
            waiting.len(),
            spread(&waiting),
            end.application_micros - start.application_micros,
            end.application_congested - start.application_congested,
        )?;
        Ok(())
    }

    /// How long each subscriber with a path again had gone without a timely publish when
    /// the last one left.
    fn waiting(&self) -> Vec<u64> {
        let Some(last) = self.log.last().map(|m| m.at) else {
            return Vec::new();
        };
        let mut waiting: Vec<u64> = self
            .contacts
            .values()
            .filter_map(|contact| match contact {
                Contact::Rejoined(at) => Some(last.millis_since(*at)),
                Contact::Kept | Contact::Apart => None,
            })
            .collect();
        waiting.sort_unstable();
        waiting
    }

    /// The floor of a notification in the same field, and a bound on the silence after a
    /// partition.
    pub(super) fn check_moving(&self, key: &str) -> Result {
        let connected: usize = self.log.iter().map(|m| m.connected.len()).sum();
        let timely: usize = self.log.iter().map(Message::timely).sum();
        if connected == 0 || timely * 3 < connected * 2 {
            return Err(format!("{key} only {timely} of {connected} publishes on time").into());
        }
        let silence = self.waiting().last().max(self.rejoined_ms.last()).copied();
        if self.rejoined_ms.is_empty() || silence.is_none_or(|ms| ms > REJOIN_MS) {
            return Err(format!("{key} silent for {silence:?} ms with a path again").into());
        }
        Ok(())
    }

    pub(super) fn published(&self) -> usize {
        self.log.len()
    }

    /// Without motion or fading, every publish from the `first` on reached every
    /// subscriber in time.
    pub(super) fn check_settled(&self, first: usize) -> Result {
        let settled = self.log.iter().enumerate().skip(first);
        if settled.clone().all(|(_, m)| m.connected.is_empty()) {
            return Err("no subscriber to reach once settled".into());
        }
        for (index, m) in settled {
            if m.timely() != m.connected.len() {
                return Err(format!(
                    "settled publish {index} of {} reached {} of {} subscribers in time",
                    m.from,
                    m.timely(),
                    m.connected.len()
                )
                .into());
            }
        }
        Ok(())
    }
}

fn topic(from: usize) -> Result<Topic> {
    Ok(Topic::new(format!("entity/{from}").as_bytes())?)
}
