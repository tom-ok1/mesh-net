//! The digest of a cell's link-layer record ([`super::link_layer`]), which the CI
//! job prints when a share fails (docs/adr/0036): the changes of a neighbour to a
//! state in which it does not answer, or not yet (DELAY, PROBE, INCOMPLETE,
//! FAILED), on the cell's clock; the states the monitor reported on each
//! interface; each qdisc's largest backlog and its drops; and the counters that
//! are not zero at the end. When there are more changes than [`CHANGES`], those to
//! INCOMPLETE or FAILED are listed first and the others fill what is left, in the
//! order of time (docs/adr/0036).
//!
//! It reads leniently: a line it does not know is skipped and a number it cannot
//! read is left out, so a change in what `ip`, `tc` or `nstat` print shortens the
//! digest and never fails it.

use std::collections::BTreeMap;

use super::link_layer::{NSTAT_AT_END, NTABLE_AT_END, NTABLE_AT_START};

/// At most this many changes of a neighbour are listed; the others are counted.
pub(crate) const CHANGES: usize = 40;

/// The states of a neighbour as `ip` names them, in the order the digest counts
/// them.
const STATES: [&str; 9] = [
    "REACHABLE",
    "STALE",
    "DELAY",
    "PROBE",
    "INCOMPLETE",
    "FAILED",
    "NOARP",
    "PERMANENT",
    "NONE",
];

/// The states of a neighbour that does not answer, or not yet.
const UNANSWERED: [&str; 4] = ["DELAY", "PROBE", "INCOMPLETE", "FAILED"];

/// The states of a neighbour that did not answer at all.
const UNRESOLVED: [&str; 2] = ["INCOMPLETE", "FAILED"];

/// The statistics of a neighbour table that `ip -s ntable show` prints.
const NTABLE_STATS: [&str; 12] = [
    "allocs",
    "destroys",
    "hash_grows",
    "res_failed",
    "lookups",
    "hits",
    "rcv_probes_mcast",
    "rcv_probes_ucast",
    "periodic_gc_runs",
    "forced_gc_runs",
    "unresolved_discards",
    "table_fulls",
];

/// What the files of one node hold.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NodeRecord<'a> {
    pub(crate) neighbours: &'a str,
    pub(crate) qdiscs: &'a str,
    pub(crate) counters: &'a str,
}

/// A wall time as `ip -ts` and the record's `date` write it.
#[derive(Debug, Clone, Copy)]
struct Stamp<'a> {
    /// Microseconds since the start of 1970, in the local time.
    micros: i64,
    /// As written, without the brackets.
    text: &'a str,
}

/// The days from 1970-01-01 to the date `year-month-day` of the proleptic
/// Gregorian calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// Three numbers separated by `separator`, and nothing else.
fn three(text: &str, separator: char) -> Option<[i64; 3]> {
    let mut parts = text.split(separator).map(|part| part.parse::<i64>().ok());
    let numbers = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(numbers)
}

/// The wall time `[YYYY-MM-DDTHH:MM:SS.fraction]` at the start of `line`, and the
/// rest of the line. The fraction may have any number of digits, or none.
fn stamp(line: &str) -> Option<(Stamp<'_>, &str)> {
    let (text, rest) = line.strip_prefix('[')?.split_once(']')?;
    let (date, time) = text.split_once('T')?;
    let [year, month, day] = three(date, '-')?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let [hour, minute, second] = three(time, ':')?;
    let valid = (1..=9_999).contains(&year)
        && (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && (0..24).contains(&hour)
        && (0..60).contains(&minute)
        && (0..=60).contains(&second);
    if !valid {
        return None;
    }
    let digits: String = fraction
        .chars()
        .take_while(char::is_ascii_digit)
        .chain(std::iter::repeat('0'))
        .take(6)
        .collect();
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
    let micros = seconds * 1_000_000 + digits.parse::<i64>().ok()?;
    Some((Stamp { micros, text }, rest.trim_start()))
}

/// The cell's clock against the wall: a time of the cell and the wall time at it.
#[derive(Debug, Clone, Copy)]
struct Clock<'a> {
    cell: i64,
    at: Stamp<'a>,
}

impl Clock<'_> {
    /// The first line `[<wall time>] cell <ms> ms` of the clock file.
    fn of(text: &str) -> Option<Clock<'_>> {
        text.lines().find_map(|line| {
            let (at, rest) = stamp(line)?;
            let cell = rest
                .strip_prefix("cell ")?
                .strip_suffix(" ms")?
                .parse()
                .ok()?;
            Some(Clock { cell, at })
        })
    }

    /// The time of the cell at `wall`, in milliseconds; negative before its clock
    /// started.
    fn cell_at(&self, wall: Stamp<'_>) -> Option<i64> {
        wall.micros
            .checked_sub(self.at.micros)?
            .div_euclid(1_000)
            .checked_add(self.cell)
    }
}

/// `wall` on the cell's clock when there is one, else as written.
fn when(clock: Option<&Clock<'_>>, wall: Stamp<'_>) -> String {
    clock
        .and_then(|clock| clock.cell_at(wall))
        .map_or_else(|| format!("[{}]", wall.text), |ms| format!("{ms:>8} ms"))
}

/// The word after the first `key` among `words`.
fn after<'a>(words: &[&'a str], key: &str) -> Option<&'a str> {
    let at = words.iter().position(|word| *word == key)?;
    words.get(at + 1).copied()
}

/// One change of a neighbour, as the monitor reported it.
#[derive(Debug, Clone, Copy)]
struct Change<'a> {
    at: Stamp<'a>,
    node: usize,
    line: &'a str,
}

/// The changes of the neighbour tables to a state of [`UNANSWERED`], in the order
/// of time, and how many times the monitor reported each state of [`STATES`], by
/// node and interface. Deletions and misses are not changes of state.
type Neighbours<'a> = (Vec<Change<'a>>, BTreeMap<(usize, &'a str), [u32; 9]>);

fn neighbours<'a>(nodes: &[NodeRecord<'a>]) -> Neighbours<'a> {
    let mut changes = Vec::new();
    let mut states: BTreeMap<(usize, &str), [u32; 9]> = BTreeMap::new();
    for (node, record) in nodes.iter().enumerate() {
        for (at, line) in record.neighbours.lines().filter_map(stamp) {
            if line.starts_with("Deleted") || line.starts_with("miss") {
                continue;
            }
            let words: Vec<&str> = line.split_whitespace().collect();
            if words.iter().any(|word| UNANSWERED.contains(word)) {
                changes.push(Change { at, node, line });
            }
            let Some(dev) = after(&words, "dev") else {
                continue;
            };
            let counts = states.entry((node, dev)).or_insert([0; 9]);
            for word in &words {
                if let Some(count) = STATES
                    .iter()
                    .position(|state| state == word)
                    .and_then(|at| counts.get_mut(at))
                {
                    *count = count.saturating_add(1);
                }
            }
        }
    }
    changes.sort_by_key(|change| change.at.micros);
    (changes, states)
}

/// The changes listed: all when they are no more than [`CHANGES`], else those to a
/// state of [`UNRESOLVED`] first and then the others, in the order of time.
fn listed<'a>(changes: &[Change<'a>]) -> Vec<Change<'a>> {
    let unresolved = |change: &Change<'_>| {
        change
            .line
            .split_whitespace()
            .any(|word| UNRESOLVED.contains(&word))
    };
    let mut listed: Vec<Change<'a>> = changes
        .iter()
        .filter(|change| unresolved(change))
        .take(CHANGES)
        .copied()
        .collect();
    let room = CHANGES.saturating_sub(listed.len());
    listed.extend(
        changes
            .iter()
            .filter(|change| !unresolved(change))
            .take(room)
            .copied(),
    );
    listed.sort_by_key(|change| change.at.micros);
    listed
}

/// What the samples of one qdisc show.
#[derive(Debug, Default)]
struct Queue<'a> {
    kind: &'a str,
    rate: Option<&'a str>,
    samples: u64,
    most_packets: Option<(u64, Option<Stamp<'a>>)>,
    most_bytes: Option<(u64, Option<Stamp<'a>>)>,
    /// Every drop over the samples, counted again from 0 when the counter starts
    /// again, as it does when the qdisc is made anew.
    dropped: u64,
    last_dropped: Option<u64>,
    /// The first sample that counted more drops than the one before it.
    first_drop: Option<Stamp<'a>>,
}

impl<'a> Queue<'a> {
    fn drops(&mut self, now: u64, at: Option<Stamp<'a>>) {
        let new = match self.last_dropped {
            Some(last) if now >= last => now - last,
            _ => now,
        };
        if new > 0 && self.first_drop.is_none() {
            self.first_drop = at;
        }
        self.dropped = self.dropped.saturating_add(new);
        self.last_dropped = Some(now);
    }

    fn backlog(&mut self, bytes: Option<u64>, packets: Option<u64>, at: Option<Stamp<'a>>) {
        if let Some(bytes) = bytes
            && self.most_bytes.is_none_or(|(most, _)| bytes > most)
        {
            self.most_bytes = Some((bytes, at));
        }
        if let Some(packets) = packets
            && self.most_packets.is_none_or(|(most, _)| packets > most)
        {
            self.most_packets = Some((packets, at));
        }
    }

    fn line(&self, clock: Option<&Clock<'_>>) -> String {
        let at = |stamp: Option<Stamp<'_>>| {
            stamp.map_or_else(String::new, |stamp| {
                format!(" at {}", when(clock, stamp).trim())
            })
        };
        let rate = self
            .rate
            .map_or_else(String::new, |rate| format!(" rate {rate}"));
        let packets = self.most_packets.map_or_else(
            || "not read".to_owned(),
            |(packets, stamp)| format!("{packets}p{}", at(stamp)),
        );
        let bytes = self.most_bytes.map_or_else(
            || "not read".to_owned(),
            |(bytes, stamp)| {
                let drain = self
                    .rate
                    .and_then(bits_per_second)
                    .and_then(|rate| drain_ms(bytes, rate))
                    .map_or_else(String::new, |ms| {
                        format!(" ({}.{} s at the rate)", ms / 1_000, ms % 1_000 / 100)
                    });
                format!("{bytes} bytes{drain}{}", at(stamp))
            },
        );
        let first = self
            .first_drop
            .filter(|_| self.dropped > 0)
            .map_or_else(String::new, |stamp| {
                format!(", the first by {}", when(clock, stamp).trim())
            });
        format!(
            "{}{rate}: {} samples; backlog at most {packets} and {bytes}; dropped {}{first}",
            self.kind, self.samples, self.dropped
        )
    }
}

/// A size as `tc` prints it: `1500b`, `12Kb`, `1Mb`.
fn size(token: &str) -> Option<u64> {
    let token = token.strip_suffix(['b', 'B']).unwrap_or(token);
    let (number, scale) = [
        ("K", 1_u64 << 10),
        ("k", 1 << 10),
        ("M", 1 << 20),
        ("G", 1 << 30),
    ]
    .iter()
    .find_map(|&(unit, scale)| token.strip_suffix(unit).map(|number| (number, scale)))
    .unwrap_or((token, 1));
    number.parse::<u64>().ok()?.checked_mul(scale)
}

/// A rate as `tc` prints it, in bits a second: `9600bit`, `64Kbit`, `1Mbit`.
fn bits_per_second(token: &str) -> Option<u64> {
    let token = token.strip_suffix("bit")?;
    let (token, kilo) = token
        .strip_suffix('i')
        .map_or((token, 1_000_u64), |token| (token, 1_024));
    let (number, power) = [("K", 1), ("M", 2), ("G", 3), ("T", 4)]
        .iter()
        .find_map(|&(unit, power)| token.strip_suffix(unit).map(|number| (number, power)))
        .unwrap_or((token, 0));
    number
        .parse::<u64>()
        .ok()?
        .checked_mul(kilo.checked_pow(power)?)
}

/// How long `bytes` take to leave at `rate` bits a second, in milliseconds.
fn drain_ms(bytes: u64, rate: u64) -> Option<u64> {
    bytes.checked_mul(8_000)?.checked_div(rate)
}

/// What the samples of `text`, the qdisc file of a node, show of each qdisc, by
/// interface. A sample is a line that is a wall time alone, then the qdiscs.
fn queues(text: &str) -> BTreeMap<&str, Queue<'_>> {
    let mut queues: BTreeMap<&str, Queue<'_>> = BTreeMap::new();
    let mut at = None;
    let mut dev: Option<&str> = None;
    for line in text.lines() {
        if let Some((wall, "")) = stamp(line) {
            at = Some(wall);
            dev = None;
            continue;
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.first().copied() {
            Some("qdisc") => {
                dev = after(&words, "dev");
                if let Some(dev) = dev {
                    let queue = queues.entry(dev).or_default();
                    queue.kind = words.get(1).copied().unwrap_or_default();
                    queue.rate = after(&words, "rate");
                    queue.samples = queue.samples.saturating_add(1);
                }
            }
            Some("Sent") => {
                let dropped = after(&words, "(dropped")
                    .and_then(|count| count.trim_end_matches(',').parse::<u64>().ok());
                if let (Some(queue), Some(dropped)) = (dev.and_then(|d| queues.get_mut(d)), dropped)
                {
                    queue.drops(dropped, at);
                }
            }
            Some("backlog") => {
                let bytes = words.get(1).and_then(|token| size(token));
                let packets = words
                    .get(2)
                    .and_then(|token| token.strip_suffix('p'))
                    .and_then(|count| count.parse::<u64>().ok());
                if let Some(queue) = dev.and_then(|d| queues.get_mut(d)) {
                    queue.backlog(bytes, packets, at);
                }
            }
            _ => {}
        }
    }
    queues
}

/// The lines under `heading` in `text`, up to the next heading, without the line
/// of the command; `None` when there is no such heading.
fn under<'a>(text: &'a str, heading: &str) -> Option<Vec<&'a str>> {
    let mut lines = text.lines().skip_while(|line| *line != heading);
    lines.next()?;
    Some(
        lines
            .take_while(|line| !line.starts_with("== "))
            .filter(|line| !line.starts_with("$ "))
            .collect(),
    )
}

/// The counters of `nstat` that are not zero, but those of each ICMP type by its
/// number, which repeat the named ones.
fn not_zero(nstat: &[&str]) -> Vec<String> {
    nstat
        .iter()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            let name = words.next()?;
            let value = words.next()?.parse::<u64>().ok()?;
            let numbered = name.starts_with("Icmp6InType") || name.starts_with("Icmp6OutType");
            (value > 0 && !numbered).then(|| format!("{name} {value}"))
        })
        .collect()
}

/// The statistics of the IPv6 neighbour table in the output of `ip -s ntable show`:
/// those under a heading of the family `inet6`, or of no heading.
fn ntable_stats(lines: &[&str]) -> BTreeMap<&'static str, u64> {
    let mut stats = BTreeMap::new();
    let mut inet6 = true;
    for line in lines {
        if !line.starts_with(char::is_whitespace) {
            inet6 = line.split_whitespace().next() == Some("inet6");
            continue;
        }
        if !inet6 {
            continue;
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        for pair in words.windows(2) {
            if let [key, value] = pair
                && let Some(stat) = NTABLE_STATS.iter().find(|stat| *stat == key)
                && let Ok(value) = value.parse::<u64>()
            {
                let sum = stats.entry(*stat).or_insert(0_u64);
                *sum = sum.saturating_add(value);
            }
        }
    }
    stats
}

/// What the statistics of the neighbour table changed by over the cell, from the
/// first node whose file has them at the end. The table's statistics count every
/// namespace of the host.
fn ntable_change(nodes: &[NodeRecord<'_>]) -> Option<String> {
    let (start, end) = nodes.iter().find_map(|record| {
        let end = ntable_stats(&under(record.counters, NTABLE_AT_END)?);
        let start = under(record.counters, NTABLE_AT_START).map(|lines| ntable_stats(&lines));
        (!end.is_empty()).then_some((start, end))
    })?;
    let changes: Vec<String> = end
        .iter()
        .filter_map(|(stat, &value)| {
            let before = start.as_ref().and_then(|start| start.get(stat).copied());
            let change = i128::from(value) - i128::from(before.unwrap_or(0));
            (change != 0).then(|| format!("{stat} {change:+}"))
        })
        .collect();
    let what = if start.is_some() {
        "end less start"
    } else {
        "at the end"
    };
    Some(format!(
        "  neighbour table, every namespace of the host, {what}: {}",
        if changes.is_empty() {
            "nothing".to_owned()
        } else {
            changes.join(", ")
        }
    ))
}

/// The digest of the record of the cell `stem`: `clock` is its clock file, `nodes`
/// the files of each node, by index.
pub(crate) fn digest(stem: &str, clock: &str, nodes: &[NodeRecord<'_>]) -> String {
    let clock = Clock::of(clock);
    let mut lines = vec![format!(
        "link layer of {stem}; the interface ddil<k> of n<i> is its end of the link to n<k>"
    )];
    lines.push(clock.as_ref().map_or_else(
        || "no clock line: the times are wall times".to_owned(),
        |clock| {
            format!(
                "the cell's clock read {} ms at [{}]",
                clock.cell, clock.at.text
            )
        },
    ));
    let (changes, states) = neighbours(nodes);
    lines.push(format!(
        "changes of a neighbour to DELAY, PROBE, INCOMPLETE or FAILED ({CHANGES} at most, \
         INCOMPLETE and FAILED first):"
    ));
    let shown = listed(&changes);
    if shown.is_empty() {
        lines.push("  none".to_owned());
    }
    for change in &shown {
        lines.push(format!(
            "  {} n{} {}",
            when(clock.as_ref(), change.at),
            change.node,
            change.line
        ));
    }
    if changes.len() > shown.len() {
        lines.push(format!(
            "  and {} more in the .neigh.log files",
            changes.len() - shown.len()
        ));
    }
    lines.push("states the monitor reported, by interface:".to_owned());
    if states.is_empty() {
        lines.push("  none".to_owned());
    }
    for ((node, dev), counts) in &states {
        let counted: Vec<String> = STATES
            .iter()
            .zip(counts)
            .filter(|&(_, &count)| count > 0)
            .map(|(state, count)| format!("{count} {state}"))
            .collect();
        lines.push(format!("  n{node} {dev}: {}", counted.join(", ")));
    }
    lines.push("qdiscs, by interface:".to_owned());
    let before = lines.len();
    for (node, record) in nodes.iter().enumerate() {
        for (dev, queue) in queues(record.qdiscs) {
            if dev != "lo" {
                lines.push(format!("  n{node} {dev} {}", queue.line(clock.as_ref())));
            }
        }
    }
    if lines.len() == before {
        lines.push("  none".to_owned());
    }
    lines.push("counters not zero at the end:".to_owned());
    let before = lines.len();
    for (node, record) in nodes.iter().enumerate() {
        let counters = under(record.counters, NSTAT_AT_END).map(|lines| not_zero(&lines));
        if let Some(counters) = counters.filter(|counters| !counters.is_empty()) {
            lines.push(format!("  n{node}: {}", counters.join(", ")));
        }
    }
    lines.extend(ntable_change(nodes));
    if lines.len() == before {
        lines.push("  none".to_owned());
    }
    let mut digest = lines.join("\n");
    digest.push('\n');
    digest
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The clock file of a cell whose clock started at 10:00:00.25, local time.
    const CLOCK: &str = "\
== the cell's clock
$ sh -c while IFS= read -r ms; do echo \"$(date '+[%Y-%m-%dT%H:%M:%S.%N]') cell $ms ms\"; done
[2026-11-30T10:00:00.250000000] cell 0 ms
[2026-11-30T10:04:00.270000000] cell 240012 ms
";

    /// A hand-made neighbour file of n2, in the formats of `ip -6 -s neigh show` and
    /// of `ip -ts -6 monitor neigh` (iproute2 6): the start's snapshot, then an entry
    /// of n2's end of the link to n1 that goes stale, is probed, fails, is deleted,
    /// is looked up again and is answered 13 s later, then the end's snapshot.
    const N2_NEIGHBOURS: &str = "\
== neighbours at the start
$ ip -n mddil-7-n2 -6 -s neigh show
== transitions
$ ip netns exec mddil-7-n2 stdbuf -oL ip -ts -6 monitor neigh
[2026-11-30T10:00:01.104118] fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 REACHABLE
[2026-11-30T10:00:31.204118] fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 STALE
[2026-11-30T10:00:33.001207] fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 PROBE
[2026-11-30T10:00:36.004311] fe80::8c2f:4bff:fe5e:1a01 dev ddil1  FAILED
[2026-11-30T10:00:36.004400] Deleted fe80::8c2f:4bff:fe5e:1a01 dev ddil1  FAILED
[2026-11-30T10:00:36.512930] fe80::8c2f:4bff:fe5e:1a01 dev ddil1  INCOMPLETE
[2026-11-30T10:00:49.733021] fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 router REACHABLE
a line ip has never printed
== neighbours at the end
$ ip -n mddil-7-n2 -6 -s neigh show
fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 ref 1 used 0/0/0 probes 1 REACHABLE
fe80::5c11:22ff:fe33:4403 dev ddil3 lladdr 5e:11:22:33:44:03 ref 1 used 0/0/0 probes 4 FAILED
";

    /// A hand-made qdisc file of n2, in the format of `tc -s qdisc show` (iproute2 6)
    /// with netem's rate and limit: three samples; the second holds 26 KiB, the third
    /// counts drops after the qdisc was made anew, which counted 3 before.
    const N2_QDISCS: &str = "\
== samples
$ ip netns exec mddil-7-n2 nice -n 19 sh -c while :; do date '+[%Y-%m-%dT%H:%M:%S.%N]'; tc -s qdisc show; sleep 1; done
[2026-11-30T10:00:30.251000000]
qdisc noqueue 0: dev lo root refcnt 2
 Sent 0 bytes 0 pkt (dropped 0, overlimits 0 requeues 0)
 backlog 0b 0p requeues 0
qdisc netem 8001: dev ddil1 root refcnt 2 limit 256 rate 9600bit seed 9273408123419817
 Sent 30126 bytes 112 pkt (dropped 0, overlimits 0 requeues 0)
 backlog 12Kb 41p requeues 0
qdisc netem 8002: dev ddil3 root refcnt 2 limit 256 rate 9600bit
 Sent 29001 bytes 104 pkt (dropped 0, overlimits 0 requeues 0)
 backlog 1500b 1p requeues 0
[2026-11-30T10:00:31.262000000]
qdisc netem 8001: dev ddil1 root refcnt 2 limit 256 rate 9600bit seed 9273408123419817
 Sent 31326 bytes 117 pkt (dropped 3, overlimits 0 requeues 0)
 backlog 26214b 87p requeues 0
qdisc netem 8002: dev ddil3 root refcnt 2 limit 256 rate 9600bit
 Sent 30201 bytes 109 pkt (dropped 0, overlimits 0 requeues 0)
 backlog 0b 0p requeues 0
[2026-11-30T10:00:32.273000000]
qdisc netem 8003: dev ddil1 root refcnt 2 limit 256 rate 9600bit
 Sent 1200 bytes 4 pkt (dropped 1, overlimits 0 requeues 0)
 backlog 3000b 2p requeues 0
 a line of a newer tc
qdisc netem 8002: dev ddil3 root refcnt 2 limit 256 rate 9600bit
 Sent 31401 bytes 113 pkt (dropped 0, overlimits 0 requeues 0)
 backlog what 0p requeues 0
";

    /// A hand-made counters file of n2: `ip -6 -s -s ntable show` (iproute2 6) at the
    /// start and the end, an `inet` table among them, and the kept lines of `nstat
    /// -asz`.
    const N2_COUNTERS: &str = "\
== ntable at the start
$ ip -n mddil-7-n2 -6 -s -s ntable show
inet6 ndisc_cache
    thresh1 128 thresh2 512 thresh3 1024 gc_int 30000
    refcnt 1 reachable 25724 base_reachable 30000 retrans 1000
    gc_stale 60000 delay_probe 5000 queue 101
    app_probes 0 ucast_probes 3 mcast_probes 3
    anycast_delay 1000 proxy_delay 800 proxy_queue 64 locktime 0
    config key_len 16 entry_size 488 entries 2 last_flush 3d02h30m last_rand 0.21 hash_rnd 3141592653 hash_mask 00000007 hash_chain_gc 0 proxy_qlen 0
    stats allocs 9 destroys 3 hash_grows 1 res_failed 2 lookups 1022 hits 1010
    rcv_probes_mcast 0 rcv_probes_ucast 0 periodic_gc_runs 280 forced_gc_runs 0

inet arp_cache
    stats allocs 500 destroys 3 hash_grows 1 res_failed 77 lookups 1022 hits 1010

inet6 ndisc_cache
    dev ddil1
    refcnt 2 reachable 18810 base_reachable 30000 retrans 1000
== ntable at the end
$ ip -n mddil-7-n2 -6 -s -s ntable show
inet6 ndisc_cache
    config key_len 16 entry_size 488 entries 6 last_flush 3d02h34m last_rand 0.21 hash_rnd 3141592653 hash_mask 00000007 hash_chain_gc 0 proxy_qlen 0
    stats allocs 15 destroys 3 hash_grows 1 res_failed 5 lookups 2022 hits 2010
    rcv_probes_mcast 0 rcv_probes_ucast 4 periodic_gc_runs 280 forced_gc_runs 0

inet arp_cache
    stats allocs 900 destroys 3 hash_grows 1 res_failed 99 lookups 1022 hits 1010
== nstat at the end
$ ip netns exec mddil-7-n2 nstat -asz
#kernel
Ip6InDiscards                   0                  0.0
Ip6OutDiscards                  2                  0.0
Icmp6InNeighborSolicits         6                  0.0
Icmp6OutNeighborSolicits        9                  0.0
Icmp6InType135                  6                  0.0
Udp6RcvbufErrors                3                  0.0
";

    fn record<'a>(neighbours: &'a str, qdiscs: &'a str, counters: &'a str) -> NodeRecord<'a> {
        NodeRecord {
            neighbours,
            qdiscs,
            counters,
        }
    }

    #[test]
    fn a_wall_time_is_read_to_the_microsecond_in_any_number_of_digits() {
        let (start, rest) = stamp("[1970-01-01T00:00:00.000001] x").unwrap();
        assert_eq!((start.micros, rest), (1, "x"));
        let micros = |line: &str| stamp(line).map(|(stamp, _)| stamp.micros);
        assert_eq!(
            micros("[2000-03-01T00:00:00]"),
            Some(951_868_800_000_000),
            "after a leap day"
        );
        assert_eq!(
            micros("[2026-11-30T10:00:33.001207]"),
            micros("[2026-11-30T10:00:33.001207999]")
        );
        assert_eq!(
            micros("[2026-11-30T10:00:33.N]"),
            micros("[2026-11-30T10:00:33]"),
            "BSD date has no %N"
        );
        for wrong in [
            "2026-11-30T10:00:33.0 x",
            "[2026-11-30 10:00:33.0]",
            "[2026-13-30T10:00:33.0]",
            "[99999-11-30T10:00:33.0]",
            "[2026-11-30T10:00:33:00]",
            "[2026-11-30T-1:00:33]",
            "[]",
        ] {
            assert_eq!(micros(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn the_changes_are_on_the_cells_clock_and_the_states_counted_by_interface() {
        let n0 = "[2026-11-30T10:00:34.300000] fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE\n";
        let nodes = [
            record(n0, "", ""),
            record("", "", ""),
            record(N2_NEIGHBOURS, "", ""),
        ];
        let digest = digest("nominal-1", CLOCK, &nodes);
        let lines: Vec<&str> = digest.lines().collect();
        assert_eq!(
            lines[..9],
            [
                "link layer of nominal-1; the interface ddil<k> of n<i> is its end of the link to n<k>",
                "the cell's clock read 0 ms at [2026-11-30T10:00:00.250000000]",
                "changes of a neighbour to DELAY, PROBE, INCOMPLETE or FAILED (40 at most, INCOMPLETE and FAILED first):",
                "     32751 ms n2 fe80::8c2f:4bff:fe5e:1a01 dev ddil1 lladdr 8e:2f:4b:5e:1a:01 PROBE",
                "     34050 ms n0 fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE",
                "     35754 ms n2 fe80::8c2f:4bff:fe5e:1a01 dev ddil1  FAILED",
                "     36262 ms n2 fe80::8c2f:4bff:fe5e:1a01 dev ddil1  INCOMPLETE",
                "states the monitor reported, by interface:",
                "  n0 ddil1: 1 PROBE",
            ]
        );
        assert_eq!(
            lines[9],
            "  n2 ddil1: 2 REACHABLE, 1 STALE, 1 PROBE, 1 INCOMPLETE, 1 FAILED"
        );
        let unaligned = super::digest("nominal-1", "", &nodes);
        assert!(
            unaligned.contains("no clock line: the times are wall times"),
            "{unaligned}"
        );
        assert!(
            unaligned.contains(
                "  [2026-11-30T10:00:36.004311] n2 fe80::8c2f:4bff:fe5e:1a01 dev ddil1  FAILED"
            ),
            "{unaligned}"
        );
    }

    #[test]
    fn beyond_the_cap_unresolved_changes_are_listed_first() {
        let mut n0: String = (10..55)
            .map(|second| {
                format!(
                    "[2026-11-30T10:00:{second}.000000] fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE\n"
                )
            })
            .collect::<Vec<String>>()
            .concat();
        n0.push_str("[2026-11-30T10:00:59.000000] fe80::1 dev ddil1  FAILED\n");
        let digest = digest("nominal-1", CLOCK, &[record(&n0, "", "")]);
        let listed: Vec<&str> = digest
            .lines()
            .filter(|l| l.contains(" n0 fe80::1 "))
            .collect();
        assert_eq!(listed.len(), CHANGES);
        assert_eq!(
            listed[0],
            "      9750 ms n0 fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE"
        );
        assert_eq!(
            listed[CHANGES - 1],
            "     58750 ms n0 fe80::1 dev ddil1  FAILED"
        );
        assert!(
            digest.contains("\n  and 6 more in the .neigh.log files\n"),
            "{digest}"
        );
    }

    #[test]
    fn each_qdisc_gives_its_largest_backlog_and_every_drop() {
        let digest = digest(
            "nominal-1",
            CLOCK,
            &[
                record("", "", ""),
                record("", "", ""),
                record("", N2_QDISCS, ""),
            ],
        );
        let qdiscs: Vec<&str> = digest
            .lines()
            .skip_while(|l| *l != "qdiscs, by interface:")
            .skip(1)
            .take_while(|l| l.starts_with("  "))
            .collect();
        assert_eq!(
            qdiscs,
            [
                "  n2 ddil1 netem rate 9600bit: 3 samples; backlog at most 87p at 31012 ms and \
                 26214 bytes (21.8 s at the rate) at 31012 ms; dropped 4, the first by 31012 ms",
                "  n2 ddil3 netem rate 9600bit: 3 samples; backlog at most 1p at 30001 ms and \
                 1500 bytes (1.2 s at the rate) at 30001 ms; dropped 0",
            ]
        );
        assert_eq!(size("12Kb"), Some(12 * 1_024));
        assert_eq!(size("1Mb"), Some(1 << 20));
        assert_eq!(size("what"), None);
        assert_eq!(bits_per_second("64Kbit"), Some(64_000));
        assert_eq!(bits_per_second("1Mibit"), Some(1 << 20));
        assert_eq!(bits_per_second("9600"), None);
    }

    #[test]
    fn the_counters_are_those_not_zero_and_the_change_of_the_neighbour_table() {
        let nodes = [
            record("", "", ""),
            record("", "", "== nstat at the end\nfailed: `nstat`: gone\n"),
            record("", "", N2_COUNTERS),
        ];
        let digest = digest("nominal-1", CLOCK, &nodes);
        let counters: Vec<&str> = digest
            .lines()
            .skip_while(|l| *l != "counters not zero at the end:")
            .skip(1)
            .collect();
        assert_eq!(
            counters,
            [
                "  n2: Ip6OutDiscards 2, Icmp6InNeighborSolicits 6, Icmp6OutNeighborSolicits 9, Udp6RcvbufErrors 3",
                "  neighbour table, every namespace of the host, end less start: allocs +6, hits +1000, \
                 lookups +1000, rcv_probes_ucast +4, res_failed +3",
            ]
        );
    }

    /// Nothing, garbage, and numbers too large to add up give a digest, not a panic.
    #[test]
    fn a_digest_of_what_it_cannot_read_is_short_and_never_fails() {
        let huge = "\
[2026-11-30T10:00:30.0]
qdisc netem 1: dev ddil1 root rate 18446744073709551615Tbit
 Sent 1 bytes 1 pkt (dropped 18446744073709551615, overlimits 0 requeues 0)
 backlog 18446744073709551615Gb 18446744073709551615p requeues 0
[2026-11-30T10:00:31.0]
qdisc netem 1: dev ddil1 root rate 1bit
 Sent 1 bytes 1 pkt (dropped 18446744073709551614, overlimits 0 requeues 0)
 Sent 1 bytes 1 pkt (dropped 18446744073709551615, overlimits 0 requeues 0)
 backlog 18446744073709551615b 1p requeues 0
";
        let garbage = "[\n]]]\n== ntable at the end\n    stats allocs x res_failed 18446744073709551615\n== nstat at the end\nIcmp6InMsgs\n\u{fffd}\n";
        let clock = "[9999-12-31T23:59:59.999999] cell 18446744073709551615 ms\n[2026-11-30T10:00:00] cell -9223372036854775808 ms\n";
        let digest = digest(
            "x",
            clock,
            &[record(garbage, huge, garbage), record("", "", "")],
        );
        assert!(digest.contains("dropped 18446744073709551615"), "{digest}");
        assert!(
            digest.contains("res_failed +18446744073709551615"),
            "{digest}"
        );
        let empty = super::digest("x", "", &[]);
        assert_eq!(
            empty,
            "link layer of x; the interface ddil<k> of n<i> is its end of the link to n<k>\n\
             no clock line: the times are wall times\n\
             changes of a neighbour to DELAY, PROBE, INCOMPLETE or FAILED (40 at most, INCOMPLETE and FAILED first):\n  none\n\
             states the monitor reported, by interface:\n  none\n\
             qdiscs, by interface:\n  none\n\
             counters not zero at the end:\n  none\n"
        );
    }
}
