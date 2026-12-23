//! Bounded model, one accepted task with a fresh ID, at most one retry,
//! one completion and a finite deadline. No fairness or network liveness assumed.
//! Compare the transition model with the trace predicate and the public Engine.
use crate::common::*;
use coordination_proto::{CallId, Fault, Output};
use model::Event;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Input {
    Completion,
    Decision,
    Deadline,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Accept,
    Refuse,
    Lost,
    AtDeadline,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Cancelled,
    Timeout,
}
#[derive(Debug, Clone, Copy)]
struct Trace {
    prior_loss: bool,
    decision: Decision,
    arrival: u64,
    timer_first: bool,
}
const DEADLINE: u64 = 30_000;
impl Trace {
    fn decision_at(self) -> u64 {
        match self.decision {
            Decision::AtDeadline => DEADLINE,
            _ => 20_004,
        }
    }
    fn traces() -> impl Iterator<Item = Self> {
        [false, true].into_iter().flat_map(|prior_loss| {
            [
                Decision::Accept,
                Decision::Refuse,
                Decision::Lost,
                Decision::AtDeadline,
            ]
            .into_iter()
            .flat_map(move |decision| {
                [20_003, 20_005, DEADLINE - 1, DEADLINE]
                    .into_iter()
                    .flat_map(move |arrival| {
                        [false, true].map(|timer_first| Self {
                            prior_loss,
                            decision,
                            arrival,
                            timer_first,
                        })
                    })
            })
        })
    }
    fn schedule(self) -> [(u64, Input); 3] {
        let mut events = [
            (self.decision_at(), Input::Decision),
            (DEADLINE, Input::Deadline),
            (self.arrival, Input::Completion),
        ];
        if self.timer_first {
            events.swap(0, 1);
        }
        events.sort_by_key(|e| e.0);
        events
    }
    fn expected(self) -> End {
        if self.arrival < DEADLINE && (self.prior_loss || self.decision != Decision::Refuse) {
            End::Cancelled
        } else {
            End::Timeout
        }
    }
}
#[test]
fn bounded_cancel_orderings() {
    let mut witnesses = [0; 2];
    for t in Trace::traces() {
        let mut pending = false;
        let mut may_cancel = t.prior_loss;
        let mut decided = false;
        let mut end = None;

        for (at, kind) in t.schedule() {
            if end.is_some() {
                continue;
            }
            if at >= DEADLINE {
                end = Some(if pending {
                    End::Cancelled
                } else {
                    End::Timeout
                });
            } else if kind == Input::Completion {
                if !decided {
                    pending = true;
                } else if may_cancel {
                    end = Some(End::Cancelled);
                }
            } else {
                decided = true;
                may_cancel |= t.decision != Decision::Refuse;
                if pending && may_cancel {
                    end = Some(End::Cancelled);
                }
                pending = false;
            }
        }
        assert_eq!(end, Some(t.expected()), "{t:?}");
        witnesses[usize::from(end == Some(End::Cancelled))] += 1;
    }
    assert_eq!(witnesses, [22, 42]);
}
#[test]
fn bounded_admission_revisions() {
    for first in 1..=3 {
        for second in 1..=3 {
            for same_entity in [true, false] {
                let buffered = if same_entity && second > first {
                    second
                } else {
                    first
                };
                assert_eq!(
                    buffered,
                    if same_entity {
                        first.max(second)
                    } else {
                        first
                    }
                );
            }
        }
    }
}

#[test]
fn engine_matches_cancel_model() -> TestResult {
    for t in Trace::traces() {
        let mut e = engine(1);
        e.start_with_timeout(at(0), CallId(1), node(2), key().id, task()?, ms(DEADLINE));
        take(&mut e, 1)?;
        answer(&mut e, 1, Ok(()));
        outputs(&mut e);
        if t.prior_loss {
            e.cancel(at(3), CallId(2), key());
            take(&mut e, 2)?;
            e.handle_event(at(10_003), Event::TimedOut { request: id(2) });
            assert_eq!(
                outputs(&mut e),
                [Output::Answer {
                    call: CallId(2),
                    result: Err(Fault::Timeout)
                }]
            );
        }
        let start = if t.decision == Decision::AtDeadline {
            20_002
        } else {
            10_004
        };
        e.cancel(at(start), CallId(3), key());
        assert_eq!(take(&mut e, 3)?.1, ms(t.decision_at() - start));

        let mut ends = vec![];
        let mut answers = vec![];
        let mut receipts = vec![];
        let mut decision_seen = false;
        let mut completion_seen = false;
        for (now, kind) in t.schedule() {
            decision_seen |= kind == Input::Decision;
            completion_seen |= kind == Input::Completion;
            if kind == Input::Completion {
                deliver(&mut e, now, 2, &update(1, 6), 90_000)?;
            } else if kind == Input::Deadline {
                e.handle_timeout(at(now));
            } else {
                match t.decision {
                    Decision::Accept => answer_at(&mut e, now, 3, Ok(())),
                    Decision::Refuse => answer_at(&mut e, now, 3, Err(Fault::Rejected)),
                    _ => e.handle_event(at(now), Event::TimedOut { request: id(3) }),
                }
            }
            for o in outputs(&mut e) {
                match o {
                    Output::Progress {
                        call: CallId(1),
                        terminal: true,
                        result,
                    } => ends.push(match result {
                        Ok(v) if v.state == CANCELLED && v.cancel_requested => End::Cancelled,
                        Err(Fault::Timeout) => End::Timeout,
                        _ => panic!("unexpected progress {result:?}"),
                    }),
                    Output::Answer {
                        call: CallId(3),
                        result,
                    } => answers.push(result.map(|v| v.cancel_requested)),
                    Output::Respond { .. } => receipts.push(replied(&[o])),
                    Output::Event(_) | Output::RequestFailed(_) | Output::StatusDropped { .. } => {}
                    _ => panic!("unexpected {o:?}"),
                }
            }
            let due = if t.expected() == End::Cancelled {
                t.arrival.max(t.decision_at())
            } else {
                DEADLINE
            };
            assert_eq!(answers.len(), usize::from(decision_seen), "{t:?}");
            assert_eq!(
                receipts.len(),
                usize::from(completion_seen && (decision_seen || now >= DEADLINE)),
                "{t:?}"
            );
            assert_eq!(ends.len(), usize::from(now >= due), "{t:?}");
        }
        assert_eq!(ends, [t.expected()], "{t:?}");
        assert_eq!(
            answers,
            [match t.decision {
                Decision::Accept => Ok(true),
                Decision::Refuse => Err(Fault::Rejected),
                _ => Err(Fault::Timeout),
            }]
        );
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].is_ok(), t.expected() == End::Cancelled);
        assert!(e.tasks().is_empty());
    }
    Ok(())
}
#[test]
fn engine_matches_admission_model() -> TestResult {
    for first in 1..=3 {
        for second in 1..=3 {
            for same_entity in [true, false] {
                let mut e = starting()?;
                notify(&mut e, 2, &update(first, 1))?;
                let mut done = update(second, 2);
                if !same_entity {
                    done.entity = "other".into();
                }
                deliver(&mut e, 4, 2, &done, 90_000)?;
                let mut out = outputs(&mut e);
                assert!(!out.iter().any(|o| matches!(o, Output::Progress { .. })));
                answer_at(&mut e, 5, 1, Ok(()));
                out.extend(outputs(&mut e));
                let terminal = same_entity && second > first;
                assert_eq!(
                    replied(&out).is_ok(),
                    terminal,
                    "{first} {second} {same_entity}"
                );
                assert_eq!(
                    e.task(key()).map(|v| v.revision),
                    (!terminal).then_some(first)
                );
                assert_eq!(
                    out.iter()
                        .filter_map(|o| if let Output::Progress { result: Ok(v), .. } = o {
                            Some((v.state, v.revision))
                        } else {
                            None
                        })
                        .collect::<Vec<_>>(),
                    [if terminal {
                        (SUCCESS, second)
                    } else {
                        (RUNNING, first)
                    }]
                );
            }
        }
    }
    Ok(())
}
