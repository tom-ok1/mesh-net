use super::{
    CallId, Effects, EntityId, Fault, Operation, Output, Report, Request, RequestTag, RequestTrace,
    TaskKey, TaskState,
    protocol::{DONE, FEEDBACK, state_code},
};
use model::NodeId;
use std::time::Duration;

pub(in crate::engine) struct Owner {
    me: NodeId,
    sequence: u64,
}
impl Owner {
    pub(super) fn new(me: NodeId, wall_clock_ms: u64) -> Self {
        Self {
            me,
            sequence: wall_clock_ms.saturating_mul(1000),
        }
    }

    pub(in crate::engine) fn report(
        &mut self,
        effects: &mut Effects,
        call: CallId,
        entity: &EntityId,
        report: Report,
    ) {
        if report.state == TaskState::Pending {
            effects.delivered(call, Err(Fault::Invalid));
            return;
        }
        self.sequence = self.sequence.saturating_add(1);
        let done = report.state.is_done();
        let packet = Request {
            op: if done { DONE } else { FEEDBACK },
            id: report.id.as_bytes().to_vec(),
            entity: entity.to_string(),
            kind: 0,
            state: state_code(report.state),
            spec: report.detail,
            sequence: self.sequence,
        };
        match packet.encode_packet() {
            Err(e) => effects.delivered(call, Err(e)),
            Ok(payload) if done => {
                effects.outputs.push_back(Output::Request {
                    tag: RequestTag {
                        owner: report.author,
                        trace: RequestTrace::Existing {
                            key: TaskKey {
                                owner: self.me,
                                id: report.id,
                            },
                            purpose: "done",
                        },
                        operation: Operation::Done(call),
                    },
                    payload,
                    timeout: Duration::from_secs(90),
                });
            }
            Ok(payload) => {
                effects.outputs.push_back(Output::Notify {
                    call,
                    author: report.author,
                    payload,
                });
            }
        }
    }
}
