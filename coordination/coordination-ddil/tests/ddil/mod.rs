//! What only this test target uses of the in-process run, whose shared part, the
//! scenarios, the player, the checkers, the report and the expectations, is the
//! crate coordination-ddil: `testing` (reading transcripts back, comparing runs,
//! where reports go), `matrix` (the cells, the table, the sweep) and `radio`
//! (messaging-link-memory's `Air` as the player's radio, which the example
//! `ddil_netns` loads too).

pub(crate) mod matrix;
pub(crate) mod radio;
pub(crate) mod testing;

#[cfg(test)]
mod checker_tests;
