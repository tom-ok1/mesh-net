//! The in-process run of docs/adr/0023, as modules any test target of
//! coordination-node can share: a scenario as data, the transcript a run records and
//! its line format, the application that carries out a scenario on one node, the
//! player, the checkers of the rows of docs/adr/0019, the report, the profiles and
//! the scenarios by name, and the expectations. The examples of the netns run include
//! those by `#[path]`, so each of their items is used by an example too.
//!
//! What only this test target uses lives in `testing` (reading transcripts back,
//! comparing runs, where reports go) and `matrix` (the cells, the table, the sweep).

pub(crate) mod app;
pub(crate) mod checkers;
pub(crate) mod expectations;
pub(crate) mod player;
pub(crate) mod profiles;
pub(crate) mod report;
pub(crate) mod scenario;
pub(crate) mod scenarios;
pub(crate) mod transcript;

pub(crate) mod matrix;
pub(crate) mod testing;

#[cfg(test)]
mod checker_tests;
