//! Historical test identifiers describe the original scenarios. Their assertions
//! follow the owner-committed protocol.
//!
//! - author: disconnect, timeout and restart leave owner state untouched. GET
//!   resolves uncertainty. The first terminal record wins over every later update.
//! - owner: a duplicate RUN returns the original record indefinitely. Deadlines
//!   apply to Pending only. Each newly accepted task gets a single offer.
//! - cancel: missing IDs cannot be reserved. Pending cancels immediately and
//!   Running records one cancellation request until the agent confirms the end.
//! - server: replacing a registration revokes the previous generation. Closing
//!   a server does not complete its running tasks.
//! - prop: exercise reordered observations and timers. The contract target drives
//!   request loss, duplicate delivery, recovery and reconciliation after healing.

mod author;
mod cancel;
mod common;
mod entities;
mod owner;
mod prop;
mod server;
