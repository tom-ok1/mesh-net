//! Historical identifiers follow the original scenarios. RPC admission is now
//! explicit. The agent owns execution, messaging filters retransmissions and
//! only the author retains live streams. No restarts replay accepted work.

mod author;
mod cancel;
mod common;
mod entities;
mod entity_room;
mod lifecycle;
mod owner;
mod prop;
mod server;
