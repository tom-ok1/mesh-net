//! What netem counts on a veth.

/// The bytes netem counts on a veth for a datagram besides its payload: Ethernet 14,
/// IPv6 40, UDP 8.
pub const WIRE_OVERHEAD: usize = 62;
