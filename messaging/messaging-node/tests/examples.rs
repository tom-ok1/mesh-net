use messaging_link_memory::{RadioBeacon, RadioTransport};
use messaging_node::{
    Issuer, LinkBeacon, MeshConfig, MeshId, Networks, NodeId, QuicConfig, RawTransport, StartError,
    Topic, public_key, start_with, start_with_static,
};

async fn start_a_quic_node_that_subscribes_publishes_and_awaits_an_event()
-> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let (seed, peer) = ([7; 32], [8; 32]);
    let members = vec![
        issuer.issue(mesh, NodeId::from_raw(1), public_key(seed), 1)?,
        issuer.issue(mesh, NodeId::from_raw(2), public_key(peer), 1)?,
    ];
    let config = MeshConfig::new(seed, mesh, issuer.public_key(), members);
    let quic = QuicConfig::new("[::]:7300".parse()?);
    let (started, _local_addr) = messaging_node::start(&config, quic)?;
    let mut node = started.node;
    node.subscribe("drone**".parse()?)?;
    node.publish(Topic::new(b"drone-a".to_vec())?, b"hello".to_vec())?;
    let event = node.next().await?;
    drop(event);
    Ok(())
}

fn start_a_node_over_raw_channels_and_a_beacon<R: RawTransport, B: LinkBeacon<Addr = R::Addr>>(
    raw: R,
    beacon: B,
    config: &MeshConfig,
) -> Result<(), StartError> {
    let mut node = start_with(config, Vec::new(), raw, beacon)?.node;
    let running = node.next();
    drop(running);
    Ok(())
}

fn start_a_node_over_raw_channels_that_dials_an_address<R: RawTransport>(
    raw: R,
    config: &MeshConfig,
    addr: R::Addr,
) -> Result<(), StartError> {
    let node = start_with_static(config, vec![addr], raw)?;
    drop(node);
    Ok(())
}

#[test]
fn a_quic_node_that_subscribes_publishes_and_awaits_an_event_compiles() {
    let _ = start_a_quic_node_that_subscribes_publishes_and_awaits_an_event;
}

#[test]
fn a_node_over_raw_channels_and_a_beacon_compiles() {
    let _ = start_a_node_over_raw_channels_and_a_beacon::<RadioTransport, RadioBeacon>;
}

#[test]
fn a_node_over_raw_channels_that_dials_an_address_compiles() {
    let _ = start_a_node_over_raw_channels_that_dials_an_address::<RadioTransport>;
}

#[test]
fn a_new_quic_config_dials_no_one() -> Result<(), Box<dyn std::error::Error>> {
    let config = QuicConfig::new("[::]:7300".parse()?);
    assert!(matches!(config.networks, Networks::Unlisted { seeds, .. } if seeds.is_empty()));
    Ok(())
}
