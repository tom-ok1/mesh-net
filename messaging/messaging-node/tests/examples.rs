use messaging_link_memory::{RadioBeacon, RadioTransport};
use messaging_node::{
    DEFAULT_BEACON_PORT, Issuer, LinkBeacon, MeshConfig, MeshId, Networks, NodeId, QuicConfig, Raw,
    RawTransport, StartError, Topic, link_local, no_beacon, public_key, start,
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
    let beacon = link_local(DEFAULT_BEACON_PORT);
    let started = start(&config, quic, Vec::new(), beacon)?;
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
    let mut node = start(config, Raw(raw), Vec::new(), |()| {
        Ok::<_, StartError>(beacon)
    })?
    .node;
    let running = node.next();
    drop(running);
    Ok(())
}

fn start_a_node_over_raw_channels_that_dials_an_address<R: RawTransport>(
    raw: R,
    config: &MeshConfig,
    addr: R::Addr,
) -> Result<(), StartError> {
    let node = start(config, Raw(raw), vec![addr], no_beacon)?;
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

#[tokio::test]
async fn a_new_quic_config_dials_no_one() -> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([7; 32]), 1)?;
    let config = MeshConfig::new([7; 32], mesh, issuer.public_key(), vec![me]);
    let quic = QuicConfig::new("127.0.0.1:0".parse()?);
    assert_eq!(quic.networks, Networks::Unlisted);
    let started = start(&config, quic, Vec::new(), no_beacon)?;
    assert!(started.node.peering().is_empty());
    Ok(())
}
