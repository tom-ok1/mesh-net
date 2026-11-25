//! Two nodes in one process: a drone that publishes itself and flies where it is
//! told, and a ground station that finds it and sends it somewhere.
//!
//!     cargo run -p messaging-sdk --example quickstart

use std::io::Write;
use std::time::Duration;

use messaging_sdk::{
    Change, Component, Discovery, Entity, Error, Finished, Health, Location, Node, NodeConfig,
    NodeError, Task, TaskKind, Template, node_id,
};
use serde::{Deserialize, Serialize};

type AnyResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Serialize, Deserialize)]
struct GoTo {
    lat: f64,
    lon: f64,
}

impl Task for GoTo {
    const KIND: TaskKind = TaskKind::from_raw(7);
}

#[derive(Debug, Serialize, Deserialize)]
struct Flight {
    armed: bool,
}

impl Component for Flight {
    const NAME: &'static str = "flight";
}

fn say(line: &str) -> AnyResult {
    writeln!(std::io::stdout().lock(), "{line}")?;
    Ok(())
}

fn describe(position: Location) -> Result<Entity, messaging_sdk::BodyError> {
    Entity::new(Template::Asset, "Quadcopter")
        .at(position)
        .health(Health::ok().battery_pct(80.0))
        .with(&Flight { armed: true })
}

async fn drone(node: Node) -> AnyResult {
    let me = node
        .own("drone-1", Duration::from_secs(5))?
        .accepting::<GoTo>();
    let mut position = Location::new(35.68, 139.76);
    let mut tasks = me.tasks().await?;
    let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                me.publish(&describe(position)?).await?;
            }
            offer = tasks.next() => {
                let offer = offer.ok_or("the node stopped")?;
                let Some(Ok(goto)) = offer.spec::<GoTo>() else {
                    offer.refuse("not a task this drone knows").await?;
                    continue;
                };
                say(&format!("drone: flying to {}, {}", goto.lat, goto.lon))?;
                let running = offer.start("flying").await?;
                position = Location::new(goto.lat, goto.lon);
                running.succeed("arrived").await?;
            }
        }
    }
}

async fn ground_station(node: Node) -> AnyResult {
    let goto = GoTo {
        lat: 35.70,
        lon: 139.80,
    };
    let (_, mut changes) = node.watch().await?;
    let task = loop {
        let Change::Updated(drone) = changes.next().await.ok_or("the node stopped")? else {
            continue;
        };
        match node
            .request(&drone.id, Duration::from_secs(30), &goto)
            .await
        {
            Ok(task) => {
                say(&format!(
                    "gcs: found {} at {:?}, armed: {:?}",
                    drone.id,
                    drone.value.location.map(|l| (l.lat, l.lon)),
                    drone.value.component::<Flight>()?.map(|f| f.armed),
                ))?;
                break task;
            }
            Err(Error::Node(NodeError::NoRoute)) => {}
            Err(other) => return Err(other.into()),
        }
    };
    match task.finished().await? {
        Finished::Ok { detail } => say(&format!("gcs: done, {}", String::from_utf8_lossy(&detail))),
        other => say(&format!("gcs: did not finish: {other:?}")),
    }
}

fn config(seed: [u8; 32], peer: [u8; 32]) -> AnyResult<NodeConfig> {
    let mut config = NodeConfig::new(seed, "127.0.0.1:0".parse()?, vec![node_id(peer)]);
    config.discovery = Discovery::Off;
    Ok(config)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> AnyResult {
    let (drone_seed, gcs_seed) = ([1; 32], [2; 32]);
    let on_drone = messaging_sdk::start(config(drone_seed, gcs_seed)?)?;
    let mut gcs_config = config(gcs_seed, drone_seed)?;
    gcs_config.dial = vec![on_drone.local_addr.ok_or("no address")?];
    let on_gcs = messaging_sdk::start(gcs_config)?;

    tokio::select! {
        stopped = on_drone.runner.run() => Err(format!("the drone's node stopped: {stopped:?}").into()),
        stopped = on_gcs.runner.run() => Err(format!("the ground station's node stopped: {stopped:?}").into()),
        failed = drone(on_drone.node) => failed,
        done = ground_station(on_gcs.node) => done,
    }
}
