//! ADR 0012: the standard entity body is JSON whose bytes are fixed by golden
//! strings, and a body written by a later version still reads.

use messaging_model::{
    Component, ENTITY_KIND, Entity, EntityType, Health, HealthStatus, Location, Task, TaskKind,
    Template,
};
use serde::{Deserialize, Serialize};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Flight {
    armed: bool,
    mode: String,
}

impl Component for Flight {
    const NAME: &'static str = "flight";
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Radio {
    range_m: u32,
}

impl Component for Radio {
    const NAME: &'static str = "radio";
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct GoTo {
    lat: f64,
    lon: f64,
    alt_rel_m: f32,
}

impl Task for GoTo {
    const KIND: TaskKind = TaskKind::from_raw(7);
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Land;

impl Task for Land {
    const KIND: TaskKind = TaskKind::from_raw(8);
}

fn drone() -> Result<Entity, messaging_model::BodyError> {
    Entity::new(Template::Asset, "Quadcopter")
        .described("drone-1")
        .at(Location::new(35.5, 139.25)
            .altitude_msl_m(40.0)
            .altitude_rel_m(10.0)
            .heading_deg(90.0)
            .ground_speed_mps(2.5))
        .health(Health::ok().battery_pct(80.0).message("ready"))
        .with(&Flight {
            armed: true,
            mode: "GUIDED".into(),
        })
}

const GOLDEN: &str = concat!(
    r#"{"description":"drone-1","#,
    r#""ontology":{"template":"asset","platform_type":"Quadcopter"},"#,
    r#""location":{"lat":35.5,"lon":139.25,"alt_msl_m":40.0,"alt_rel_m":10.0,"heading_deg":90.0,"ground_speed_mps":2.5},"#,
    r#""health":{"status":"ok","battery_pct":80.0,"message":"ready"},"#,
    r#""components":{"flight":{"armed":true,"mode":"GUIDED"}}}"#,
);

#[test]
fn a_full_entity_encodes_to_the_golden_bytes_and_back() -> TestResult {
    let drone = drone()?;
    assert_eq!(String::from_utf8(drone.to_body()?)?, GOLDEN);
    assert_eq!(Entity::from_body(GOLDEN.as_bytes())?, drone);
    Ok(())
}

#[test]
fn an_empty_entity_is_an_empty_object() -> TestResult {
    assert_eq!(Entity::default().to_body()?, b"{}");
    assert_eq!(Entity::from_body(b"{}")?, Entity::default());
    Ok(())
}

#[test]
fn the_typed_entry_of_messaging_proto_uses_the_same_bytes() -> TestResult {
    let drone = drone()?;
    assert_eq!(Entity::KIND, ENTITY_KIND);
    assert_eq!(drone.encode(), drone.to_body()?);
    assert_eq!(Entity::decode(GOLDEN.as_bytes())?, drone);
    Ok(())
}

#[test]
fn a_body_from_a_later_version_still_reads() -> TestResult {
    let later = concat!(
        r#"{"description":"sat","sensors":[{"fov_deg":30}],"#,
        r#""ontology":{"template":"satellite","platform_type":"Cubesat","specific_type":"3U"},"#,
        r#""location":{"lat":1.0,"lon":2.0,"velocity_enu":[1,2,3]},"#,
        r#""health":{"status":"charging","battery_pct":12.5}}"#,
    );
    let read = Entity::from_body(later.as_bytes())?;
    assert_eq!(read.description, "sat");
    let ontology = read.ontology.ok_or("no ontology")?;
    assert_eq!(ontology.template, Template::Unknown);
    assert_eq!(ontology.platform_type, "Cubesat");
    assert_eq!(read.location, Some(Location::new(1.0, 2.0)));
    let health = read.health.ok_or("no health")?;
    assert_eq!(health.status, HealthStatus::Unknown);
    assert_eq!(health.battery_pct, Some(12.5));
    Ok(())
}

#[test]
fn bytes_that_are_not_an_entity_are_an_error() {
    for bad in [
        &b""[..],
        b"7",
        b"{\"location\":{\"lat\":1.0}}",
        b"{} {}",
        b"\xff",
    ] {
        assert!(Entity::from_body(bad).is_err(), "{bad:?} decoded");
    }
}

#[test]
fn components_are_read_by_name_and_type() -> TestResult {
    let mut drone = drone()?;
    assert_eq!(drone.component::<Radio>()?, None);
    drone.set(&Radio { range_m: 500 })?;
    assert_eq!(drone.component::<Radio>()?, Some(Radio { range_m: 500 }));
    assert_eq!(
        drone.component_names().collect::<Vec<_>>(),
        ["flight", "radio"]
    );
    drone.set(&Flight {
        armed: false,
        mode: "RTL".into(),
    })?;
    assert_eq!(
        drone.component::<Flight>()?.map(|f| f.armed),
        Some(false),
        "set replaces"
    );
    Ok(())
}

#[test]
fn a_component_of_another_shape_under_the_same_name_is_an_error() -> TestResult {
    let body = br#"{"components":{"flight":{"armed":"yes"}}}"#;
    let read = Entity::from_body(body)?;
    assert!(read.component::<Flight>().is_err());
    Ok(())
}

#[test]
fn a_task_spec_round_trips_and_rejects_another_shape() -> TestResult {
    let goto = GoTo {
        lat: 35.5,
        lon: 139.25,
        alt_rel_m: 10.0,
    };
    let spec = goto.to_spec()?;
    assert_eq!(
        String::from_utf8(spec.clone())?,
        r#"{"lat":35.5,"lon":139.25,"alt_rel_m":10.0}"#
    );
    assert_eq!(GoTo::from_spec(&spec)?, goto);
    assert_eq!(Land.to_spec()?, b"null");
    assert_eq!(Land::from_spec(b"null")?, Land);
    assert!(GoTo::from_spec(b"null").is_err());
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Wind {
    speed_mps: f32,
}

impl Component for Wind {
    const NAME: &'static str = "wind";
}

#[test]
fn a_number_that_is_not_finite_does_not_encode() {
    let bad = [
        Entity::default().at(Location::new(f64::NAN, 1.0)),
        Entity::default().at(Location::new(1.0, f64::INFINITY)),
        Entity::default().at(Location::new(1.0, 2.0).altitude_msl_m(f32::INFINITY)),
        Entity::default().at(Location::new(1.0, 2.0).altitude_rel_m(f32::NAN)),
        Entity::default().at(Location::new(1.0, 2.0).heading_deg(f32::NAN)),
        Entity::default().at(Location::new(1.0, 2.0).ground_speed_mps(f32::NEG_INFINITY)),
        Entity::default().health(Health::ok().battery_pct(f32::NAN)),
    ];
    for entity in bad {
        assert!(entity.to_body().is_err(), "{entity:?} encoded");
    }
}

#[test]
fn a_number_that_is_not_finite_does_not_decode() {
    for bad in [
        &br#"{"location":{"lat":0,"lon":0,"alt_msl_m":1e39}}"#[..],
        br#"{"location":{"lat":0,"lon":0,"heading_deg":-1e39}}"#,
        br#"{"health":{"status":"ok","battery_pct":1e39}}"#,
    ] {
        let read = Entity::from_body(bad);
        assert!(read.is_err(), "decoded {read:?}");
    }
}

#[test]
fn a_component_that_would_not_read_back_is_not_set() {
    let set = Entity::default().with(&Wind {
        speed_mps: f32::NAN,
    });
    assert!(set.is_err(), "{set:?}");
}
