//! The standard model of the messaging layer (docs/adr/0012): one [`Entity`] body
//! that says what a thing is, where it is and how healthy it is, so applications
//! share entities without defining a type or a codec, and the two one-line traits an
//! application implements for what stays its own: [`Task`] for a command and
//! [`Component`] for extra state on an entity.
//!
//! Pure like messaging-proto: no runtime, no sockets. Bodies are JSON, so a field
//! added later is ignored by nodes that do not know it.
//!
//! ```
//! use messaging_model::{Component, Entity, Health, Location, Task, TaskKind, Template};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct GoTo { lat: f64, lon: f64 }
//! impl Task for GoTo {
//!     const KIND: TaskKind = TaskKind::from_raw(7);
//! }
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct Flight { armed: bool }
//! impl Component for Flight {
//!     const NAME: &'static str = "flight";
//! }
//!
//! let drone = Entity::new(Template::Asset, "Quadcopter")
//!     .described("drone-1")
//!     .at(Location::new(35.68, 139.76).altitude_msl_m(40.0))
//!     .health(Health::ok().battery_pct(80.0))
//!     .with(&Flight { armed: true })?;
//! let read = Entity::from_body(&drone.to_body()?)?;
//! assert_eq!(read, drone);
//! assert_eq!(read.component::<Flight>()?, Some(Flight { armed: true }));
//!
//! let spec = GoTo { lat: 35.0, lon: 139.0 }.to_spec()?;
//! assert_eq!(GoTo::from_spec(&spec)?, GoTo { lat: 35.0, lon: 139.0 });
//! # Ok::<(), messaging_model::BodyError>(())
//! ```

use std::collections::BTreeMap;

pub use messaging_proto::{BodyError, EntityKind, EntityType, TaskKind};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The entity kind of the standard [`Entity`] body.
pub const ENTITY_KIND: EntityKind = EntityKind::from_raw(1);

/// The body of a standard entity. Its id, owner, version, lifetime, live flag and
/// accepted task kinds are the envelope's (docs/adr/0011); this is everything else.
/// Every part is optional, and a part this version does not know is ignored.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Entity {
    /// Text for people.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// What it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ontology: Option<Ontology>,
    /// Where it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<Location>,
    /// How healthy it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health: Option<Health>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    components: BTreeMap<String, serde_json::Value>,
}

impl Entity {
    /// An entity of this template and platform type, with nothing else set.
    #[must_use]
    pub fn new(template: Template, platform_type: impl Into<String>) -> Self {
        Self {
            ontology: Some(Ontology {
                template,
                platform_type: platform_type.into(),
            }),
            ..Self::default()
        }
    }

    /// Sets the description.
    #[must_use]
    pub fn described(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the location.
    #[must_use]
    pub fn at(mut self, location: Location) -> Self {
        self.location = Some(location);
        self
    }

    /// Sets the health.
    #[must_use]
    pub fn health(mut self, health: Health) -> Self {
        self.health = Some(health);
        self
    }

    /// Adds or replaces the application's component `C`.
    ///
    /// # Errors
    ///
    /// [`BodyError`] if `C` does not serialize as JSON, or would not read back, as
    /// with a number that is not finite.
    pub fn with<C: Component>(mut self, component: &C) -> Result<Self, BodyError> {
        self.set(component)?;
        Ok(self)
    }

    /// Adds or replaces the application's component `C`.
    ///
    /// # Errors
    ///
    /// [`BodyError`] if `C` does not serialize as JSON, or would not read back, as
    /// with a number that is not finite.
    pub fn set<C: Component>(&mut self, component: &C) -> Result<(), BodyError> {
        let value = serde_json::to_value(component).map_err(|e| unwritable(C::NAME, &e))?;
        C::deserialize(&value).map_err(|e| unwritable(C::NAME, &e))?;
        self.components.insert(C::NAME.to_owned(), value);
        Ok(())
    }

    /// The application's component `C`, or `None` if the entity carries none.
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the component under [`Component::NAME`] is not a `C`.
    pub fn component<C: Component>(&self) -> Result<Option<C>, BodyError> {
        self.components
            .get(C::NAME)
            .map(|value| C::deserialize(value).map_err(|e| unreadable(C::NAME, &e)))
            .transpose()
    }

    /// The names of the application components it carries, in order.
    pub fn component_names(&self) -> impl Iterator<Item = &str> {
        self.components.keys().map(String::as_str)
    }

    /// Encodes the body.
    ///
    /// # Errors
    ///
    /// [`BodyError`] if a number in the location or the health is not finite: JSON
    /// has no such number, and no node could read the body.
    pub fn to_body(&self) -> Result<Vec<u8>, BodyError> {
        self.finite()?;
        serde_json::to_vec(self).map_err(|e| unwritable("entity", &e))
    }

    /// Decodes a body of [`ENTITY_KIND`].
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the bytes are not a standard entity, or hold a number too
    /// large for its field.
    pub fn from_body(body: &[u8]) -> Result<Self, BodyError> {
        let entity: Self = serde_json::from_slice(body).map_err(|e| unreadable("entity", &e))?;
        entity.finite()?;
        Ok(entity)
    }

    fn finite(&self) -> Result<(), BodyError> {
        let location = self.location.as_ref();
        let wide = [location.map(|l| l.lat), location.map(|l| l.lon)];
        let narrow = [
            location.and_then(|l| l.alt_msl_m),
            location.and_then(|l| l.alt_rel_m),
            location.and_then(|l| l.heading_deg),
            location.and_then(|l| l.ground_speed_mps),
            self.health.as_ref().and_then(|h| h.battery_pct),
        ];
        let finite = wide.into_iter().flatten().all(f64::is_finite)
            && narrow.into_iter().flatten().all(f32::is_finite);
        if finite {
            Ok(())
        } else {
            Err(BodyError::new("a number of the entity is not finite"))
        }
    }
}

impl EntityType for Entity {
    const KIND: EntityKind = ENTITY_KIND;

    fn encode(&self) -> Vec<u8> {
        self.to_body().unwrap_or_default()
    }

    fn decode(body: &[u8]) -> Result<Self, BodyError> {
        Self::from_body(body)
    }
}

fn unreadable(what: &str, error: &serde_json::Error) -> BodyError {
    BodyError::new(format!("{what} does not decode: {error}"))
}

fn unwritable(what: &str, error: &serde_json::Error) -> BodyError {
    BodyError::new(format!("{what} does not encode: {error}"))
}

/// What an entity is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ontology {
    /// The broad class.
    pub template: Template,
    /// The application's name for the platform, such as "Quadcopter".
    pub platform_type: String,
}

/// The broad class of an entity. A class added by a later version reads as
/// [`Template::Unknown`].
///
/// ```
/// use messaging_model::Template;
///
/// assert_eq!(serde_json::from_str::<Template>("\"asset\"")?, Template::Asset);
/// assert_eq!(serde_json::from_str::<Template>("\"satellite\"")?, Template::Unknown);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Template {
    /// Something under the mesh's control: a vehicle, a sensor, a station.
    Asset,
    /// Something observed.
    Track,
    /// A place or a shape on the map.
    Geo,
    /// A person at a console.
    Operator,
    /// A class this version does not know.
    #[serde(other)]
    Unknown,
}

/// Where an entity is, in WGS 84.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Location {
    /// Latitude in degrees.
    pub lat: f64,
    /// Longitude in degrees.
    pub lon: f64,
    /// Altitude above mean sea level in metres.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alt_msl_m: Option<f32>,
    /// Altitude above the ground or the launch point in metres.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alt_rel_m: Option<f32>,
    /// Heading in degrees clockwise from north.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heading_deg: Option<f32>,
    /// Speed over the ground in metres per second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_speed_mps: Option<f32>,
}

impl Location {
    /// A position with nothing else known.
    #[must_use]
    pub const fn new(lat: f64, lon: f64) -> Self {
        Self {
            lat,
            lon,
            alt_msl_m: None,
            alt_rel_m: None,
            heading_deg: None,
            ground_speed_mps: None,
        }
    }

    /// Sets the altitude above mean sea level.
    #[must_use]
    pub const fn altitude_msl_m(mut self, metres: f32) -> Self {
        self.alt_msl_m = Some(metres);
        self
    }

    /// Sets the altitude above the ground or the launch point.
    #[must_use]
    pub const fn altitude_rel_m(mut self, metres: f32) -> Self {
        self.alt_rel_m = Some(metres);
        self
    }

    /// Sets the heading.
    #[must_use]
    pub const fn heading_deg(mut self, degrees: f32) -> Self {
        self.heading_deg = Some(degrees);
        self
    }

    /// Sets the ground speed.
    #[must_use]
    pub const fn ground_speed_mps(mut self, speed: f32) -> Self {
        self.ground_speed_mps = Some(speed);
        self
    }
}

/// How healthy an entity is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Health {
    /// The summary.
    pub status: HealthStatus,
    /// Battery charge, 0 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub battery_pct: Option<f32>,
    /// Why it is not ok, or the latest note for people.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl Health {
    /// Health with this summary and nothing else known.
    #[must_use]
    pub const fn new(status: HealthStatus) -> Self {
        Self {
            status,
            battery_pct: None,
            message: None,
        }
    }

    /// Working as intended.
    #[must_use]
    pub const fn ok() -> Self {
        Self::new(HealthStatus::Ok)
    }

    /// Sets the battery charge.
    #[must_use]
    pub const fn battery_pct(mut self, percent: f32) -> Self {
        self.battery_pct = Some(percent);
        self
    }

    /// Sets the message.
    #[must_use]
    pub fn message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }
}

/// The summary of an entity's health. A status added by a later version reads as
/// [`HealthStatus::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HealthStatus {
    /// Working as intended.
    Ok,
    /// Working, with a fault.
    Degraded,
    /// Not working.
    Failed,
    /// Not known, or a status this version does not know.
    #[serde(other)]
    Unknown,
}

/// An application's task type: a kind number on a type that derives serde's
/// `Serialize` and `Deserialize`. The spec travels as JSON.
pub trait Task: Serialize + DeserializeOwned {
    /// The kind number of every task of this type. Kind numbers are a registry the
    /// applications of one mesh keep between them (docs/adr/0011).
    const KIND: TaskKind;

    /// Encodes the spec.
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the type does not serialize as JSON.
    fn to_spec(&self) -> Result<Vec<u8>, BodyError> {
        serde_json::to_vec(self).map_err(|e| unwritable("task", &e))
    }

    /// Decodes a spec of [`Task::KIND`].
    ///
    /// # Errors
    ///
    /// [`BodyError`] if the bytes are not a spec of this type.
    fn from_spec(spec: &[u8]) -> Result<Self, BodyError> {
        serde_json::from_slice(spec).map_err(|e| unreadable("task", &e))
    }
}

/// An application's own state on a standard [`Entity`]: a name on a type that
/// derives serde's `Serialize` and `Deserialize`. Nodes that do not know the name
/// carry it untouched.
pub trait Component: Serialize + DeserializeOwned {
    /// The key of the component in the entity body. Names are a registry the
    /// applications of one mesh keep between them, like kind numbers.
    const NAME: &'static str;
}
