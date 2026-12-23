//! The pure half of execd's simulator (`crates/execd/docs/SIMULATION.md`): what a run plans to do
//! ([`plan`]), what happened ([`history`]), and whether that kept execd's promises ([`oracle`],
//! `crates/execd/docs/PROMISES.md`). No I/O, no async, and nothing of execd: a promise that needed
//! execd's internals would be a wrong promise.

pub mod coverage;
pub mod files;
pub mod generate;
pub mod history;
pub mod ops;
pub mod oracle;
pub mod plan;
pub mod readers;
mod register;
mod scaffold;
pub mod shrink;
pub mod sweep;
mod wellformed;

pub use wellformed::MAX_FAULTS;

/// The version of the JSON form of [`plan::Plan`] and [`history::History`]. A file of another
/// version is refused, never read as this one.
pub const VERSION: u32 = 1;

/// Why a plan or a history could not be read.
#[derive(Debug)]
pub enum LoadError {
    Json(serde_json::Error),
    Version(u32),
    /// A plan whose step waits for one that is not before it, or faults one that is no earlier call,
    /// or two steps of one id.
    Order(u32),
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json(e) => write!(f, "not readable: {e}"),
            Self::Version(v) => write!(f, "version {v}, not {VERSION}"),
            Self::Order(step) => write!(f, "step {step} does not follow the steps it waits for"),
        }
    }
}

impl std::error::Error for LoadError {}

impl From<serde_json::Error> for LoadError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

/// Read `json` as a `T` of this [`VERSION`].
fn load<T: serde::de::DeserializeOwned>(json: &str) -> Result<T, LoadError> {
    #[derive(serde::Deserialize)]
    struct Versioned {
        version: u32,
    }
    let Versioned { version } = serde_json::from_str(json)?;
    if version != VERSION {
        return Err(LoadError::Version(version));
    }
    Ok(serde_json::from_str(json)?)
}
