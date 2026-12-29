//! CoAgent: embeddable real-time coordination for humans + AI agents.
pub mod adapters;
pub mod crdt;
pub mod engine;
pub mod protocol;
pub mod room;
pub mod server;
pub mod store;
#[cfg(feature = "postgres")]
pub mod postgres;

pub use engine::CoordinationEngine;
