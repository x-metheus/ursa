//! The Ursa Agent and its device-facing Voice Server.

pub mod agent;
pub mod config;
mod durable;
pub mod providers;
pub mod voice_server;

#[cfg(test)]
extern crate self as server;
#[cfg(test)]
mod agent_only;
