#![allow(clippy::all, clippy::pedantic, missing_debug_implementations)]

#[path = "gen/mod.rs"]
mod generated;

pub use generated::wsproto::transport::v1::*;
