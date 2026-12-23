//! Configuration: shape, loading, environment overrides, validation, tuning.
//!
//! This file is the configuration module entry point. Every type is still reachable as
//! `crate::core::config::Thing`; the submodules below hold the definitions.

mod env;
mod load;
mod pipeline;
mod schema;
mod tuning;
mod validate;

pub(crate) use pipeline::compiled;
pub use pipeline::pipeline_options;
pub use schema::*;

#[cfg(test)]
mod test_support;
