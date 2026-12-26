//! TOML config for `slb`
use std::fs;

use anyhow::Context;
use serde::Deserialize;

/// `slb` config struct
#[derive(Debug, Deserialize)]
pub struct Config {
    /// Port that `slb` listens to
    pub port: u16,

    /// Endpoint used to check the health of `slb` itself
    pub health_endpoint: String,

    /// Backends `slb` will forward requests to
    pub backends: Vec<BackendConfig>,
}

/// Representation of a single backend
#[derive(Debug, Deserialize)]
pub struct BackendConfig {
    /// Backend URL
    pub url: String,

    /// Backend's health check endpoint
    pub health_endpoint: String,
}

/// Parses the config in the given file path
///
/// # Errors
///
/// - File read errors
/// - Config parse errors
pub fn read_config(file_path: &str) -> anyhow::Result<Config> {
    let config_str = fs::read_to_string(file_path)?;
    toml::from_str(&config_str).context("config parse error")
}
