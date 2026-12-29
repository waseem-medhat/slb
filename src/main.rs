//! Main entry point for `slb`

use anyhow::Context;

use slb::{config, health::start_monitoring_health, server::Server, state::State};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(config_path) = std::env::args().nth(1) else {
        eprintln!("config path not provided");
        std::process::exit(1);
    };
    let config = config::read_config(&config_path).context("couldn't read config")?;
    let state = State::new(&config);
    let server = Server::new(config.port, state)
        .await
        .context("couldn't create server")?;

    start_monitoring_health(server.state.clone());

    println!("LB listening on port {}", config.port);
    server.serve().await;
    Ok(())
}
