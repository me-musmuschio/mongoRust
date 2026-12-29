mod aggregate;
mod auth;
mod bsonutil;
mod commands;
mod config;
mod expr;
mod server;
mod storage;
mod wire;

use config::Config;
use std::process;

#[tokio::main]
async fn main() {
    let config = Config::from_env_and_args();

    if !config.quiet {
        eprintln!("MongoRust v{}", env!("CARGO_PKG_VERSION"));
        eprintln!("  bind:      {}:{}", config.host, config.port);
        eprintln!("  data dir:  {}", config.data_dir.display());
        eprintln!("  pid:       {}", process::id());
    }
    if !config.quiet {
        eprintln!();
        eprintln!("This server is MongoDB-wire-protocol compatible (no GUI).");
        eprintln!("It is built with a non-AVX baseline target for older CPUs.");
        eprintln!("It does NOT touch any existing MongoDB installation or data.");
        eprintln!();
    }

    if let Err(err) = server::run(config).await {
        eprintln!("fatal: {err}");
        process::exit(1);
    }
}
