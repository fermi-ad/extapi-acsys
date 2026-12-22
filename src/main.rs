use std::process::ExitCode;

use clap::Parser;
use tracing::{error, info, subscriber};
use tracing_subscriber::{
    Registry, filter::EnvFilter, fmt::layer, layer::SubscriberExt,
};

mod config;
mod epics_archive;
mod faas_api;
mod g_rpc;
mod graphql;
mod health;
mod upstream_checks;

#[derive(Parser)]
#[command(about = "GraphQL API server")]
struct Args {
    /// Port the GraphQL web server listens on
    #[arg(short = 'p', long, default_value_t = 443)]
    port: u16,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();

    // Set up logging.
    let fmt_layer = layer()
        .with_target(false)
        .with_file(true)
        .with_line_number(true);
    // The following reads the log levels specified in the RUST_LOG environment variable. Allows us to configure logging
    // at both the application level and for specific crates/modules.
    let level_layer = EnvFilter::from_default_env();
    let subscriber = Registry::default().with(fmt_layer).with(level_layer);

    subscriber::set_global_default(subscriber)
        .expect("Unable to set global default subscriber");

    info!("acquiring configuration values");
    let global_config = match config::get_global_config() {
        Ok(config) => config,
        Err(err) => {
            error!(%err, "invalid configuration; refusing to start");
            return ExitCode::FAILURE;
        }
    };

    info!("starting");
    graphql::start_service(args.port, global_config).await;
    ExitCode::SUCCESS
}
