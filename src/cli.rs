use std::{io, net::SocketAddr, num::NonZeroU32, path::PathBuf};

use axum::http::uri::Authority;
use clap::{Parser, Subcommand};

use crate::{
    control, experiment,
    limits::{MAX_DELAY, MAX_EXPERIMENT_DURATION, MAX_IN_FLIGHT_REQUESTS, UPSTREAM_TIMEOUT},
    proxy,
};

#[derive(Parser)]
#[command(version, about = "Run temporary faults against local workloads")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "Manage the HTTP proxy")]
    Proxy {
        #[command(subcommand)]
        command: ProxyCommand,
    },
    #[command(about = "Run a fault experiment")]
    Run {
        #[command(subcommand)]
        command: Fault,
    },
}

#[derive(Subcommand)]
enum ProxyCommand {
    #[command(about = "Forward HTTP requests to a fixed upstream")]
    Serve {
        #[arg(
            long,
            value_name = "ORIGIN",
            value_parser = proxy::parse_http_origin,
            help = "HTTP upstream origin, such as http://127.0.0.1:8080"
        )]
        target: Authority,

        #[arg(long, default_value = "127.0.0.1:8081", help = "Proxy listen address")]
        listen: SocketAddr,

        #[arg(long, help = "Control socket path in a private directory")]
        socket: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum Fault {
    #[command(about = "Delay requests before forwarding them to the upstream", after_help = latency_limits_help())]
    NetworkLatency {
        #[arg(long, help = "Control socket path printed by proxy serve")]
        socket: PathBuf,

        #[arg(long, value_parser = experiment::parse_milliseconds, help = "Delay per request, such as 250ms")]
        delay: NonZeroU32,

        #[arg(long, value_parser = experiment::parse_milliseconds, help = "Experiment duration, such as 30s")]
        duration: NonZeroU32,

        #[arg(
            long,
            help = "Show the upstream, settings, and limits without starting an experiment"
        )]
        dry_run: bool,
    },
}

pub async fn run() -> io::Result<()> {
    match Cli::parse().command {
        Command::Proxy {
            command:
                ProxyCommand::Serve {
                    target,
                    listen,
                    socket,
                },
        } => proxy::serve(target, listen, socket).await,
        Command::Run {
            command:
                Fault::NetworkLatency {
                    socket,
                    delay,
                    duration,
                    dry_run,
                },
        } => {
            if dry_run {
                let preview = control::preview_network_latency(&socket, delay, duration).await?;
                println!("Upstream: {}", preview.target);
                println!(
                    "Delay: {} ms (maximum {} s)",
                    preview.delay_ms, preview.max_delay_seconds
                );
                println!(
                    "Duration: {} ms (maximum {} s)",
                    preview.duration_ms, preview.max_duration_seconds
                );
                println!(
                    "Concurrent request limit: {}",
                    preview.max_in_flight_requests
                );
                println!("Upstream timeout: {} s", preview.upstream_timeout_seconds);
                return Ok(());
            }
            control::run_network_latency(&socket, delay, duration).await
        }
    }
}

fn latency_limits_help() -> String {
    format!(
        "Safety limits: up to {} s of delay, {} s per experiment, {} concurrent requests, and a {} s upstream timeout.",
        MAX_DELAY.as_secs(),
        MAX_EXPERIMENT_DURATION.as_secs(),
        MAX_IN_FLIGHT_REQUESTS,
        UPSTREAM_TIMEOUT.as_secs(),
    )
}
