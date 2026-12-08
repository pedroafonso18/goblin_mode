use std::{io, net::SocketAddr, num::NonZeroU32, path::PathBuf};

use axum::http::uri::Authority;
use clap::{Parser, Subcommand};

use crate::{control, experiment, proxy};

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
    #[command(about = "Delay requests before forwarding them to the upstream")]
    NetworkLatency {
        #[arg(long, help = "Control socket path printed by proxy serve")]
        socket: PathBuf,

        #[arg(long, value_parser = experiment::parse_milliseconds, help = "Delay per request, such as 250ms")]
        delay: NonZeroU32,

        #[arg(long, value_parser = experiment::parse_milliseconds, help = "Experiment duration, such as 30s")]
        duration: NonZeroU32,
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
                },
        } => control::run_network_latency(&socket, delay, duration).await,
    }
}
