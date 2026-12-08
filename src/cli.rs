use std::{io, net::SocketAddr};

use axum::http::uri::Authority;
use clap::{Parser, Subcommand};

use crate::proxy;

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
    },
}

pub async fn run() -> io::Result<()> {
    match Cli::parse().command {
        Command::Proxy {
            command: ProxyCommand::Serve { target, listen },
        } => proxy::serve(target, listen).await,
    }
}
