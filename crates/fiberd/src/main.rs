use std::{env, net::SocketAddr};

use anyhow::{Context, Result, ensure};
use fiberd::HttpService;
use tokio::net::TcpListener;

const USAGE: &str = "Usage: fiberd <master.sqlite> [listen-address]";

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = env::args_os().skip(1);
    let database = arguments.next().context(USAGE)?;
    let address: SocketAddr = arguments
        .next()
        .map(|address| {
            address
                .to_str()
                .context("Listen address must be text")?
                .parse()
                .context("Invalid listen address")
        })
        .transpose()?
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 3000)));
    ensure!(arguments.next().is_none(), "{USAGE}");

    let service = HttpService::load(database).await?;
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not listen on {address}"))?;
    eprintln!("fiberd listening on http://{}", listener.local_addr()?);
    service
        .serve(listener, async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Could not listen for shutdown: {error}");
            }
        })
        .await?;
    Ok(())
}
