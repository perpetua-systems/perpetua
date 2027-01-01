use std::net::Ipv4Addr;
use std::process::ExitCode;

use tokio::net::TcpListener;

/// Loopback only, because there is no authentication.
const ADDRESS: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 6379);

#[tokio::main]
async fn main() -> ExitCode {
    let (ip, port) = ADDRESS;
    let listener = match TcpListener::bind(ADDRESS).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("perpetua: cannot listen on {ip}:{port}: {error}");
            return ExitCode::FAILURE;
        }
    };
    println!(
        "perpetua {} listening on {ip}:{port}",
        env!("CARGO_PKG_VERSION")
    );
    perpetua::server::serve(listener).await
}
