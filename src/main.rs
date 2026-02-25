// main.rs

use clap::Parser;
use tokio::net::{TcpListener, TcpStream};
use tokio_native_tls::TlsConnector;
use native_tls::TlsConnector as NativeTlsConnector;
use tokio_util::codec::Framed;
use anyhow::Result;
use futures::{SinkExt, StreamExt};
use imap_codec::command::Command; // explicitly
use imap_codec::response::Response;

mod codec;
use codec::ImapTokioCodec;

#[derive(Parser, Debug)]
#[command(author, version, about = "IMAP Proxy with TLS/plain upstream")]
struct Args {
    #[arg(short, long, default_value = "127.0.0.1:1143")]
    proxy_addr: String,

    #[arg(short, long, default_value = "imap.gmail.com:993")]
    upstream_addr: String,

    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    tls: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();

    let listener = TcpListener::bind(&args.proxy_addr).await?;
    println!("Listening on {}", &args.proxy_addr);

    loop {
        let (client_stream, client_addr) = listener.accept().await?;
        println!("New connection from {}", client_addr);
        let upstream_addr = args.upstream_addr.clone();
        let use_tls = args.tls;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(client_stream, &upstream_addr, use_tls).await {
                eprintln!("Connection error: {:?}", e);
            }
        });
    }
}

async fn handle_connection(client_stream: TcpStream, upstream_addr: &str, use_tls: bool) -> Result<()> {
    let upstream_tcp = TcpStream::connect(upstream_addr).await?;

    let upstream_stream = if use_tls {
        let connector = TlsConnector::from(NativeTlsConnector::new()?);
        let domain = upstream_addr.split(':').next().unwrap();
        let tls_stream = connector.connect(domain, upstream_tcp).await?;
        println!("Connected to upstream {} with TLS", upstream_addr);
        tls_stream
    } else {
        println!("Connected to upstream {} in plaintext", upstream_addr);
        upstream_tcp
    };

    let mut client_framed = Framed::new(client_stream, ImapTokioCodec::new());
    let mut upstream_framed = Framed::new(upstream_stream, ImapTokioCodec::new());

    loop {
        tokio::select! {
            Some(client_msg) = client_framed.next() => {
                let client_msg = client_msg?;
                println!("From client: {:?}", client_msg);

                if let Some(cmd) = client_msg.as_command() {
                    match cmd {
                        Command::List { .. } |
                        Command::Fetch { .. } |
                        Command::Search { .. } => {
                            println!("Intercepting {:?}", cmd.command_name());

                            // TODO: Lookup in cache.
                            // If in cache:
                            //    client_framed.send(cached_response).await?;
                            //    continue;
                            // Else:
                            //    forward below.
                        },
                        _ => {}
                    }
                }

                upstream_framed.send(client_msg).await?;
            },
            Some(upstream_msg) = upstream_framed.next() => {
                let upstream_msg = upstream_msg?;
                println!("From upstream: {:?}", upstream_msg);

                // TODO: Cache relevant FETCH, LIST, SEARCH responses here if needed.

                client_framed.send(upstream_msg).await?;
            },
            else => {
                println!("Connection closed.");
                break;
            }
        }
    }
    Ok(())
}


