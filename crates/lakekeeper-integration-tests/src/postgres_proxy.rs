//! A TCP proxy between Lakekeeper and Postgres that breaks the first transaction carrying
//! [`MARKER_VALUE`], so a test can lose the reply to a `COMMIT` that Postgres executed.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use sqlx::{
    PgPool,
    postgres::{PgPoolOptions, PgSslMode},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

/// How long the proxied pool may take to connect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// `COMMIT` and `ROLLBACK` as simple-query messages, which is how sqlx sends them.
const COMMIT: &[u8] = b"Q\0\0\0\x0bCOMMIT\0";
const ROLLBACK: &[u8] = b"Q\0\0\0\x0dROLLBACK\0";
/// `CommandComplete` for `COMMIT`, then `ReadyForQuery` outside a transaction: the reply
/// [`Fault::DropCommitReply`] keeps from the client.
pub const COMMITTED: &[u8] = b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I";
const READY_FOR_QUERY_IDLE: &[u8] = b"Z\0\0\0\x05I";

/// Property whose value marks the transaction the proxy breaks.
pub const MARKER_KEY: &str = "test.commit-reply";
pub const MARKER_VALUE: &str = "dropped-6f0d1c9a";

type ReplySender = Arc<Mutex<Option<oneshot::Sender<Vec<u8>>>>>;

/// How the proxy breaks the first transaction that sends [`MARKER_VALUE`].
#[derive(Clone, Copy)]
pub enum Fault {
    /// Forward its `COMMIT`, keep Postgres' reply from the client and close the connection.
    DropCommitReply,
    /// Close the connection without forwarding the bytes that carry the marker.
    CloseAtMarker,
}

/// A pool on the database of `pool` whose connections pass through a proxy that applies
/// `fault` once. The receiver gets the bytes of Postgres' reply that the proxy kept from the
/// client.
///
/// # Panics
/// If the proxy cannot listen, or the pool does not connect within 30 seconds.
pub async fn proxied_pool(pool: &PgPool, fault: Fault) -> (PgPool, oneshot::Receiver<Vec<u8>>) {
    let options = pool.connect_options();
    let upstream = format!("{}:{}", options.get_host(), options.get_port());
    let (port, reply_rx) = start_proxy(upstream, fault).await;
    let proxied_pool = tokio::time::timeout(
        CONNECT_TIMEOUT,
        PgPoolOptions::new().max_connections(10).connect_with(
            (*options)
                .clone()
                .host("127.0.0.1")
                .port(port)
                // Plain text, so the proxy can read the protocol.
                .ssl_mode(PgSslMode::Disable),
        ),
    )
    .await
    .expect("timed out")
    .unwrap();
    (proxied_pool, reply_rx)
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// Starts a TCP proxy to `upstream` on an OS-assigned port that applies `fault` once. The
/// receiver gets the bytes of Postgres' reply that the proxy kept from the client.
async fn start_proxy(upstream: String, fault: Fault) -> (u16, oneshot::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (reply_tx, reply_rx) = oneshot::channel();
    let reply_tx: ReplySender = Arc::new(Mutex::new(Some(reply_tx)));
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let Ok(server) = TcpStream::connect(&upstream).await else {
                continue;
            };
            tokio::spawn(relay(client, server, fault, reply_tx.clone()));
        }
    });
    (port, reply_rx)
}

async fn relay(client: TcpStream, server: TcpStream, fault: Fault, reply_tx: ReplySender) {
    let (mut client_rx, mut client_tx) = client.into_split();
    let (mut server_rx, mut server_tx) = server.into_split();
    let (drop_reply_tx, mut drop_reply_rx) = oneshot::channel::<oneshot::Sender<Vec<u8>>>();

    let to_client = tokio::spawn(async move {
        let mut buf = vec![0; 65536];
        loop {
            let n = match server_rx.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            // Set before `COMMIT` is forwarded, so it is visible when its reply arrives.
            if let Ok(reply_tx) = drop_reply_rx.try_recv() {
                let mut reply = buf[..n].to_vec();
                while !reply.ends_with(READY_FOR_QUERY_IDLE) {
                    match server_rx.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => reply.extend_from_slice(&buf[..n]),
                    }
                }
                let _ = reply_tx.send(reply);
                // Dropping `client_tx` closes the client's side of the connection.
                return;
            }
            if client_tx.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    });

    // Bytes sent in the current transaction; a message split across reads is still found.
    let mut sent = Vec::new();
    let mut marked = false;
    let mut buf = vec![0; 65536];
    loop {
        let n = match client_rx.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        sent.extend_from_slice(&buf[..n]);
        marked |= contains(&sent, MARKER_VALUE.as_bytes());
        let commit = contains(&sent, COMMIT);
        let fire = match fault {
            Fault::DropCommitReply => marked && commit,
            Fault::CloseAtMarker => marked,
        };
        let armed = fire.then(|| reply_tx.lock().unwrap().take()).flatten();
        if let Some(reply_tx) = armed {
            match fault {
                Fault::DropCommitReply => {
                    let _ = drop_reply_tx.send(reply_tx);
                    let _ = server_tx.write_all(&buf[..n]).await;
                }
                Fault::CloseAtMarker => {
                    let _ = reply_tx.send(Vec::new());
                }
            }
            break;
        }
        if commit || contains(&sent, ROLLBACK) {
            sent.clear();
            marked = false;
        }
        if server_tx.write_all(&buf[..n]).await.is_err() {
            break;
        }
    }
    // Postgres ends the session, so `to_client` sees EOF and closes the client's side.
    drop(server_tx);
    let _ = to_client.await;
}
