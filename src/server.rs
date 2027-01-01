//! The TCP server: accepts connections and moves bytes. What commands do is
//! decided in `command`.

use std::io::{self, Write};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time;

use crate::command;
use crate::request::RequestReader;
use crate::resp::Value;

/// The size of each connection's read buffer. It never grows, because the
/// request reader takes everything out of it after each read.
const READ_BUFFER: usize = 16 * 1024;

/// Replies are sent once this many bytes are waiting, even if more requests
/// have already been received. A reply buffer larger than this is not kept.
const REPLY_BUFFER: usize = 64 * 1024;

/// How long to wait before accepting again after a failure, such as running out
/// of file descriptors, which would otherwise repeat immediately.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// How long to keep discarding input after a protocol error.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Serves clients that connect to `listener`, each in its own task, forever.
pub async fn serve(listener: TcpListener) -> ! {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                tokio::spawn(async move {
                    // An error here means that this client is gone, which
                    // concerns nobody else.
                    let _ = handle_connection(stream).await;
                });
            }
            Err(error) => {
                // Not `eprintln!`, which panics if stderr is closed.
                let _ = writeln!(io::stderr(), "perpetua: cannot accept: {error}");
                time::sleep(ACCEPT_RETRY_DELAY).await;
            }
        }
    }
}

/// Answers requests until the client disconnects or breaks the protocol.
///
/// Nothing is read while replies are being sent, so a client that does not
/// read its replies cannot make them pile up in memory.
async fn handle_connection(mut stream: TcpStream) -> io::Result<()> {
    // Replies are already batched, so delaying them further only adds latency.
    stream.set_nodelay(true)?;
    let mut buffer = vec![0; READ_BUFFER];
    let mut reader = RequestReader::default();
    let mut replies = Vec::new();
    loop {
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Ok(());
        }
        let mut input = &buffer[..count];
        loop {
            match reader.read(&mut input) {
                Ok(Some(request)) => {
                    command::execute(request).encode(&mut replies);
                    if replies.len() >= REPLY_BUFFER {
                        send(&mut stream, &mut replies).await?;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    let message = format!("ERR Protocol error: {error}");
                    Value::Error(message.into_bytes()).encode(&mut replies);
                    send(&mut stream, &mut replies).await?;
                    return close(stream, &mut buffer).await;
                }
            }
        }
        send(&mut stream, &mut replies).await?;
    }
}

/// Sends and clears `replies`, and releases its memory if it has grown large.
async fn send(stream: &mut TcpStream, replies: &mut Vec<u8>) -> io::Result<()> {
    stream.write_all(replies).await?;
    replies.clear();
    replies.shrink_to(REPLY_BUFFER);
    Ok(())
}

/// Closes a connection on which the client may still be sending.
///
/// Closing a socket that has unread input resets the connection, which can
/// destroy the last reply before the client reads it. So this ends only the
/// sending side at first, and discards input until the client closes too or
/// [`CLOSE_TIMEOUT`] passes.
async fn close(mut stream: TcpStream, buffer: &mut [u8]) -> io::Result<()> {
    stream.shutdown().await?;
    let discard = async {
        while stream.read(buffer).await? > 0 {}
        io::Result::Ok(())
    };
    time::timeout(CLOSE_TIMEOUT, discard)
        .await
        .unwrap_or(Ok(()))
}
