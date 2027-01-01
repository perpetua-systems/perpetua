//! The TCP server: accepts connections and moves bytes. What commands do is
//! decided in `command`.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time;

use crate::command;
use crate::request::{RequestError, RequestReader};
use crate::resp::Value;
use crate::store::Store;

/// The size of each connection's read buffer. It never grows, because the
/// request reader takes everything out of it after each read.
const READ_BUFFER: usize = 16 * 1024;

/// Waiting replies are kept in chunks. A chunk that has reached this size gets
/// no further replies, so that memory is released as chunks are sent.
const OUTPUT_CHUNK: usize = 64 * 1024;

/// How long to wait before accepting again after a failure, such as running out
/// of file descriptors, which would otherwise repeat immediately.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// How long to keep discarding input after a protocol error.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Serves clients that connect to `listener`, each in its own task, forever.
/// They share one store, which is empty at first.
pub async fn serve(listener: TcpListener) -> ! {
    let store = Arc::new(Store::default());
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    // An error here means that this client is gone, which
                    // concerns nobody else.
                    let _ = handle_connection(stream, &store).await;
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
/// Requests are read even while replies are waiting to be sent, because many
/// clients send a whole pipeline before they read the first reply. As in Redis,
/// there is no limit on the waiting replies: any limit would leave such a client
/// and the server waiting for each other.
async fn handle_connection(mut stream: TcpStream, store: &Store) -> io::Result<()> {
    // Replies are already batched, so delaying them further only adds latency.
    stream.set_nodelay(true)?;
    let (mut receiver, mut sender) = stream.split();
    let mut buffer = vec![0; READ_BUFFER];
    let mut reader = RequestReader::default();
    let mut output = Output::default();
    // Whether the client may still send something.
    let mut open = true;
    // Whether the client has broken the protocol. Its input is then discarded.
    let mut failed = false;
    while !output.is_empty() || (open && !failed) {
        tokio::select! {
            // Sending comes first, so that replies only pile up when the client
            // does not take them.
            biased;
            result = sender.write(output.front()), if !output.is_empty() => {
                match result? {
                    0 => return Err(io::ErrorKind::WriteZero.into()),
                    count => output.advance(count),
                }
            }
            result = receiver.read(&mut buffer), if open => {
                let count = result?;
                open = count > 0;
                if !failed {
                    failed = answer(&mut reader, &buffer[..count], store, &mut output).is_err();
                }
            }
        }
    }
    if open {
        close(stream, &mut buffer).await
    } else {
        Ok(())
    }
}

/// Runs the requests that `input` completes and adds their replies to `output`.
/// A protocol error is added as the last reply and then returned.
fn answer(
    reader: &mut RequestReader,
    mut input: &[u8],
    store: &Store,
    output: &mut Output,
) -> Result<(), RequestError> {
    loop {
        match reader.read(&mut input) {
            Ok(Some(request)) => output.push(&command::execute(request, store)),
            Ok(None) => return Ok(()),
            Err(error) => {
                let message = format!("ERR Protocol error: {error}");
                output.push(&Value::Error(message.into_bytes()));
                return Err(error);
            }
        }
    }
}

/// Encoded replies that are waiting to be sent.
#[derive(Default)]
struct Output {
    /// None of these are empty.
    chunks: VecDeque<Vec<u8>>,
    /// How much of the first chunk has been sent, which is never all of it.
    sent: usize,
}

impl Output {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    fn push(&mut self, reply: &Value) {
        match self.chunks.back_mut() {
            Some(chunk) if chunk.len() < OUTPUT_CHUNK => reply.encode(chunk),
            _ => {
                let mut chunk = Vec::new();
                reply.encode(&mut chunk);
                self.chunks.push_back(chunk);
            }
        }
    }

    /// The bytes to send next. Empty only if nothing is waiting.
    fn front(&self) -> &[u8] {
        self.chunks.front().map_or(&[], |chunk| &chunk[self.sent..])
    }

    /// Removes the first `count` bytes of [`Self::front`], which were sent.
    fn advance(&mut self, count: usize) {
        self.sent += count;
        if self.front().is_empty() {
            self.chunks.pop_front();
            self.sent = 0;
        }
    }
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
