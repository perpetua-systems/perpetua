//! Talks to the server over real TCP connections.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use perpetua::resp::Value;
use tokio::net::TcpListener;

/// Long enough for a slow machine; only failing tests wait for it.
const TIMEOUT: Duration = Duration::from_secs(20);

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

/// Starts a server on a free port. It runs until the test process exits.
fn start() -> SocketAddr {
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        // One thread, so that a connection that blocks it blocks all others.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            sender.send(listener.local_addr().unwrap()).unwrap();
            perpetua::server::serve(listener).await;
        });
    });
    receiver.recv().unwrap()
}

struct Client(TcpStream);

impl Client {
    fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        stream.set_nodelay(true).unwrap();
        Client(stream)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).unwrap();
    }

    #[track_caller]
    fn expect(&mut self, expected: &[u8]) {
        let mut reply = vec![0; expected.len()];
        self.0.read_exact(&mut reply).unwrap();
        // Not `assert_eq!`, which would print megabytes for large values.
        assert!(
            reply == expected,
            "got {:.300}, expected {:.300}",
            reply.escape_ascii().to_string(),
            expected.escape_ascii().to_string()
        );
    }

    /// Expects `expected` and then the end of the stream.
    #[track_caller]
    fn expect_last(&mut self, expected: &[u8]) {
        self.expect(expected);
        assert_eq!(self.0.read(&mut [0]).unwrap(), 0, "still open");
    }

    #[track_caller]
    fn check(&mut self, parts: &[&[u8]], expected: &[u8]) {
        self.send(&request(parts));
        self.expect(expected);
    }
}

fn bulk(bytes: &[u8]) -> Vec<u8> {
    Value::BulkString(bytes.to_vec().into()).to_bytes()
}

fn request(parts: &[&[u8]]) -> Vec<u8> {
    let parts = parts
        .iter()
        .map(|part| Value::BulkString(part.to_vec().into()));
    Value::Array(parts.collect()).to_bytes()
}

#[test]
fn ping_and_echo() {
    let mut client = Client::connect(start());
    let binary: Vec<u8> = (0..=255).chain(*b"\r\n$1\r\n").collect();
    client.check(&[b"PING"], b"+PONG\r\n");
    client.check(&[b"pInG"], b"+PONG\r\n");
    client.check(&[b"ping", b"hello"], b"$5\r\nhello\r\n");
    client.check(&[b"PING", &binary], &bulk(&binary));
    client.check(&[b"ECHO", b"hello"], b"$5\r\nhello\r\n");
    client.check(&[b"Echo", b""], b"$0\r\n\r\n");
    client.check(&[b"echo", &binary], &bulk(&binary));
}

#[test]
fn command_errors_keep_the_connection_open() {
    let mut client = Client::connect(start());
    let ping = b"-ERR wrong number of arguments for 'ping' command\r\n";
    let echo = b"-ERR wrong number of arguments for 'echo' command\r\n";
    client.check(&[b"PING", b"a", b"b"], ping);
    client.check(&[b"ECHO"], echo);
    client.check(&[b"ECHO", b"a", b"b"], echo);
    client.check(
        &[b"foo", b"a", b"b"],
        b"-ERR unknown command 'foo', with args beginning with: 'a' 'b' \r\n",
    );
    // Line breaks must not split the error into two replies.
    client.check(
        &[b"x\r\n+OK"],
        b"-ERR unknown command 'x  +OK', with args beginning with: \r\n",
    );
    client.check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn empty_and_null_arrays_are_ignored() {
    let mut client = Client::connect(start());
    client.send(b"*0\r\n*-1\r\n");
    client.send(PING);
    client.expect(b"+PONG\r\n");
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let mut client = Client::connect(start());
    let mut requests = Vec::new();
    let mut replies = Vec::new();
    for i in 0..5_000 {
        let text = i.to_string();
        requests.extend(request(&[b"ECHO", text.as_bytes()]));
        replies.extend(bulk(text.as_bytes()));
    }
    client.send(&requests);
    client.expect(&replies);
}

#[test]
fn a_complete_request_is_answered_before_the_next_one_is() {
    let mut client = Client::connect(start());
    client.send(&[PING, &PING[..7]].concat());
    client.expect(b"+PONG\r\n");
    client.send(&PING[7..]);
    client.expect(b"+PONG\r\n");
}

#[test]
fn byte_by_byte_requests() {
    let mut client = Client::connect(start());
    for byte in [&request(&[b"ECHO", b"a\r\nb"]), PING].concat() {
        client.send(&[byte]);
        thread::sleep(Duration::from_millis(1));
    }
    client.expect(b"$4\r\na\r\nb\r\n+PONG\r\n");
}

#[test]
fn stalled_clients_do_not_block_others() {
    let address = start();
    let _idle = Client::connect(address);
    let mut stalled = Client::connect(address);
    stalled.send(b"*2\r\n$4\r\nECHO\r\n$5\r\nhe");

    let mut clients: Vec<_> = (0..20).map(|_| Client::connect(address)).collect();
    for round in 0..3 {
        for (i, client) in clients.iter_mut().enumerate() {
            client.send(&request(&[b"ECHO", format!("{round} {i}").as_bytes()]));
        }
        for (i, client) in clients.iter_mut().enumerate().rev() {
            client.expect(&bulk(format!("{round} {i}").as_bytes()));
        }
    }

    stalled.send(b"llo\r\n");
    stalled.expect(b"$5\r\nhello\r\n");
}

#[test]
fn a_client_that_does_not_read_replies_does_not_block_others() {
    let address = start();
    let mut stuck = Client::connect(address);
    // Far more than the socket buffers hold, so replies are left waiting.
    stuck.send(&request(&[b"ECHO", &[b'x'; 100_000]]).repeat(300));
    Client::connect(address).check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn a_large_pipeline_can_be_sent_before_reading_any_reply() {
    let mut client = Client::connect(start());
    // 60 MB in each direction, which socket buffers alone cannot hold.
    let value = |i: usize| format!("{i:010}").repeat(10_000).into_bytes();
    for i in 0..600 {
        client.send(&request(&[b"ECHO", &value(i)]));
    }
    for i in 0..600 {
        client.expect(&bulk(&value(i)));
    }
    client.check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn a_protocol_error_after_a_large_pipeline_is_the_last_reply() {
    let mut client = Client::connect(start());
    let value = [b'x'; 100_000];
    client.send(&request(&[b"ECHO", &value]).repeat(300));
    // The client keeps sending after the error, still without reading.
    client.send(&vec![b'!'; 30_000_000]);
    for _ in 0..300 {
        client.expect(&bulk(&value));
    }
    client.expect_last(b"-ERR Protocol error: expected '*', got '!'\r\n");
}

#[test]
fn disconnects_do_not_affect_others() {
    let address = start();
    let mut other = Client::connect(address);
    for end in 0..PING.len() {
        Client::connect(address).send(&PING[..end]);
    }
    // Disconnecting with unread replies resets the connection.
    Client::connect(address).send(&PING.repeat(1_000));
    other.check(&[b"PING"], b"+PONG\r\n");
    Client::connect(address).check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn requests_sent_before_a_half_close_are_answered() {
    let mut client = Client::connect(start());
    client.send(&PING.repeat(2));
    client.0.shutdown(Shutdown::Write).unwrap();
    client.expect_last(b"+PONG\r\n+PONG\r\n");
}

#[test]
fn protocol_errors_close_the_connection() {
    let address = start();
    let mut other = Client::connect(address);
    // None of these are complete: errors must not wait for more input.
    let cases: &[(&[u8], &str)] = &[
        (b"PING", "expected '*', got 'P'"),
        (b"$", "expected '*', got '$'"),
        (b"*x", "invalid multibulk length"),
        (b"*1\r\n:", "expected '$', got ':'"),
        (b"*1\r\n*", "expected '$', got '*'"),
        (b"*1\r\n$-", "invalid bulk length"),
        (b"*1\r\n$1\r\nab", "expected CRLF"),
        // One more than the limit, without any of the data.
        (b"*2\r\n$4\r\nECHO\r\n$536870913\r\n", "invalid bulk length"),
    ];
    for (input, message) in cases {
        let mut client = Client::connect(address);
        // Earlier requests are still answered.
        client.send(&[PING, input].concat());
        client.expect_last(format!("+PONG\r\n-ERR Protocol error: {message}\r\n").as_bytes());
    }
    other.check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn a_protocol_error_reaches_a_client_that_is_still_sending() {
    let mut client = Client::connect(start());
    client.send(b"*2\r\n$4\r\nECHO\r\n$536870913\r\n");
    client.send(&vec![b'x'; 8 * 1024 * 1024]);
    client.expect_last(b"-ERR Protocol error: invalid bulk length\r\n");
}

#[test]
fn the_largest_length_is_accepted() {
    let mut client = Client::connect(start());
    client.send(b"*2\r\n$4\r\nECHO\r\n$536870912\r\nabc");
    client
        .0
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let error = client.0.read(&mut [0]).unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "{error}"
    );
}

#[test]
fn large_values_round_trip() {
    let mut client = Client::connect(start());
    let value: Vec<u8> = (0..8 * 1024 * 1024u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    client.check(&[b"ECHO", &value], &bulk(&value));
    client.check(&[b"PING"], b"+PONG\r\n");
}

#[test]
fn stored_binary_data_round_trips() {
    let mut client = Client::connect(start());
    let binary: Vec<u8> = (0..=255).chain(*b"\r\n$1\r\n").collect();
    client.check(&[b"GET", &binary], b"$-1\r\n");
    client.check(&[b"SET", &binary, &binary], b"+OK\r\n");
    client.check(&[b"GET", &binary], &bulk(&binary));
    client.check(&[b"SET", b"", b""], b"+OK\r\n");
    client.check(&[b"GET", b""], b"$0\r\n\r\n");
    client.check(&[b"EXISTS", b"", &binary, b""], b":3\r\n");
    client.check(&[b"DEL", b"", &binary, b""], b":2\r\n");

    let large = binary.repeat(32 * 1024);
    client.check(&[b"SET", b"large", &large], b"+OK\r\n");
    client.check(&[b"GET", b"large"], &bulk(&large));
    client.check(&[b"GET", b"large"], &bulk(&large));
}

#[test]
fn connections_share_one_store() {
    let address = start();
    let mut first = Client::connect(address);
    let mut second = Client::connect(address);
    first.check(&[b"SET", b"key", b"value"], b"+OK\r\n");
    second.check(&[b"GET", b"key"], b"$5\r\nvalue\r\n");
    second.check(&[b"DEL", b"key"], b":1\r\n");
    first.check(&[b"GET", b"key"], b"$-1\r\n");

    // Values outlive the connection that set them.
    first.check(&[b"SET", b"key", b"again"], b"+OK\r\n");
    drop(first);
    second.check(&[b"GET", b"key"], b"$5\r\nagain\r\n");

    // Another server has its own store.
    Client::connect(start()).check(&[b"EXISTS", b"key"], b":0\r\n");
}

#[test]
fn keys_expire_as_time_passes() {
    let mut client = Client::connect(start());
    client.check(&[b"SET", b"long", b"1", b"EX", b"100000"], b"+OK\r\n");
    client.check(&[b"SET", b"short", b"1", b"PX", b"1"], b"+OK\r\n");
    let start = Instant::now();
    // Both replies have the same length.
    client.send(&request(&[b"EXISTS", b"short"]));
    let mut reply = [0; 4];
    client.0.read_exact(&mut reply).unwrap();
    while &reply != b":0\r\n" {
        assert!(start.elapsed() < TIMEOUT, "the key did not expire");
        thread::sleep(Duration::from_millis(1));
        client.send(&request(&[b"EXISTS", b"short"]));
        client.0.read_exact(&mut reply).unwrap();
    }
    client.check(&[b"TTL", b"short"], b":-2\r\n");
    client.check(&[b"PERSIST", b"long"], b":1\r\n");
    client.check(&[b"TTL", b"long"], b":-1\r\n");
}
