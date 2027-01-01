//! Runs the real binary, which needs port 6379 to be free.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// Kills the process even if the test panics.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One test, because both parts need the same port.
#[test]
fn serves_on_port_6379_and_fails_if_it_is_taken() {
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_perpetua"))
            .stdout(Stdio::piped())
            .spawn()
            .expect("failed to run the perpetua binary"),
    );
    let mut stdout = BufReader::new(server.0.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    assert_eq!(
        line,
        format!(
            "perpetua {} listening on 127.0.0.1:6379\n",
            env!("CARGO_PKG_VERSION")
        ),
        "the server did not start; is port 6379 in use?"
    );

    let mut client = TcpStream::connect("127.0.0.1:6379").unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let mut reply = [0; 7];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"+PONG\r\n");

    let second = Command::new(env!("CARGO_BIN_EXE_perpetua"))
        .output()
        .expect("failed to run the perpetua binary");
    assert!(!second.status.success());
    assert!(second.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.starts_with("perpetua: cannot listen on 127.0.0.1:6379: "),
        "{stderr}"
    );
}
