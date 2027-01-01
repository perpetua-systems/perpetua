//! The commands. Nothing here knows about connections.

use std::vec;

use crate::request::Request;
use crate::resp::Value;

/// Roughly how many bytes of an unknown command's name, and of its arguments
/// together, are repeated in the error. These are the limits Redis uses.
const MAX_QUOTED: usize = 128;

/// The arguments of a command, without its name.
type Args = vec::IntoIter<Vec<u8>>;

/// Runs one request and returns the reply.
pub fn execute(request: Request) -> Value {
    let mut args = request.into_iter();
    // The request reader never produces an empty request.
    let name = args.next().unwrap_or_default();
    if name.eq_ignore_ascii_case(b"ping") {
        ping(args)
    } else if name.eq_ignore_ascii_case(b"echo") {
        echo(args)
    } else {
        unknown_command(&name, args)
    }
}

fn ping(mut args: Args) -> Value {
    match (args.next(), args.next()) {
        (None, _) => Value::SimpleString(b"PONG".to_vec()),
        (Some(message), None) => Value::BulkString(message),
        _ => wrong_argument_count("ping"),
    }
}

fn echo(mut args: Args) -> Value {
    match (args.next(), args.next()) {
        (Some(message), None) => Value::BulkString(message),
        _ => wrong_argument_count("echo"),
    }
}

fn wrong_argument_count(command: &str) -> Value {
    Value::Error(format!("ERR wrong number of arguments for '{command}' command").into_bytes())
}

fn unknown_command(name: &[u8], args: Args) -> Value {
    let mut quoted_args = Vec::new();
    for arg in args {
        if quoted_args.len() >= MAX_QUOTED {
            break;
        }
        let room = MAX_QUOTED - quoted_args.len();
        quoted_args.push(b'\'');
        quoted_args.extend_from_slice(truncate(&arg, room));
        quoted_args.extend_from_slice(b"' ");
    }
    let message = [
        b"ERR unknown command '",
        truncate(name, MAX_QUOTED),
        b"', with args beginning with: ",
        &quoted_args,
    ]
    .concat();
    Value::Error(message)
}

fn truncate(bytes: &[u8], max: usize) -> &[u8] {
    &bytes[..bytes.len().min(max)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(parts: &[&[u8]]) -> Value {
        execute(parts.iter().map(|part| part.to_vec()).collect())
    }

    fn error(text: &str) -> Value {
        Value::Error(text.into())
    }

    #[test]
    fn ping_and_echo() {
        let binary = b"\0\r\n\xff";
        assert_eq!(run(&[b"PING"]), Value::SimpleString(b"PONG".to_vec()));
        assert_eq!(run(&[b"pInG", binary]), Value::BulkString(binary.to_vec()));
        assert_eq!(run(&[b"eChO", binary]), Value::BulkString(binary.to_vec()));
    }

    #[test]
    fn wrong_argument_counts() {
        let ping = error("ERR wrong number of arguments for 'ping' command");
        let echo = error("ERR wrong number of arguments for 'echo' command");
        assert_eq!(run(&[b"PING", b"a", b"b"]), ping);
        assert_eq!(run(&[b"ECHO"]), echo);
        assert_eq!(run(&[b"ECHO", b"a", b"b"]), echo);
    }

    #[test]
    fn unknown_commands_are_quoted() {
        assert_eq!(
            run(&[b"foo", b"a", b"b"]),
            error("ERR unknown command 'foo', with args beginning with: 'a' 'b' ")
        );
        assert_eq!(
            run(&[b"Foo"]),
            error("ERR unknown command 'Foo', with args beginning with: ")
        );
    }

    #[test]
    fn unknown_command_errors_are_bounded() {
        let long = vec![b'x'; 10_000];
        let x128 = "x".repeat(128);
        assert_eq!(
            run(&[&long, &long, b"not shown"]),
            error(&format!(
                "ERR unknown command '{x128}', with args beginning with: '{x128}' "
            ))
        );
        let many = vec![&b"y"[..]; 10_000];
        let Value::Error(message) = run(&many) else {
            panic!("expected an error");
        };
        assert!(message.len() < 300);
    }
}
