//! The commands. Nothing here knows about connections.

use std::vec;

use crate::request::Request;
use crate::resp::Value;
use crate::store::Store;

/// Roughly how many bytes of an unknown command's name, and of its arguments
/// together, are repeated in the error. These are the limits Redis uses.
const MAX_QUOTED: usize = 128;

/// The arguments of a command, without its name.
type Args = vec::IntoIter<Vec<u8>>;

/// Runs one request on `store` and returns the reply.
pub fn execute(request: Request, store: &Store) -> Value {
    let mut args = request.into_iter();
    // The request reader never produces an empty request.
    let name = args.next().unwrap_or_default();
    if name.eq_ignore_ascii_case(b"ping") {
        ping(args)
    } else if name.eq_ignore_ascii_case(b"echo") {
        echo(args)
    } else if name.eq_ignore_ascii_case(b"set") {
        set(args, store)
    } else if name.eq_ignore_ascii_case(b"get") {
        get(args, store)
    } else if name.eq_ignore_ascii_case(b"del") {
        del(args, store)
    } else if name.eq_ignore_ascii_case(b"exists") {
        exists(args, store)
    } else {
        unknown_command(&name, args)
    }
}

fn ping(mut args: Args) -> Value {
    match (args.next(), args.next()) {
        (None, _) => Value::SimpleString(b"PONG".to_vec()),
        (Some(message), None) => Value::BulkString(message.into()),
        _ => wrong_argument_count("ping"),
    }
}

fn echo(mut args: Args) -> Value {
    match (args.next(), args.next()) {
        (Some(message), None) => Value::BulkString(message.into()),
        _ => wrong_argument_count("echo"),
    }
}

fn set(mut args: Args, store: &Store) -> Value {
    match (args.next(), args.next(), args.next()) {
        (Some(key), Some(value), None) => {
            store.set(key, value.into());
            Value::SimpleString(b"OK".to_vec())
        }
        (_, _, Some(_)) => Value::Error(b"ERR syntax error".to_vec()),
        _ => wrong_argument_count("set"),
    }
}

fn get(mut args: Args, store: &Store) -> Value {
    match (args.next(), args.next()) {
        (Some(key), None) => store
            .get(&key)
            .map_or(Value::NullBulkString, Value::BulkString),
        _ => wrong_argument_count("get"),
    }
}

fn del(args: Args, store: &Store) -> Value {
    match args.as_slice() {
        [] => wrong_argument_count("del"),
        keys => count(store.remove(keys)),
    }
}

fn exists(args: Args, store: &Store) -> Value {
    match args.as_slice() {
        [] => wrong_argument_count("exists"),
        keys => count(store.count(keys)),
    }
}

/// A number of keys as a reply.
fn count(keys: usize) -> Value {
    // A `Vec` of keys never has more than `i64::MAX` elements.
    Value::Integer(keys as i64)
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

    /// Runs a command on an empty store.
    fn run(parts: &[&[u8]]) -> Value {
        run_on(&Store::default(), parts)
    }

    fn run_on(store: &Store, parts: &[&[u8]]) -> Value {
        execute(parts.iter().map(|part| part.to_vec()).collect(), store)
    }

    fn ok() -> Value {
        Value::SimpleString(b"OK".to_vec())
    }

    fn bulk(bytes: &[u8]) -> Value {
        Value::BulkString(bytes.to_vec().into())
    }

    fn error(text: &str) -> Value {
        Value::Error(text.into())
    }

    #[test]
    fn ping_and_echo() {
        let binary = b"\0\r\n\xff";
        assert_eq!(run(&[b"PING"]), Value::SimpleString(b"PONG".to_vec()));
        assert_eq!(run(&[b"pInG", binary]), bulk(binary));
        assert_eq!(run(&[b"eChO", binary]), bulk(binary));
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
    fn set_and_get() {
        let store = Store::default();
        assert_eq!(run_on(&store, &[b"GET", b"key"]), Value::NullBulkString);
        assert_eq!(run_on(&store, &[b"SET", b"key", b"old value"]), ok());
        assert_eq!(run_on(&store, &[b"GET", b"key"]), bulk(b"old value"));
        assert_eq!(run_on(&store, &[b"sEt", b"key", b"new"]), ok());
        assert_eq!(run_on(&store, &[b"gEt", b"key"]), bulk(b"new"));
        // Keys are case-sensitive.
        assert_eq!(run_on(&store, &[b"GET", b"KEY"]), Value::NullBulkString);
    }

    #[test]
    fn del_counts_removed_keys() {
        let store = Store::default();
        for key in [b"a", b"b", b"c"] {
            run_on(&store, &[b"SET", key, b"value"]);
        }
        let del = run_on(&store, &[b"DEL", b"a", b"missing", b"a", b"b"]);
        assert_eq!(del, Value::Integer(2));
        assert_eq!(run_on(&store, &[b"GET", b"a"]), Value::NullBulkString);
        assert_eq!(run_on(&store, &[b"GET", b"b"]), Value::NullBulkString);
        assert_eq!(run_on(&store, &[b"dEl", b"a"]), Value::Integer(0));
        assert_eq!(run_on(&store, &[b"GET", b"c"]), bulk(b"value"));
    }

    #[test]
    fn exists_counts_listed_keys() {
        let store = Store::default();
        run_on(&store, &[b"SET", b"a", b""]);
        run_on(&store, &[b"SET", b"b", b"value"]);
        let exists = run_on(&store, &[b"EXISTS", b"a", b"missing", b"a", b"b"]);
        assert_eq!(exists, Value::Integer(3));
        assert_eq!(run_on(&store, &[b"eXiStS", b"A"]), Value::Integer(0));
    }

    #[test]
    fn keys_and_values_are_arbitrary_bytes() {
        let store = Store::default();
        let samples: [&[u8]; 6] = [b"", b"\0", b"\0\0", b"\r\n", b"\xff\xfe", b"a\0b"];
        for (i, key) in samples.iter().enumerate() {
            let value = samples[(i + 1) % samples.len()];
            assert_eq!(run_on(&store, &[b"SET", key, value]), ok());
        }
        for (i, key) in samples.iter().enumerate() {
            let value = samples[(i + 1) % samples.len()];
            assert_eq!(run_on(&store, &[b"GET", key]), bulk(value));
            assert_eq!(run_on(&store, &[b"EXISTS", key]), Value::Integer(1));
            assert_eq!(run_on(&store, &[b"DEL", key]), Value::Integer(1));
            assert_eq!(run_on(&store, &[b"GET", key]), Value::NullBulkString);
        }
        run_on(&store, &[b"SET", b"empty", b""]);
        assert_eq!(run_on(&store, &[b"GET", b"empty"]), bulk(b""));
    }

    #[test]
    fn storage_command_argument_errors() {
        let cases: &[(&[&[u8]], &str)] = &[
            (&[b"SET"], "set"),
            (&[b"Set", b"key"], "set"),
            (&[b"GET"], "get"),
            (&[b"Get", b"a", b"b"], "get"),
            (&[b"DEL"], "del"),
            (&[b"EXISTS"], "exists"),
        ];
        for (parts, name) in cases {
            let message = format!("ERR wrong number of arguments for '{name}' command");
            assert_eq!(run(parts), error(&message));
        }
    }

    #[test]
    fn set_with_extra_arguments_stores_nothing() {
        let store = Store::default();
        let syntax = error("ERR syntax error");
        assert_eq!(run_on(&store, &[b"SET", b"new", b"1", b"x"]), syntax);
        assert_eq!(run_on(&store, &[b"GET", b"new"]), Value::NullBulkString);
        run_on(&store, &[b"SET", b"key", b"old"]);
        let set = run_on(&store, &[b"SET", b"key", b"1", b"EX", b"10"]);
        assert_eq!(set, syntax);
        assert_eq!(run_on(&store, &[b"GET", b"key"]), bulk(b"old"));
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
