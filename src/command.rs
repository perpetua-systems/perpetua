//! The commands. Nothing here knows about connections.

use std::slice;
use std::str;
use std::time::Duration;
use std::vec;

use crate::request::Request;
use crate::resp::Value;
use crate::store::{Store, TtlTooLong};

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
    } else if name.eq_ignore_ascii_case(b"expire") {
        expire(args, store)
    } else if name.eq_ignore_ascii_case(b"ttl") {
        ttl(args, store)
    } else if name.eq_ignore_ascii_case(b"persist") {
        persist(args, store)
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
    let (Some(key), Some(value)) = (args.next(), args.next()) else {
        return wrong_argument_count("set");
    };
    // Times are checked only after all options, as in Redis.
    let (mut ex, mut px) = (None, None);
    while let Some(option) = args.next() {
        let time = if option.eq_ignore_ascii_case(b"ex") {
            &mut ex
        } else if option.eq_ignore_ascii_case(b"px") {
            &mut px
        } else {
            return syntax_error();
        };
        *time = args.next();
        if time.is_none() {
            return syntax_error();
        }
    }
    let (time, unit): (_, fn(u64) -> Duration) = match (ex, px) {
        (Some(_), Some(_)) => return syntax_error(),
        (ex, None) => (ex, Duration::from_secs),
        (None, px) => (px, Duration::from_millis),
    };
    let ttl = match time.as_deref().map(parse_integer) {
        None => None,
        Some(None) => return not_an_integer(),
        Some(Some(time)) => match u64::try_from(time) {
            Ok(time) if time > 0 => Some(unit(time)),
            _ => return invalid_expire_time("set"),
        },
    };
    match store.set(key, value.into(), ttl) {
        Ok(()) => Value::SimpleString(b"OK".to_vec()),
        Err(TtlTooLong) => invalid_expire_time("set"),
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

fn expire(mut args: Args, store: &Store) -> Value {
    let (Some(key), Some(seconds)) = (args.next(), args.next()) else {
        return wrong_argument_count("expire");
    };
    if let Some(option) = args.next() {
        return Value::Error([b"ERR Unsupported option ", &option[..]].concat());
    }
    let Some(seconds) = parse_integer(&seconds) else {
        return not_an_integer();
    };
    // Redis converts to milliseconds first, so it also rejects negative times
    // that do not fit.
    if seconds.checked_mul(1000).is_none() {
        return invalid_expire_time("expire");
    }
    match u64::try_from(seconds) {
        Ok(seconds) if seconds > 0 => match store.expire(&key, Duration::from_secs(seconds)) {
            Ok(exists) => Value::Integer(exists.into()),
            Err(TtlTooLong) => invalid_expire_time("expire"),
        },
        _ => count(store.remove(slice::from_ref(&key))),
    }
}

fn ttl(mut args: Args, store: &Store) -> Value {
    let (Some(key), None) = (args.next(), args.next()) else {
        return wrong_argument_count("ttl");
    };
    Value::Integer(match store.ttl(&key) {
        None => -2,
        Some(None) => -1,
        // The store ensures that even the milliseconds fit in an `i64`.
        Some(Some(ttl)) => ((ttl.as_millis() + 500) / 1000) as i64,
    })
}

fn persist(mut args: Args, store: &Store) -> Value {
    match (args.next(), args.next()) {
        (Some(key), None) => Value::Integer(store.persist(&key).into()),
        _ => wrong_argument_count("persist"),
    }
}

/// Parses an integer as strictly as Redis does: only the form in which the
/// number would be printed is accepted.
fn parse_integer(bytes: &[u8]) -> Option<i64> {
    let text = str::from_utf8(bytes).ok()?;
    let number: i64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

/// A number of keys as a reply.
fn count(keys: usize) -> Value {
    // A `Vec` of keys never has more than `i64::MAX` elements.
    Value::Integer(keys as i64)
}

fn wrong_argument_count(command: &str) -> Value {
    Value::Error(format!("ERR wrong number of arguments for '{command}' command").into_bytes())
}

fn syntax_error() -> Value {
    Value::Error(b"ERR syntax error".to_vec())
}

fn not_an_integer() -> Value {
    Value::Error(b"ERR value is not an integer or out of range".to_vec())
}

fn invalid_expire_time(command: &str) -> Value {
    Value::Error(format!("ERR invalid expire time in '{command}' command").into_bytes())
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
            (&[b"EXPIRE"], "expire"),
            (&[b"Expire", b"key"], "expire"),
            (&[b"TTL"], "ttl"),
            (&[b"Ttl", b"a", b"b"], "ttl"),
            (&[b"PERSIST"], "persist"),
            (&[b"Persist", b"a", b"b"], "persist"),
        ];
        for (parts, name) in cases {
            let message = format!("ERR wrong number of arguments for '{name}' command");
            assert_eq!(run(parts), error(&message));
        }
    }

    /// What the clock of [`manual_store`] shows at first.
    const START_MS: i64 = 1_800_000_000_000;

    const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";

    const NOT_INTEGERS: [&[u8]; 14] = [
        b"",
        b"-",
        b"+5",
        b"05",
        b"-05",
        b"-0",
        b" 5",
        b"5 ",
        b"1.5",
        b"5x",
        b"0x5",
        b"\xff",
        b"9223372036854775808",
        b"-9223372036854775809",
    ];

    /// A store on which time only passes with [`advance`].
    fn manual_store() -> Store {
        Store::with_manual_clock(Duration::from_millis(START_MS as u64))
    }

    fn advance(store: &Store, ms: u64) {
        store.advance(Duration::from_millis(ms));
    }

    /// Runs a command that is written as words separated by single spaces.
    fn run_text(store: &Store, command: &str) -> Value {
        let parts: Vec<_> = command.split(' ').map(str::as_bytes).collect();
        run_on(store, &parts)
    }

    #[track_caller]
    fn check(store: &Store, command: &str, expected: Value) {
        assert_eq!(run_text(store, command), expected, "{command}");
    }

    #[track_caller]
    fn check_integer(store: &Store, command: &str, expected: i64) {
        check(store, command, Value::Integer(expected));
    }

    #[test]
    fn set_with_invalid_options_changes_nothing() {
        let syntax = "ERR syntax error";
        let invalid = "ERR invalid expire time in 'set' command";
        let mut cases: Vec<(Vec<&[u8]>, &str)> = vec![
            (vec![b"x"], syntax),
            (vec![b"10"], syntax),
            (vec![b"EX"], syntax),
            (vec![b"px"], syntax),
            (vec![b"EX", b"10", b"x"], syntax),
            (vec![b"EX", b"10", b"EX"], syntax),
            (vec![b"EX", b"10", b"PX", b"10"], syntax),
            (vec![b"PX", b"10", b"EX", b"10"], syntax),
            (vec![b"EX", b"PX", b"10"], syntax),
            (vec![b"NX"], syntax),
            (vec![b"KEEPTTL"], syntax),
            // Syntax errors come before invalid times.
            (vec![b"EX", b"abc", b"x"], syntax),
            (vec![b"EX", b"0", b"PX", b"10"], syntax),
            (vec![b"EX", b"10", b"EX", b"abc"], NOT_AN_INTEGER),
            (vec![b"EX", b"10", b"EX", b"0"], invalid),
            // The first number of seconds that does not fit as milliseconds.
            (vec![b"EX", b"9223372036854776"], invalid),
        ];
        for option in [b"EX", b"PX"] {
            for time in NOT_INTEGERS {
                cases.push((vec![option, time], NOT_AN_INTEGER));
            }
            for time in ["0", "-1", "-9223372036854775808", "9223372036854775807"] {
                cases.push((vec![option, time.as_bytes()], invalid));
            }
        }
        let store = manual_store();
        check(&store, "SET key old EX 100", ok());
        for (options, message) in cases {
            for key in [b"key", b"new"] {
                let parts = [&[b"SET", &key[..], b"value"], &options[..]].concat();
                assert_eq!(run_on(&store, &parts), error(message), "{options:?}");
            }
            check(&store, "GET key", bulk(b"old"));
            check_integer(&store, "TTL key", 100);
            check_integer(&store, "EXISTS new", 0);
        }
    }

    #[test]
    fn set_with_a_time_to_live() {
        let store = manual_store();
        for (options, ms) in [
            ("EX 2", 2_000),
            ("eX 2", 2_000),
            ("PX 1", 1),
            ("pX 1500", 1_500),
            // The last one wins, and the others are not even checked.
            ("EX 9 EX 2", 2_000),
            ("PX abc px 0 PX 7", 7),
        ] {
            check(&store, &format!("SET key value {options}"), ok());
            advance(&store, ms - 1);
            check(&store, "GET key", bulk(b"value"));
            advance(&store, 1);
            check(&store, "GET key", Value::NullBulkString);
        }
    }

    #[test]
    fn set_replaces_the_time_to_live() {
        let store = manual_store();
        check(&store, "SET key a EX 10", ok());
        check(&store, "SET key b EX 20", ok());
        check_integer(&store, "TTL key", 20);
        check(&store, "SET key c", ok());
        check_integer(&store, "TTL key", -1);
        advance(&store, 20_000);
        check(&store, "GET key", bulk(b"c"));
    }

    #[test]
    fn expire_sets_and_replaces_the_time_to_live() {
        let store = manual_store();
        check_integer(&store, "EXPIRE key 10", 0);
        check_integer(&store, "EXISTS key", 0);
        check(&store, "SET key value", ok());
        check_integer(&store, "TTL key", -1);
        check_integer(&store, "eXpIrE key 10", 1);
        check_integer(&store, "TTL key", 10);
        check_integer(&store, "EXPIRE key 20", 1);
        advance(&store, 19_999);
        check(&store, "GET key", bulk(b"value"));
        advance(&store, 1);
        check(&store, "GET key", Value::NullBulkString);
    }

    #[test]
    fn expire_without_time_left_deletes_the_key() {
        let store = manual_store();
        // The last one is the lowest that fits as milliseconds.
        for seconds in ["0", "-1", "-9223372036854775"] {
            check(&store, "SET key value", ok());
            check_integer(&store, &format!("EXPIRE key {seconds}"), 1);
            check_integer(&store, "EXISTS key", 0);
            check_integer(&store, &format!("EXPIRE key {seconds}"), 0);
        }
    }

    #[test]
    fn expire_errors_change_nothing() {
        let store = manual_store();
        check(&store, "SET key value EX 100", ok());
        let invalid = "ERR invalid expire time in 'expire' command";
        // Errors do not depend on whether the key exists.
        for key in ["key", "missing"] {
            for time in NOT_INTEGERS {
                let reply = run_on(&store, &[b"EXPIRE", key.as_bytes(), time]);
                assert_eq!(reply, error(NOT_AN_INTEGER), "{time:?}");
            }
            for time in [
                "9223372036854775",
                "9223372036854776",
                "9223372036854775807",
                "-9223372036854776",
                "-9223372036854775808",
            ] {
                check(&store, &format!("EXPIRE {key} {time}"), error(invalid));
            }
            for (args, option) in [("10 nx", "nx"), ("abc foo", "foo"), ("0 a b", "a")] {
                let message = format!("ERR Unsupported option {option}");
                check(&store, &format!("EXPIRE {key} {args}"), error(&message));
            }
        }
        check_integer(&store, "TTL key", 100);
    }

    #[test]
    fn the_longest_times_to_live() {
        let store = manual_store();
        let max = i64::MAX - START_MS;
        check(&store, &format!("SET key value PX {max}"), ok());
        check_integer(&store, "TTL key", (max + 500) / 1000);
        let set = format!("SET key value PX {}", max + 1);
        let invalid = error("ERR invalid expire time in 'set' command");
        check(&store, &set, invalid.clone());

        let max = max / 1000;
        check(&store, &format!("SET key value EX {max}"), ok());
        check_integer(&store, "TTL key", max);
        check(&store, &format!("SET key value EX {}", max + 1), invalid);
        check_integer(&store, &format!("EXPIRE key {max}"), 1);
        check_integer(&store, "TTL key", max);
        let invalid = error("ERR invalid expire time in 'expire' command");
        check(&store, &format!("EXPIRE key {}", max + 1), invalid);
    }

    #[test]
    fn ttl_rounds_to_the_nearest_second() {
        let store = manual_store();
        check_integer(&store, "TTL key", -2);
        check(&store, "SET key value", ok());
        check_integer(&store, "tTl key", -1);
        for (ms, seconds) in [(2_500, 3), (2_499, 2), (1_500, 2), (500, 1), (499, 0)] {
            check(&store, &format!("SET key value PX {ms}"), ok());
            check_integer(&store, "TTL key", seconds);
        }
        check(&store, "SET key value EX 10", ok());
        advance(&store, 500);
        check_integer(&store, "TTL key", 10);
        advance(&store, 1);
        check_integer(&store, "TTL key", 9);
    }

    #[test]
    fn persist_removes_the_time_to_live() {
        let store = manual_store();
        check_integer(&store, "PERSIST key", 0);
        check(&store, "SET key value", ok());
        check_integer(&store, "PERSIST key", 0);
        check_integer(&store, "EXPIRE key 10", 1);
        check_integer(&store, "pErSiSt key", 1);
        check_integer(&store, "PERSIST key", 0);
        check_integer(&store, "TTL key", -1);
        advance(&store, 10_000);
        check(&store, "GET key", bulk(b"value"));
    }

    #[test]
    fn expired_keys_do_not_exist_for_any_command() {
        // Each on its own store, because a command may remove the expired key.
        for (command, expected) in [
            ("GET key", Value::NullBulkString),
            ("EXISTS key other key", Value::Integer(1)),
            ("DEL key other", Value::Integer(1)),
            ("TTL key", Value::Integer(-2)),
            ("PERSIST key", Value::Integer(0)),
            ("EXPIRE key 10", Value::Integer(0)),
            ("EXPIRE key 0", Value::Integer(0)),
            ("EXPIRE key -1", Value::Integer(0)),
        ] {
            let store = manual_store();
            check(&store, "SET key value EX 1", ok());
            check(&store, "SET other value", ok());
            advance(&store, 1_000);
            check(&store, command, expected);
            check(&store, "GET key", Value::NullBulkString);
        }
        // Nothing of the expired key is left in a new one.
        let store = manual_store();
        check(&store, "SET key value EX 1", ok());
        advance(&store, 1_000);
        check(&store, "SET key new", ok());
        check(&store, "GET key", bulk(b"new"));
        check_integer(&store, "TTL key", -1);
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
