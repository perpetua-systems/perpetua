# Perpetua

An in-memory cache written in Rust that supports a subset of Redis commands.

## Running

```sh
cargo run --release
```

The server listens on `127.0.0.1:6379`. It is only reachable from the same
machine, because there is no authentication. Use any Redis client to talk to it:

```console
$ redis-cli ECHO hello
"hello"
```

Requests must be RESP2 arrays of bulk strings, which is what Redis clients send.
Inline commands and RESP3 are not supported. A bulk string can be up to 512 MB.

## Commands

Command names are case-insensitive. Keys are case-sensitive, and both keys and
values can be any bytes.

| Command                | Reply                                                      |
| ---------------------- | ---------------------------------------------------------- |
| `PING [message]`       | `PONG`, or `message` if there is one                       |
| `ECHO message`         | `message`                                                  |
| `SET key value`        | `OK`, after storing `value` and replacing any existing one |
| `GET key`              | The value, or null if `key` does not exist                 |
| `DEL key [key ...]`    | The number of keys removed                                 |
| `EXISTS key [key ...]` | The number of listed keys that exist, counting repeats     |

## Tests

`cargo test` starts the real binary, so port 6379 must be free.
