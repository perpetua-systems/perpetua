//! RESP2, the Redis serialization protocol.
//!
//! [`parse`] reads one [`Value`] from the front of a byte buffer, and
//! [`Value::encode`] writes one. Neither does any I/O.

use std::fmt;
use std::slice;
use std::sync::Arc;

/// The deepest array nesting [`parse`] accepts. An array that contains no other
/// arrays has depth 1.
pub const MAX_DEPTH: usize = 128;

/// A RESP2 value.
///
/// Text is kept as bytes because the protocol does not require UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// `+<text>\r\n`. See [`Value::encode`] for text containing `\r` or `\n`.
    SimpleString(Vec<u8>),
    /// `-<text>\r\n`. See [`Value::encode`] for text containing `\r` or `\n`.
    Error(Vec<u8>),
    /// `:<number>\r\n`
    Integer(i64),
    /// `$<length>\r\n<bytes>\r\n`. Shared, so that replying with a stored value
    /// does not copy it before it is encoded.
    BulkString(Arc<Vec<u8>>),
    /// `*<count>\r\n<elements>`
    Array(Vec<Value>),
    /// `$-1\r\n`
    NullBulkString,
    /// `*-1\r\n`
    NullArray,
}

impl Value {
    /// Appends the encoding of this value to `out`.
    ///
    /// Simple strings and errors cannot represent `\r` or `\n`, so each of those
    /// bytes is written as a space, which keeps the frame intact. Use a bulk
    /// string for text that must be preserved exactly.
    pub fn encode(&self, out: &mut Vec<u8>) {
        // An explicit stack, because a caller can build a value of any depth.
        let mut stack = vec![slice::from_ref(self).iter()];
        while let Some(values) = stack.last_mut() {
            let Some(value) = values.next() else {
                stack.pop();
                continue;
            };
            match value {
                Value::SimpleString(text) => encode_line(b'+', text, out),
                Value::Error(text) => encode_line(b'-', text, out),
                Value::Integer(n) => encode_line(b':', n.to_string().as_bytes(), out),
                Value::BulkString(bytes) => {
                    encode_line(b'$', bytes.len().to_string().as_bytes(), out);
                    out.extend_from_slice(bytes);
                    out.extend_from_slice(b"\r\n");
                }
                Value::Array(items) => {
                    encode_line(b'*', items.len().to_string().as_bytes(), out);
                    stack.push(items.iter());
                }
                Value::NullBulkString => out.extend_from_slice(b"$-1\r\n"),
                Value::NullArray => out.extend_from_slice(b"*-1\r\n"),
            }
        }
    }

    /// Returns the encoding of this value. See [`Value::encode`].
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}

fn encode_line(type_byte: u8, text: &[u8], out: &mut Vec<u8>) {
    out.push(type_byte);
    out.extend(text.iter().map(|&byte| match byte {
        b'\r' | b'\n' => b' ',
        _ => byte,
    }));
    out.extend_from_slice(b"\r\n");
}

/// Why a buffer cannot be the start of a valid RESP2 value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    /// The first byte of a value is not a RESP2 type.
    UnknownType(u8),
    /// An integer is malformed or does not fit in 64 bits.
    InvalidInteger,
    /// A bulk string or array length is malformed, out of range, or negative
    /// and not -1.
    InvalidLength,
    /// Something other than `\r\n` is where a line or bulk string must end.
    ExpectedCrlf,
    /// Arrays are nested more than [`MAX_DEPTH`] deep.
    TooDeep,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownType(byte) => {
                write!(f, "unknown type byte '{}'", byte.escape_ascii())
            }
            Self::InvalidInteger => f.write_str("invalid integer"),
            Self::InvalidLength => f.write_str("invalid length"),
            Self::ExpectedCrlf => f.write_str("expected CRLF"),
            Self::TooDeep => write!(f, "arrays nested more than {MAX_DEPTH} deep"),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Parses one value from the front of `buf`.
///
/// - `Ok(Some((value, used)))`: a complete value took up the first `used` bytes.
///   Anything after them was not examined.
/// - `Ok(None)`: the value is incomplete. Call again with the same bytes plus
///   more; no state is kept between calls.
/// - `Err(_)`: no further bytes could make the input valid. This is reported as
///   soon as it is known, without waiting for the end of the line.
pub fn parse(buf: &[u8]) -> Result<Option<(Value, usize)>, ProtocolError> {
    let mut parser = Parser { buf, pos: 0 };
    match parser.value(0) {
        Ok(value) => Ok(Some((value, parser.pos))),
        Err(Stop::Incomplete) => Ok(None),
        Err(Stop::Invalid(error)) => Err(error),
    }
}

/// Why parsing stopped before the end of a value.
enum Stop {
    Incomplete,
    Invalid(ProtocolError),
}

impl From<ProtocolError> for Stop {
    fn from(error: ProtocolError) -> Self {
        Stop::Invalid(error)
    }
}

struct Parser<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    /// Parses a value that is inside `depth` arrays. Recursion is bounded by
    /// [`MAX_DEPTH`].
    fn value(&mut self, depth: usize) -> Result<Value, Stop> {
        let type_byte = self.peek()?;
        self.pos += 1;
        match type_byte {
            b'+' => Ok(Value::SimpleString(self.line()?)),
            b'-' => Ok(Value::Error(self.line()?)),
            b':' => Ok(Value::Integer(self.integer()?)),
            b'$' => match self.length()? {
                Some(len) => Ok(Value::BulkString(self.bulk(len)?.into())),
                None => Ok(Value::NullBulkString),
            },
            b'*' => match self.length()? {
                Some(_) if depth >= MAX_DEPTH => Err(ProtocolError::TooDeep.into()),
                Some(count) => {
                    // Not preallocated: `count` is only a claim by the sender.
                    let mut items = Vec::new();
                    for _ in 0..count {
                        items.push(self.value(depth + 1)?);
                    }
                    Ok(Value::Array(items))
                }
                None => Ok(Value::NullArray),
            },
            other => Err(ProtocolError::UnknownType(other).into()),
        }
    }

    fn peek(&self) -> Result<u8, Stop> {
        self.buf.get(self.pos).copied().ok_or(Stop::Incomplete)
    }

    fn crlf(&mut self) -> Result<(), Stop> {
        for expected in *b"\r\n" {
            if self.peek()? != expected {
                return Err(ProtocolError::ExpectedCrlf.into());
            }
            self.pos += 1;
        }
        Ok(())
    }

    /// Reads the text of a simple string or error.
    fn line(&mut self) -> Result<Vec<u8>, Stop> {
        let rest = &self.buf[self.pos..];
        let len = rest
            .iter()
            .position(|byte| matches!(byte, b'\r' | b'\n'))
            .ok_or(Stop::Incomplete)?;
        self.pos += len;
        self.crlf()?;
        Ok(rest[..len].to_vec())
    }

    /// Reads the bytes of a bulk string whose length line has been read.
    fn bulk(&mut self, len: usize) -> Result<Vec<u8>, Stop> {
        let start = self.pos;
        let end = start.checked_add(len).ok_or(ProtocolError::InvalidLength)?;
        let bytes = self.buf.get(start..end).ok_or(Stop::Incomplete)?;
        self.pos = end;
        self.crlf()?;
        Ok(bytes.to_vec())
    }

    /// Reads an integer, which may have a `+` or `-` sign.
    fn integer(&mut self) -> Result<i64, Stop> {
        let sign = self.peek()?;
        if matches!(sign, b'+' | b'-') {
            self.pos += 1;
        }
        self.digits(sign == b'-', ProtocolError::InvalidInteger)
    }

    /// Reads a length, which is either unsigned or exactly `-1` for null.
    fn length(&mut self) -> Result<Option<usize>, Stop> {
        if self.peek()? == b'-' {
            self.pos += 1;
            if self.peek()? != b'1' {
                return Err(ProtocolError::InvalidLength.into());
            }
            self.pos += 1;
            if self.peek()? != b'\r' {
                return Err(ProtocolError::InvalidLength.into());
            }
            self.crlf()?;
            return Ok(None);
        }
        let len = self.digits(false, ProtocolError::InvalidLength)?;
        let len = usize::try_from(len).map_err(|_| ProtocolError::InvalidLength)?;
        Ok(Some(len))
    }

    /// Reads one or more digits and the `\r\n` after them, failing with
    /// `invalid` if they are malformed or out of range.
    fn digits(&mut self, negative: bool, invalid: ProtocolError) -> Result<i64, Stop> {
        let start = self.pos;
        let mut number: i64 = 0;
        loop {
            match self.peek()? {
                byte @ b'0'..=b'9' => {
                    let digit = i64::from(byte - b'0');
                    // Negative numbers count down so that i64::MIN fits.
                    let digit = if negative { -digit } else { digit };
                    number = number
                        .checked_mul(10)
                        .and_then(|n| n.checked_add(digit))
                        .ok_or(invalid)?;
                    self.pos += 1;
                }
                b'\r' if self.pos > start => break,
                _ => return Err(invalid.into()),
            }
        }
        self.crlf()?;
        Ok(number)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn simple(text: &str) -> Value {
        Value::SimpleString(text.into())
    }

    fn error(text: &str) -> Value {
        Value::Error(text.into())
    }

    fn bulk(bytes: impl AsRef<[u8]>) -> Value {
        Value::BulkString(bytes.as_ref().to_vec().into())
    }

    /// Values paired with their exact encodings.
    fn samples() -> Vec<(Value, Vec<u8>)> {
        let all_bytes: Vec<u8> = (0..=255).collect();
        let samples: Vec<(Value, &[u8])> = vec![
            (simple("OK"), b"+OK\r\n"),
            (simple(""), b"+\r\n"),
            (Value::SimpleString(vec![0, 0xff]), b"+\x00\xff\r\n"),
            (error("ERR no"), b"-ERR no\r\n"),
            (error(""), b"-\r\n"),
            (Value::Integer(0), b":0\r\n"),
            (Value::Integer(-42), b":-42\r\n"),
            (Value::Integer(i64::MAX), b":9223372036854775807\r\n"),
            (Value::Integer(i64::MIN), b":-9223372036854775808\r\n"),
            (bulk("hello"), b"$5\r\nhello\r\n"),
            (bulk(""), b"$0\r\n\r\n"),
            (bulk("\r\n"), b"$2\r\n\r\n\r\n"),
            (bulk(b"a\r\n\0\xff$1"), b"$7\r\na\r\n\0\xff$1\r\n"),
            (Value::NullBulkString, b"$-1\r\n"),
            (Value::NullArray, b"*-1\r\n"),
            (Value::Array(vec![]), b"*0\r\n"),
            (
                Value::Array(vec![bulk("GET"), bulk("key")]),
                b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
            ),
            (
                Value::Array(vec![
                    Value::Array(vec![Value::Integer(1), Value::Array(vec![])]),
                    Value::NullArray,
                    Value::NullBulkString,
                    simple("a"),
                    error("b"),
                    bulk("\r\n"),
                ]),
                b"*6\r\n*2\r\n:1\r\n*0\r\n*-1\r\n$-1\r\n+a\r\n-b\r\n$2\r\n\r\n\r\n",
            ),
        ];
        let mut samples: Vec<_> = samples
            .into_iter()
            .map(|(value, bytes)| (value, bytes.to_vec()))
            .collect();
        let encoded = [b"$256\r\n", &all_bytes[..], b"\r\n"].concat();
        samples.push((bulk(all_bytes), encoded));
        samples
    }

    #[test]
    fn writes_each_type() {
        for (value, bytes) in samples() {
            assert_eq!(value.to_bytes(), bytes, "{value:?}");
        }
    }

    #[test]
    fn parses_each_type() {
        for (value, bytes) in samples() {
            let used = bytes.len();
            assert_eq!(parse(&bytes), Ok(Some((value, used))));
        }
    }

    #[test]
    fn every_proper_prefix_is_incomplete() {
        for (value, bytes) in samples() {
            for end in 0..bytes.len() {
                assert_eq!(parse(&bytes[..end]), Ok(None), "{value:?} cut at {end}");
            }
        }
    }

    #[test]
    fn leaves_following_bytes_untouched() {
        for (value, mut bytes) in samples() {
            let used = bytes.len();
            bytes.extend_from_slice(b"?junk");
            assert_eq!(parse(&bytes), Ok(Some((value, used))));
        }
    }

    #[test]
    fn parses_multiple_values_in_one_buffer() {
        let mut buf = Vec::new();
        for (value, _) in samples() {
            value.encode(&mut buf);
        }
        let mut rest = &buf[..];
        for (expected, _) in samples() {
            let (value, used) = parse(rest).unwrap().unwrap();
            assert_eq!(value, expected);
            rest = &rest[used..];
        }
        assert!(rest.is_empty());
    }

    #[test]
    fn accepts_plus_sign_and_leading_zeros() {
        assert_eq!(parse(b":+7\r\n"), Ok(Some((Value::Integer(7), 5))));
        assert_eq!(parse(b":-007\r\n"), Ok(Some((Value::Integer(-7), 7))));
        assert_eq!(parse(b"$01\r\na\r\n"), Ok(Some((bulk("a"), 8))));
    }

    #[test]
    fn rejects_invalid_input() {
        use ProtocolError::*;
        // None of these end in CRLF unless it matters: errors are reported as
        // soon as they are certain.
        let cases: &[(&[u8], ProtocolError)] = &[
            (b"?", UnknownType(b'?')),
            (b"\r\n", UnknownType(b'\r')),
            (b"PING\r\n", UnknownType(b'P')),
            (b"*2\r\n:1\r\n!", UnknownType(b'!')),
            (b"+a\n", ExpectedCrlf),
            (b"+a\rb", ExpectedCrlf),
            (b"-a\n", ExpectedCrlf),
            (b"-a\r\r", ExpectedCrlf),
            (b":\r\n", InvalidInteger),
            (b":-\r\n", InvalidInteger),
            (b":+-", InvalidInteger),
            (b":a", InvalidInteger),
            (b":1a", InvalidInteger),
            (b": 1", InvalidInteger),
            (b":1.", InvalidInteger),
            (b":1\n", InvalidInteger),
            (b":1\ra", ExpectedCrlf),
            (b":9223372036854775808", InvalidInteger),
            (b":-9223372036854775809", InvalidInteger),
            (b"$\r\n", InvalidLength),
            (b"$a", InvalidLength),
            (b"$+", InvalidLength),
            (b"$1a", InvalidLength),
            (b"$-2", InvalidLength),
            (b"$-0", InvalidLength),
            (b"$-10", InvalidLength),
            (b"$-\r\n", InvalidLength),
            (b"$-1\ra", ExpectedCrlf),
            (b"$9223372036854775808", InvalidLength),
            (b"*\r\n", InvalidLength),
            (b"*x", InvalidLength),
            (b"*-2", InvalidLength),
            (b"*9223372036854775808", InvalidLength),
            (b"$3\r\nabcd", ExpectedCrlf),
            (b"$3\r\nabc\n", ExpectedCrlf),
            (b"$3\r\nabc\rd", ExpectedCrlf),
            (b"$0\r\na", ExpectedCrlf),
        ];
        for (bytes, expected) in cases {
            let input = bytes.escape_ascii();
            assert_eq!(parse(bytes), Err(*expected), "{input}");
        }
    }

    #[test]
    fn huge_declared_lengths_do_not_allocate_or_overflow() {
        // These lengths are valid on 64-bit targets. Others may reject them.
        for prefix in ["$", "*", "*1\r\n$", "*9223372036854775807\r\n*"] {
            let input = format!("{prefix}9223372036854775807\r\n");
            let result = parse(input.as_bytes());
            if cfg!(target_pointer_width = "64") {
                assert_eq!(result, Ok(None), "{input:?}");
            }
        }
    }

    #[test]
    fn limits_nesting_depth() {
        let mut deepest = b"*1\r\n".repeat(MAX_DEPTH - 1);
        deepest.extend_from_slice(b"*1\r\n*-1\r\n");
        let (value, used) = parse(&deepest).unwrap().unwrap();
        assert_eq!(used, deepest.len());
        assert_eq!(value.to_bytes(), deepest);

        let too_deep = b"*1\r\n".repeat(MAX_DEPTH + 1);
        assert_eq!(parse(&too_deep), Err(ProtocolError::TooDeep));
        let far_too_deep = b"*1\r\n".repeat(1_000_000);
        assert_eq!(parse(&far_too_deep), Err(ProtocolError::TooDeep));
    }

    #[test]
    fn writes_values_of_any_depth() {
        const DEPTH: usize = 200_000;
        let mut value = Value::Integer(1);
        for _ in 0..DEPTH {
            value = Value::Array(vec![value]);
        }
        let mut expected = b"*1\r\n".repeat(DEPTH);
        expected.extend_from_slice(b":1\r\n");
        assert!(value.to_bytes() == expected);

        // Take it apart one level at a time, because dropping it would recurse.
        while let Value::Array(mut items) = value {
            value = items.pop().unwrap();
        }
    }

    #[test]
    fn line_breaks_in_simple_strings_and_errors_become_spaces() {
        let text = "a\r\n+b\rc\nd\r\n";
        assert_eq!(simple(text).to_bytes(), b"+a  +b c d  \r\n");
        assert_eq!(error(text).to_bytes(), b"-a  +b c d  \r\n");
    }

    /// Checks every short input over an alphabet of significant bytes: once the
    /// outcome is complete or an error, more bytes must not change it.
    #[test]
    fn outcomes_are_final_for_all_short_inputs() {
        fn extend(buf: &mut Vec<u8>, remaining: usize) {
            let before = parse(buf);
            if remaining == 0 {
                return;
            }
            for &byte in b"+-:$*012\r\nx" {
                buf.push(byte);
                if before != Ok(None) {
                    assert_eq!(parse(buf), before, "{}", buf.escape_ascii());
                }
                extend(buf, remaining - 1);
                buf.pop();
            }
        }
        extend(&mut Vec::new(), 5);
    }

    #[test]
    fn errors_have_readable_messages() {
        let message = ProtocolError::UnknownType(b'\n').to_string();
        assert_eq!(message, r"unknown type byte '\n'");
    }
}
