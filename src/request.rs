//! Reads requests, which are RESP2 arrays of bulk strings, from a byte stream
//! that arrives in pieces of any size.
//!
//! Unlike [`crate::resp::parse`], [`RequestReader`] keeps its state between
//! calls and looks at each byte once, so the work is linear in the size of a
//! request however it is split up.

use std::fmt;
use std::mem;

/// The longest bulk string a request may contain, as in Redis.
pub const MAX_BULK_LEN: u64 = 512 * 1024 * 1024;

/// The largest element count a request may declare.
const MAX_ARRAY_LEN: u64 = i64::MAX as u64;

/// The command name followed by its arguments.
pub type Request = Vec<Vec<u8>>;

/// Why a byte stream is not a sequence of valid requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestError {
    /// A request starts with this byte instead of `*`.
    ExpectedArray(u8),
    /// An element of a request starts with this byte instead of `$`.
    ExpectedBulkString(u8),
    /// The element count is malformed or out of range.
    InvalidArrayLength,
    /// A bulk string length is malformed, null or over [`MAX_BULK_LEN`].
    InvalidBulkLength,
    /// Something other than `\r\n` is where a line or bulk string must end.
    ExpectedCrlf,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExpectedArray(byte) => {
                write!(f, "expected '*', got '{}'", byte.escape_ascii())
            }
            Self::ExpectedBulkString(byte) => {
                write!(f, "expected '$', got '{}'", byte.escape_ascii())
            }
            Self::InvalidArrayLength => f.write_str("invalid multibulk length"),
            Self::InvalidBulkLength => f.write_str("invalid bulk length"),
            Self::ExpectedCrlf => f.write_str("expected CRLF"),
        }
    }
}

impl std::error::Error for RequestError {}

/// Assembles requests from consecutive pieces of a byte stream.
#[derive(Default)]
pub struct RequestReader {
    state: State,
    /// How many elements of the current request are not finished yet.
    missing: u64,
    /// The finished elements of the current request.
    parts: Request,
    /// The bytes received so far of the current bulk string.
    bulk: Vec<u8>,
}

/// What the next byte belongs to.
#[derive(Default)]
enum State {
    #[default]
    ArrayType,
    ArrayLength(Length),
    BulkType,
    BulkLength(Length),
    /// The bulk string needs this many more bytes, which may be 0.
    BulkData(usize),
    /// The `\n` after a bulk string.
    BulkLf,
}

impl RequestReader {
    /// Takes bytes from the front of `input` up to the end of a request.
    ///
    /// - `Ok(Some(_))`: a request, which is never empty, is complete. `input`
    ///   holds the bytes after it. Empty and null arrays are skipped.
    /// - `Ok(None)`: all of `input` was taken, and more is needed.
    /// - `Err(_)`: the stream is invalid, which is reported at the first byte
    ///   that makes it so. The reader must not be used again.
    pub fn read(&mut self, input: &mut &[u8]) -> Result<Option<Request>, RequestError> {
        while let Some((&byte, rest)) = input.split_first() {
            // Bulk data is the only thing that is not taken byte by byte.
            if let State::BulkData(missing @ 1..) = &mut self.state {
                let (data, rest) = input.split_at(input.len().min(*missing));
                append(&mut self.bulk, data, *missing);
                *missing -= data.len();
                *input = rest;
                continue;
            }
            *input = rest;
            match &mut self.state {
                State::ArrayType => {
                    if byte != b'*' {
                        return Err(RequestError::ExpectedArray(byte));
                    }
                    self.state = State::ArrayLength(Length::Start);
                }
                State::ArrayLength(length) => {
                    let invalid = RequestError::InvalidArrayLength;
                    match length.push(byte, MAX_ARRAY_LEN, invalid)? {
                        None => {}
                        Some(None | Some(0)) => self.state = State::ArrayType,
                        Some(Some(count)) => {
                            self.missing = count;
                            self.state = State::BulkType;
                        }
                    }
                }
                State::BulkType => {
                    if byte != b'$' {
                        return Err(RequestError::ExpectedBulkString(byte));
                    }
                    self.state = State::BulkLength(Length::Start);
                }
                State::BulkLength(length) => {
                    let invalid = RequestError::InvalidBulkLength;
                    // A null bulk string is invalid from its minus sign on.
                    if byte == b'-' {
                        return Err(invalid);
                    }
                    if let Some(len) = length.push(byte, MAX_BULK_LEN, invalid)? {
                        let len = len.and_then(|len| usize::try_from(len).ok());
                        self.state = State::BulkData(len.ok_or(invalid)?);
                    }
                }
                State::BulkData(_) => {
                    if byte != b'\r' {
                        return Err(RequestError::ExpectedCrlf);
                    }
                    self.state = State::BulkLf;
                }
                State::BulkLf => {
                    if byte != b'\n' {
                        return Err(RequestError::ExpectedCrlf);
                    }
                    self.parts.push(mem::take(&mut self.bulk));
                    self.missing -= 1;
                    if self.missing == 0 {
                        self.state = State::ArrayType;
                        return Ok(Some(mem::take(&mut self.parts)));
                    }
                    self.state = State::BulkType;
                }
            }
        }
        Ok(None)
    }
}

/// Appends `data` to a bulk string that still needs `missing` bytes, `data`
/// included. The capacity at least doubles when it grows, but never exceeds the
/// final length or twice what has been received.
fn append(bulk: &mut Vec<u8>, data: &[u8], missing: usize) {
    if bulk.capacity() - bulk.len() < data.len() {
        bulk.reserve_exact(missing.min(bulk.len().max(data.len())));
    }
    bulk.extend_from_slice(data);
}

/// A partly read length line.
enum Length {
    Start,
    /// After `-`, which only `1` may follow.
    Minus,
    /// After `-1`.
    MinusOne,
    Digits(u64),
    /// After the `\r`. The length is `None` for null.
    Cr(Option<u64>),
}

impl Length {
    /// Takes the next byte of the line. Returns the length after the last one,
    /// with an inner `None` for null. Fails with `invalid` if the length is
    /// malformed or more than `max`.
    fn push(
        &mut self,
        byte: u8,
        max: u64,
        invalid: RequestError,
    ) -> Result<Option<Option<u64>>, RequestError> {
        *self = match (&*self, byte) {
            (Self::Start, b'-') => Self::Minus,
            (Self::Minus, b'1') => Self::MinusOne,
            (Self::MinusOne, b'\r') => Self::Cr(None),
            (Self::Start, b'0'..=b'9') => Self::Digits(u64::from(byte - b'0')),
            (Self::Digits(number), b'0'..=b'9') => {
                let number = number
                    .checked_mul(10)
                    .and_then(|number| number.checked_add(u64::from(byte - b'0')))
                    .filter(|&number| number <= max)
                    .ok_or(invalid)?;
                Self::Digits(number)
            }
            (Self::Digits(number), b'\r') => Self::Cr(Some(*number)),
            (Self::Cr(length), b'\n') => return Ok(Some(*length)),
            (Self::Cr(_), _) => return Err(RequestError::ExpectedCrlf),
            _ => return Err(invalid),
        };
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Feeds `bytes` in pieces of `size` and returns all requests.
    fn read_all(bytes: &[u8], size: usize) -> Result<Vec<Request>, RequestError> {
        let mut reader = RequestReader::default();
        let mut requests = Vec::new();
        for mut piece in bytes.chunks(size) {
            while let Some(request) = reader.read(&mut piece)? {
                requests.push(request);
            }
            assert!(piece.is_empty());
        }
        Ok(requests)
    }

    #[test]
    fn reads_requests_split_anywhere() {
        let stream = b"*1\r\n$4\r\nPING\r\n*0\r\n*-1\r\n\
            *3\r\n$0\r\n\r\n$02\r\n\r\n\r\n$5\r\n*1\r\n$\r\n*1\r\n$1\r\nx\r\n";
        let expected: Vec<Request> = vec![
            vec![b"PING".to_vec()],
            vec![vec![], b"\r\n".to_vec(), b"*1\r\n$".to_vec()],
            vec![b"x".to_vec()],
        ];
        for size in 1..=stream.len() {
            assert_eq!(read_all(stream, size).as_ref(), Ok(&expected), "{size}");
        }
    }

    #[test]
    fn rejects_invalid_input_at_the_first_wrong_byte() {
        use RequestError::*;
        // The last byte of each input is the first wrong one.
        let cases: &[(&[u8], RequestError)] = &[
            (b"P", ExpectedArray(b'P')),
            (b"\r", ExpectedArray(b'\r')),
            (b"$", ExpectedArray(b'$')),
            (b"*1\r\n$1\r\nx\r\n+", ExpectedArray(b'+')),
            (b"*1\r\n:", ExpectedBulkString(b':')),
            (b"*1\r\n*", ExpectedBulkString(b'*')),
            (b"*2\r\n$1\r\nx\r\n+", ExpectedBulkString(b'+')),
            (b"*\r", InvalidArrayLength),
            (b"*+", InvalidArrayLength),
            (b"*1x", InvalidArrayLength),
            (b"*-2", InvalidArrayLength),
            (b"*-\r", InvalidArrayLength),
            (b"*-11", InvalidArrayLength),
            (b"*9223372036854775808", InvalidArrayLength),
            (b"*18446744073709551620", InvalidArrayLength),
            (b"*1\rx", ExpectedCrlf),
            (b"*-1\rx", ExpectedCrlf),
            (b"*1\r\n$\r", InvalidBulkLength),
            (b"*1\r\n$-", InvalidBulkLength),
            (b"*1\r\n$1-", InvalidBulkLength),
            (b"*1\r\n$536870913", InvalidBulkLength),
            (b"*1\r\n$1\rx", ExpectedCrlf),
            (b"*1\r\n$1\r\nxy", ExpectedCrlf),
            (b"*1\r\n$1\r\nx\ry", ExpectedCrlf),
            (b"*1\r\n$0\r\nx", ExpectedCrlf),
        ];
        for (bytes, expected) in cases {
            let input = bytes.escape_ascii();
            let before = &bytes[..bytes.len() - 1];
            assert!(read_all(before, usize::MAX).is_ok(), "{input}");
            assert_eq!(read_all(bytes, usize::MAX), Err(*expected), "{input}");
            assert_eq!(read_all(bytes, 1), Err(*expected), "{input}");
        }
    }

    #[test]
    fn declared_sizes_do_not_allocate() {
        let mut reader = RequestReader::default();
        let mut input = &b"*9223372036854775807\r\n$536870912\r\nabc"[..];
        assert_eq!(reader.read(&mut input), Ok(None));
        assert!(reader.parts.capacity() < 100);
        assert!(reader.bulk.capacity() < 100);
    }

    #[test]
    fn bulk_strings_grow_without_exceeding_their_length() {
        const LEN: usize = 1_000_003;
        let mut reader = RequestReader::default();
        let header = format!("*1\r\n${LEN}\r\n");
        assert_eq!(reader.read(&mut header.as_bytes()), Ok(None));
        let mut reallocations = 0;
        for received in 1..=LEN {
            let before = reader.bulk.capacity();
            assert_eq!(reader.read(&mut &b"x"[..]), Ok(None));
            let after = reader.bulk.capacity();
            reallocations += usize::from(before != after);
            assert!(after <= LEN.min(2 * received));
        }
        assert!(reallocations < 30, "{reallocations}");
        let request = reader.read(&mut &b"\r\n"[..]).unwrap().unwrap();
        assert_eq!(request, [vec![b'x'; LEN]]);
        assert_eq!(reader.bulk.capacity(), 0);
    }

    /// With quadratic work this would not finish in any reasonable time.
    #[test]
    fn many_elements_byte_by_byte() {
        const COUNT: usize = 300_000;
        let mut stream = format!("*{COUNT}\r\n").into_bytes();
        stream.extend_from_slice(&b"$1\r\nx\r\n".repeat(COUNT));
        let requests = read_all(&stream, 1).unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].len(), COUNT);
    }
}
