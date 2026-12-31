//! A bounds-checked reader of the requests of `rations_call`.
//!
//! A request is a run of primitives, all integers little-endian: `u8`, `u16`, `u32`, `u64`,
//! `i64`, `f64` (8 bytes, IEEE 754), and "bytes" (a `u32` length, then that many bytes). A
//! string is bytes that must be UTF-8. Every read checks what is left: a request that is too
//! short, a string that is not UTF-8 and a request with bytes left over are errors with a text,
//! never a panic.
//!
//! ```
//! use rations_ffi::request::Reader;
//!
//! let mut request = Vec::new();
//! request.extend_from_slice(&3u32.to_le_bytes());
//! request.extend_from_slice(b"key");
//! request.push(7);
//! let mut reader = Reader::new(&request);
//! assert_eq!(reader.str()?, "key");
//! assert_eq!(reader.u8()?, 7);
//! reader.finish()?;
//! assert!(Reader::new(&request[..5]).str().is_err(), "a short request is an error");
//! # Ok::<(), String>(())
//! ```

/// A cursor over the bytes of one request.
#[derive(Debug)]
pub struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    /// A reader at the start of `request`.
    pub fn new(request: &'a [u8]) -> Reader<'a> {
        Reader { rest: request }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.rest.len() < n {
            return Err(format!(
                "the request is too short: {n} bytes wanted, {} left",
                self.rest.len()
            ));
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let mut out = [0u8; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    /// Reads a `u8`.
    pub fn u8(&mut self) -> Result<u8, String> {
        Ok(self.array::<1>()?[0])
    }

    /// Reads a `u8` that is 0 or 1.
    pub fn flag(&mut self) -> Result<bool, String> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(format!("a flag is 0 or 1, not {other}")),
        }
    }

    /// Reads a `u16`.
    pub fn u16(&mut self) -> Result<u16, String> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    /// Reads a `u32`.
    pub fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    /// Reads a `u64`.
    pub fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// Reads an `i64`.
    pub fn i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    /// Reads an `f64`.
    pub fn f64(&mut self) -> Result<f64, String> {
        Ok(f64::from_le_bytes(self.array()?))
    }

    /// Reads a length-prefixed byte string.
    pub fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    /// Reads a length-prefixed UTF-8 string.
    pub fn str(&mut self) -> Result<&'a str, String> {
        std::str::from_utf8(self.bytes()?).map_err(|_| "a string is not valid UTF-8".to_owned())
    }

    /// Reads a `u32` count of items. The count is not trusted for an allocation: callers push
    /// as they read, and a count the request cannot hold ends in a "too short" error.
    pub fn count(&mut self) -> Result<usize, String> {
        Ok(self.u32()? as usize)
    }

    /// Fails when bytes are left: a request must be read to its end.
    pub fn finish(&self) -> Result<(), String> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "the request has {} bytes more than its operation reads",
                self.rest.len()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primitives_are_read_in_order() {
        let mut request = vec![9u8];
        request.extend_from_slice(&7u16.to_le_bytes());
        request.extend_from_slice(&8u32.to_le_bytes());
        request.extend_from_slice(&9u64.to_le_bytes());
        request.extend_from_slice(&(-10i64).to_le_bytes());
        request.extend_from_slice(&1.5f64.to_le_bytes());
        request.extend_from_slice(&2u32.to_le_bytes());
        request.extend_from_slice(b"ab");
        let mut reader = Reader::new(&request);
        assert_eq!(reader.u8().unwrap(), 9);
        assert_eq!(reader.u16().unwrap(), 7);
        assert_eq!(reader.u32().unwrap(), 8);
        assert_eq!(reader.u64().unwrap(), 9);
        assert_eq!(reader.i64().unwrap(), -10);
        assert_eq!(reader.f64().unwrap(), 1.5);
        assert_eq!(reader.bytes().unwrap(), b"ab");
        reader.finish().unwrap();
    }

    #[test]
    fn short_requests_bad_text_and_leftovers_are_errors() {
        assert!(Reader::new(&[]).u8().is_err());
        assert!(Reader::new(&[1, 2, 3]).u32().is_err());
        // A length that claims more than the request holds.
        assert!(Reader::new(&u32::MAX.to_le_bytes()).bytes().is_err());
        let mut bad = 1u32.to_le_bytes().to_vec();
        bad.push(0xff);
        assert!(Reader::new(&bad).str().is_err());
        assert!(Reader::new(&[2]).flag().is_err());
        assert!(Reader::new(&[1]).finish().is_err());
    }
}
