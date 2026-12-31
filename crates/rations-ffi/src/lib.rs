//! The C API of the Rations engine, for the Go library (cgo) and any other C caller.
//!
//! One engine handle, one entry point ([`rations_call`]: an operation number and a binary
//! request in, see [`call`]; a binary reply out, see [`reply`]) and the calls that free what
//! Rust handed out. This is the only crate of the workspace that uses `unsafe`: raw pointers
//! cross the boundary, and every `unsafe` block says why it is sound. Nothing here panics
//! across the boundary: a panic becomes an error.
//!
//! Ownership: [`rations_engine_new`] gives a handle that [`rations_engine_free`] takes back;
//! a reply buffer or an error string given out by [`rations_call`] is freed with
//! [`rations_buf_free`] or [`rations_string_free`]. [`rations_live_objects`] counts what is
//! still out, so a caller can test that it freed everything.

mod analyzer;
pub mod call;
mod query;
pub mod reply;
pub mod request;

use std::ffi::{c_char, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};

use rations::db::Config;
use rations::engine::Rations;

/// Objects handed to the caller and not yet freed: engines, reply buffers and error strings.
static LIVE: AtomicUsize = AtomicUsize::new(0);

/// A borrowed byte string: `len` bytes at `ptr` (`ptr` may be null when `len` is 0).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct RationsBytes {
    /// First byte.
    pub ptr: *const u8,
    /// Number of bytes.
    pub len: usize,
}

/// A reply owned by Rust: free it with [`rations_buf_free`].
#[repr(C)]
#[derive(Debug)]
pub struct RationsBuf {
    /// First byte (null when there is no reply).
    pub ptr: *mut u8,
    /// Number of bytes.
    pub len: usize,
}

/// An engine handle (opaque to the caller).
pub struct RationsEngine {
    engine: Rations,
}

fn error_string(message: &str) -> *mut c_char {
    // A NUL in a message would end the C string early: cut it out.
    let clean: Vec<u8> = message.bytes().filter(|b| *b != 0).collect();
    match CString::new(clean) {
        Ok(text) => {
            LIVE.fetch_add(1, Ordering::SeqCst);
            text.into_raw()
        }
        Err(_) => ptr::null_mut(),
    }
}

/// Creates an engine over a new in-memory database. Free it with [`rations_engine_free`].
#[no_mangle]
pub extern "C" fn rations_engine_new() -> *mut RationsEngine {
    LIVE.fetch_add(1, Ordering::SeqCst);
    Box::into_raw(Box::new(RationsEngine {
        engine: Rations::new(Config::default()),
    }))
}

/// Creates an engine as [`rations_engine_new`] does, whose analyzers `japanese` and `korean` find their
/// dictionaries in the directory `dictionary_dir` (a path in UTF-8; empty for none).
///
/// Returns null and sets `*err` to the error text (when `err` is not null) if the path is not valid
/// UTF-8. Whether the dictionaries are there is known when an index first needs one.
///
/// # Safety
///
/// `dictionary_dir` must be valid for its `len` bytes (or have a null `ptr` and a `len` of 0); `err`
/// must be null or valid for a write.
#[no_mangle]
pub unsafe extern "C" fn rations_engine_new_with(
    dictionary_dir: RationsBytes,
    err: *mut *mut c_char,
) -> *mut RationsEngine {
    let path: &[u8] = if dictionary_dir.ptr.is_null() || dictionary_dir.len == 0 {
        &[]
    } else {
        // SAFETY: `dictionary_dir.ptr` is non-null and valid for `dictionary_dir.len` bytes by the
        // contract above.
        unsafe { slice::from_raw_parts(dictionary_dir.ptr, dictionary_dir.len) }
    };
    let Ok(path) = std::str::from_utf8(path) else {
        if !err.is_null() {
            // SAFETY: `err` is valid for a write by the contract above.
            unsafe { *err = error_string("the path of the dictionaries is not valid UTF-8") };
        }
        return ptr::null_mut();
    };
    LIVE.fetch_add(1, Ordering::SeqCst);
    Box::into_raw(Box::new(RationsEngine {
        engine: Rations::new(Config {
            dictionary_dir: (!path.is_empty()).then(|| path.into()),
            ..Config::default()
        }),
    }))
}

/// Frees an engine and everything it holds. A null handle is ignored.
///
/// # Safety
///
/// `engine` must be null or a handle from [`rations_engine_new`] or [`rations_engine_new_with`] that
/// was not freed before,
/// and no other call may use it during or after this one.
#[no_mangle]
pub unsafe extern "C" fn rations_engine_free(engine: *mut RationsEngine) {
    if engine.is_null() {
        return;
    }
    // SAFETY: by the contract above, `engine` came from `Box::into_raw` in
    // `rations_engine_new` or `rations_engine_new_with` and is freed once.
    drop(unsafe { Box::from_raw(engine) });
    LIVE.fetch_sub(1, Ordering::SeqCst);
}

/// Runs one typed operation: `op` is its number (the table in `rations.h`), `request` its
/// arguments in the layout `rations.h` gives for that number.
///
/// Returns 0 and fills `out` with the reply. A query timeout returns 2, and other errors return 1.
/// Both set `*err` to the error text when `err` is not null. A null engine or `out`, a null `request.ptr` with a length above 0,
/// an unknown `op` and a request that is short, long or malformed all return 1 with a text.
/// Free the reply with [`rations_buf_free`] and the error with [`rations_string_free`].
///
/// # Safety
///
/// `engine` must be a live handle; `request` must be valid for its `len` bytes (or have a null
/// `ptr` and a `len` of 0); `out` must be valid for a write; `err` must be null or valid for a
/// write.
#[no_mangle]
pub unsafe extern "C" fn rations_call(
    engine: *const RationsEngine,
    op: u32,
    request: RationsBytes,
    out: *mut RationsBuf,
    err: *mut *mut c_char,
) -> i32 {
    if engine.is_null() || out.is_null() || (request.ptr.is_null() && request.len > 0) {
        if !err.is_null() {
            // SAFETY: `err` is non-null and valid for a write by the contract above.
            unsafe { *err = error_string("null argument") };
        }
        return 1;
    }
    // SAFETY: `out` is non-null and valid for a write by the contract above.
    unsafe {
        *out = RationsBuf {
            ptr: ptr::null_mut(),
            len: 0,
        }
    };
    let bytes: &[u8] = if request.len == 0 {
        &[]
    } else {
        // SAFETY: `request.ptr` is non-null and valid for `request.len` bytes by the
        // contract above.
        unsafe { slice::from_raw_parts(request.ptr, request.len) }
    };
    // SAFETY: `engine` is a live handle by the contract above.
    let handle = unsafe { &*engine };
    let ran = catch_unwind(AssertUnwindSafe(|| {
        call::run_with_status(&handle.engine, op, bytes)
    }))
    .unwrap_or_else(|_| Err("internal error: the call panicked".to_owned().into()));
    // SAFETY: `out` is valid for a write and `err` is null or valid for a write, by the
    // contract above.
    unsafe { deliver(ran, out, err) }
}

/// Hands a result to the caller: the reply into `*out` (status 0) or the error text into
/// `*err` when it is not null (status 1, or 2 for a query timeout).
///
/// # Safety
///
/// `out` must be valid for a write; `err` must be null or valid for a write.
unsafe fn deliver(
    ran: Result<Vec<u8>, call::CallError>,
    out: *mut RationsBuf,
    err: *mut *mut c_char,
) -> i32 {
    match ran {
        Ok(reply) => {
            let boxed = reply.into_boxed_slice();
            let len = boxed.len();
            LIVE.fetch_add(1, Ordering::SeqCst);
            // SAFETY: `out` is valid for a write; the pointer is from `Box::into_raw` and is
            // freed by `rations_buf_free` with the same length.
            unsafe {
                *out = RationsBuf {
                    ptr: Box::into_raw(boxed).cast::<u8>(),
                    len,
                }
            };
            0
        }
        Err(error) => {
            if !err.is_null() {
                // SAFETY: `err` is non-null and valid for a write by the contract above.
                unsafe { *err = error_string(&error.message) };
            }
            if error.timeout {
                2
            } else {
                1
            }
        }
    }
}

/// Frees a reply from [`rations_call`]. An empty buffer is ignored.
///
/// # Safety
///
/// `buf` must be a reply that [`rations_call`] gave out and that was not freed before.
#[no_mangle]
pub unsafe extern "C" fn rations_buf_free(buf: RationsBuf) {
    if buf.ptr.is_null() {
        return;
    }
    // SAFETY: `ptr` and `len` came from `Box::<[u8]>::into_raw` in `deliver`, and the
    // buffer is freed once.
    drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(buf.ptr, buf.len)) });
    LIVE.fetch_sub(1, Ordering::SeqCst);
}

/// Frees an error text from [`rations_call`] or [`rations_engine_new_with`]. A null pointer is ignored.
///
/// # Safety
///
/// `text` must be null or a string that one of them gave out and that was not freed before.
#[no_mangle]
pub unsafe extern "C" fn rations_string_free(text: *mut c_char) {
    if text.is_null() {
        return;
    }
    // SAFETY: `text` came from `CString::into_raw` in `error_string` and is freed once.
    drop(unsafe { CString::from_raw(text) });
    LIVE.fetch_sub(1, Ordering::SeqCst);
}

/// How many engines, reply buffers and error strings Rust has handed out and the caller has
/// not freed yet: 0 when everything was freed.
#[no_mangle]
pub extern "C" fn rations_live_objects() -> usize {
    LIVE.load(Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// The live count is global: the tests that check it run one at a time.
    static COUNT: Mutex<()> = Mutex::new(());

    /// A string of a request: its `u32` length and its bytes.
    fn string(text: &str) -> Vec<u8> {
        [&(text.len() as u32).to_le_bytes()[..], text.as_bytes()].concat()
    }

    /// The request of `hash_set` for one field.
    fn one_field(key: &str, field: &str, value: &str) -> Vec<u8> {
        [
            string(key),
            1u32.to_le_bytes().to_vec(),
            string(field),
            string(value),
        ]
        .concat()
    }

    fn typed(engine: *const RationsEngine, op: u32, request: &[u8]) -> Result<Vec<u8>, String> {
        let bytes = RationsBytes {
            ptr: request.as_ptr(),
            len: request.len(),
        };
        let mut out = RationsBuf {
            ptr: ptr::null_mut(),
            len: 0,
        };
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: `engine` is live, `bytes` borrows `request`, and `out` and `err` are valid
        // for writes.
        let status = unsafe { rations_call(engine, op, bytes, &mut out, &mut err) };
        if status == 0 {
            // SAFETY: `out` holds `len` bytes at `ptr` that Rust just gave out.
            let reply = unsafe { slice::from_raw_parts(out.ptr, out.len) }.to_vec();
            // SAFETY: `out` came from `rations_call` and is freed once.
            unsafe { rations_buf_free(out) };
            Ok(reply)
        } else {
            // SAFETY: `err` is a NUL-terminated string that Rust just gave out.
            let message = unsafe { std::ffi::CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned();
            // SAFETY: `err` came from `rations_call` and is freed once.
            unsafe { rations_string_free(err) };
            Err(message)
        }
    }

    /// An engine with `path` as the directory of its dictionaries, or the error text.
    fn engine_with(path: &[u8]) -> Result<*mut RationsEngine, String> {
        let bytes = RationsBytes {
            ptr: path.as_ptr(),
            len: path.len(),
        };
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: `bytes` borrows `path`, and `err` is valid for a write.
        let engine = unsafe { rations_engine_new_with(bytes, &mut err) };
        if !engine.is_null() {
            return Ok(engine);
        }
        // SAFETY: `err` is a NUL-terminated string that Rust just gave out.
        let text = unsafe { std::ffi::CStr::from_ptr(err) };
        let text = text.to_string_lossy().into_owned();
        // SAFETY: `err` came from `rations_engine_new_with` and is freed once.
        unsafe { rations_string_free(err) };
        Err(text)
    }

    /// The terms of `text` with a built-in analyzer: the request of `analyze`.
    #[cfg(feature = "japanese")]
    fn analyze(engine: *const RationsEngine, name: &str, text: &str) -> Result<Vec<u8>, String> {
        typed(
            engine,
            call::op::ANALYZE,
            &[vec![0], string(name), string(text)].concat(),
        )
    }

    /// The directory reaches the engine: without one the error says what to set, with one it names the
    /// folder that is missing there.
    #[cfg(feature = "japanese")]
    #[test]
    fn the_directory_of_the_dictionaries_reaches_the_engine() {
        let _count = COUNT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = rations_live_objects();
        for (path, part) in [
            ("", "dictionary_dir"),
            (
                "/no/dictionaries",
                "/no/dictionaries/lindera-ipadic is missing",
            ),
        ] {
            let engine = engine_with(path.as_bytes()).unwrap();
            let error = analyze(engine, "japanese", "本").unwrap_err();
            assert!(error.contains(part), "{error}");
            // SAFETY: the engine is live and freed once.
            unsafe { rations_engine_free(engine) };
        }
        let error = engine_with(b"/\xff").unwrap_err();
        assert!(error.contains("UTF-8"), "{error}");
        assert_eq!(rations_live_objects(), before);
    }

    #[test]
    fn everything_handed_out_is_freed() {
        let _count = COUNT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = rations_live_objects();
        let engine = rations_engine_new();
        // `ix`: no prefix, filter, score, language, storage option, custom analyzer or priority; one
        // tag field `a`.
        let index = [
            string("ix"),
            0u32.to_le_bytes().to_vec(),
            string(""),
            vec![0],
            string(""),
            0u32.to_le_bytes().to_vec(),
            1u32.to_le_bytes().to_vec(),
            string("a"),
            string(""),
            vec![1],
            0u16.to_le_bytes().to_vec(),
            0u32.to_le_bytes().to_vec(),
            0i64.to_le_bytes().to_vec(),
        ]
        .concat();
        typed(engine, call::op::CREATE_INDEX, &index).unwrap();
        assert!(typed(engine, call::op::CREATE_INDEX, &index).is_err());
        assert!(typed(engine, call::op::HASH_SET, &one_field("k", "a", "x")).is_ok());
        // SAFETY: `engine` is live and freed once.
        unsafe { rations_engine_free(engine) };
        assert_eq!(rations_live_objects(), before);
    }

    #[test]
    fn null_arguments_are_errors_and_null_frees_are_ignored() {
        let _count = COUNT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = RationsBuf {
            ptr: ptr::null_mut(),
            len: 0,
        };
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: a null engine is refused before anything is read; `out` and `err` are valid.
        let status = unsafe {
            rations_call(
                ptr::null(),
                call::op::LIST_INDEXES,
                RationsBytes {
                    ptr: ptr::null(),
                    len: 0,
                },
                &mut out,
                &mut err,
            )
        };
        assert_eq!(status, 1);
        // SAFETY: `err` came from `rations_call` and is freed once; null frees are ignored.
        unsafe {
            rations_string_free(err);
            rations_string_free(ptr::null_mut());
            rations_engine_free(ptr::null_mut());
            rations_buf_free(out);
        }
    }

    #[test]
    fn typed_calls_work_and_everything_they_hand_out_is_freed() {
        let _count = COUNT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = rations_live_objects();
        let engine = rations_engine_new();
        // `exists` of a key: a `u32` length and the key.
        let key = string("k");
        assert_eq!(
            typed(engine, call::op::EXISTS, &key).unwrap(),
            [&[1u8][..], &0i64.to_le_bytes()].concat()
        );
        // Errors: an unknown operation, a short request, a long request.
        assert!(typed(engine, 7, &[])
            .unwrap_err()
            .contains("unknown operation"));
        assert!(typed(engine, call::op::EXISTS, &key[..3]).is_err());
        assert!(typed(engine, call::op::EXISTS, &[key.clone(), vec![0]].concat()).is_err());
        // The engine still works after them.
        assert!(typed(engine, call::op::HASH_SET, &one_field("k", "a", "x")).is_ok());
        assert_eq!(
            typed(engine, call::op::EXISTS, &key).unwrap(),
            [&[1u8][..], &1i64.to_le_bytes()].concat()
        );
        // SAFETY: `engine` is live and freed once.
        unsafe { rations_engine_free(engine) };
        assert_eq!(rations_live_objects(), before);
    }

    #[test]
    fn null_arguments_of_typed_calls_are_errors() {
        let _count = COUNT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = rations_live_objects();
        let engine = rations_engine_new();
        let empty = RationsBytes {
            ptr: ptr::null(),
            len: 0,
        };
        let claims_bytes = RationsBytes {
            ptr: ptr::null(),
            len: 4,
        };
        let mut out = RationsBuf {
            ptr: ptr::null_mut(),
            len: 0,
        };
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: a null engine, a null `out` and a null request with a length are refused
        // before anything is read; the other pointers are valid or null where allowed.
        unsafe {
            assert_eq!(
                rations_call(
                    ptr::null(),
                    call::op::LIST_INDEXES,
                    empty,
                    &mut out,
                    &mut err
                ),
                1
            );
            rations_string_free(err);
            err = ptr::null_mut();
            assert_eq!(
                rations_call(
                    engine,
                    call::op::LIST_INDEXES,
                    empty,
                    ptr::null_mut(),
                    &mut err
                ),
                1
            );
            rations_string_free(err);
            err = ptr::null_mut();
            assert_eq!(
                rations_call(engine, call::op::EXISTS, claims_bytes, &mut out, &mut err),
                1
            );
            rations_string_free(err);
            // A null `err` is allowed: the error is dropped.
            assert_eq!(rations_call(engine, 1, empty, &mut out, ptr::null_mut()), 1);
            // A null request of length 0 is an empty request: `list_indexes` takes none.
            assert_eq!(
                rations_call(engine, call::op::LIST_INDEXES, empty, &mut out, &mut err),
                0
            );
            rations_buf_free(out);
            rations_engine_free(engine);
        }
        assert_eq!(rations_live_objects(), before);
    }

    #[test]
    fn the_header_has_no_command_entry_point() {
        let header = include_str!("../include/rations.h");
        // Every function the header declares, by the name before its first parenthesis.
        let declared: Vec<&str> = header
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '('))
            .filter_map(|word| word.split_once('('))
            .map(|(name, _)| name)
            .filter(|name| name.starts_with("rations_"))
            .collect();
        assert_eq!(
            declared,
            [
                "rations_engine_new",
                "rations_engine_new_with",
                "rations_engine_free",
                "rations_call",
                "rations_buf_free",
                "rations_string_free",
                "rations_live_objects",
            ]
        );
        assert!(!header.contains(&["rations_", "command"].concat()));
        assert!(!header.contains("argv"));
    }

    // ---- source scan below ----

    /// Every source file of the crate and its C header, code and comments, names no command or
    /// option word. The scan stops at its own word lists (the mark above).
    #[test]
    fn no_command_words_in_the_sources() {
        const MARK: &str = "// ---- source scan below ----";
        // Command names, as a whole word in any case.
        const COMMANDS: [&str; 21] = [
            "HSET",
            "HMSET",
            "HSETNX",
            "HGET",
            "HMGET",
            "HGETALL",
            "HDEL",
            "HEXISTS",
            "HLEN",
            "HKEYS",
            "HVALS",
            "HSTRLEN",
            "HINCRBY",
            "HINCRBYFLOAT",
            "HRANDFIELD",
            "HSCAN",
            "PEXPIRE",
            "EXPIREAT",
            "PEXPIREAT",
            "PTTL",
            "rations_command",
        ];
        // Written like this anywhere.
        const TEXTS: [&str; 16] = [
            "FT.",
            "Redis",
            "SORTBY",
            "GROUPBY",
            "WITHCURSOR",
            "WITHSCORES",
            "WITHSORTKEYS",
            "EXPLAINSCORE",
            "NOCONTENT",
            "INFIELDS",
            "INKEYS",
            "MAXTEXTFIELDS",
            "NOOFFSETS",
            "NOHL",
            "NOFIELDS",
            "NOFREQS",
        ];
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut scanned = Vec::new();
        for dir in ["src", "include"] {
            for entry in std::fs::read_dir(root.join(dir)).unwrap() {
                let path = entry.unwrap().path();
                let source = std::fs::read_to_string(&path).unwrap();
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                let text = if name == "lib.rs" {
                    source.split_once(MARK).unwrap().0
                } else {
                    source.as_str()
                };
                for (i, line) in text.lines().enumerate() {
                    let at = format!("{name}:{}: {line}", i + 1);
                    for word in line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
                        assert!(
                            !COMMANDS.iter().any(|c| c.eq_ignore_ascii_case(word)),
                            "the command word {word} in {at}"
                        );
                    }
                    for needle in TEXTS {
                        assert!(!line.contains(needle), "{needle} in {at}");
                    }
                }
                scanned.push(name);
            }
        }
        scanned.sort();
        for file in ["call.rs", "lib.rs", "query.rs", "rations.h", "reply.rs"] {
            assert!(scanned.iter().any(|s| s == file), "{file} was not scanned");
        }
    }
}
