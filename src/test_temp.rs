//! Temp base directory shared by unit tests (`src/main.rs`) and the
//! integration tests (`tests/support`, `tests/session_delete.rs`), which pull
//! this file in with `#[path]`. Keep it std-only.
#![allow(dead_code)]

use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;

/// `sun_path` holds 104 bytes on macOS and 108 on Linux; herdr accepts paths of
/// at most 103 bytes (see `fits_unix_socket_path`).
pub const MAX_SOCKET_PATH_LEN: usize = 103;

/// Longest temp-dir path (in bytes) that still leaves room for the longest
/// socket path the tests build under it, which is pinned by
/// `LONGEST_TEST_SOCKET_SUFFIX` and a unit test in `src/main.rs`.
pub const MAX_TEST_TEMP_BASE_LEN: usize = 27;

/// Worst case for the part of a test socket path below the temp base: the
/// longest per-test dir name (`herdr-autodetect-test-` / `herdr-cross-area-test-`)
/// with a 7-digit pid and a 19-digit nanosecond stamp, plus the longest socket
/// file name under the runtime dir.
pub const LONGEST_TEST_SOCKET_SUFFIX: &str =
    "/herdr-autodetect-test-4194304-1700000000000000000/runtime/herdr-client.sock";

/// Chooses the base for `temp`: itself when short enough, else `/tmp`.
pub fn pick_test_temp_base(temp: PathBuf) -> PathBuf {
    if temp.as_os_str().as_bytes().len() > MAX_TEST_TEMP_BASE_LEN {
        return PathBuf::from("/tmp");
    }
    temp
}

/// Base directory for per-test scratch dirs and Unix sockets.
///
/// Honors `TMPDIR` through `std::env::temp_dir()`. When that path is too long
/// to keep socket paths under the `sun_path` limit (for example macOS's
/// `/var/folders/...`, which therefore uses `/tmp`), falls back to `/tmp`.
/// Panics with a message naming `TMPDIR` when the chosen directory is missing.
pub fn test_temp_base() -> PathBuf {
    let temp = std::env::temp_dir();
    let base = pick_test_temp_base(temp.clone());
    assert!(
        base.is_dir(),
        "test temp dir {} is not a directory (TMPDIR={:?}); set TMPDIR to an existing writable directory",
        base.display(),
        std::env::var_os("TMPDIR"),
    );
    base
}
