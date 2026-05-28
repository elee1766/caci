//! C FFI bindings for the CACI content-addressed blob store.
//!
//! This crate exposes an opaque `CaciStore` handle and a flat C API for
//! `get`, `put`, `has`, `delete`, and `store` operations. It builds as
//! both a shared library (`libcaci.so`) and a static library (`libcaci.a`).

use std::ffi::CStr;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::sync::Arc;

use caci_store::{BlobStore, Key};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest, StoreRequest};

mod config;

// ---------------------------------------------------------------------------
// Error codes
// ---------------------------------------------------------------------------

/// FFI result codes.
#[repr(i32)]
pub enum CaciResult {
    /// Success.
    Ok = 0,
    /// Blob not found (for `get`/`delete`).
    NotFound = 1,
    /// I/O or internal error.
    Error = -1,
    /// Null pointer argument.
    NullPointer = -2,
    /// Invalid argument (e.g., bad UTF-8 in path).
    InvalidArgument = -3,
}

// ---------------------------------------------------------------------------
// Opaque handle
// ---------------------------------------------------------------------------

/// Opaque store handle. Created by `caci_store_open`, freed by `caci_store_close`.
pub struct CaciStore {
    inner: Arc<dyn BlobStore + Send + Sync>,
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

/// Open a CACI store from a store directory.
///
/// Loads `<store_dir>/caci.yaml` if present, otherwise uses defaults.
/// Returns a handle via `*out`, or a negative error code on failure.
///
/// # Safety
/// `store_dir` must be a valid null-terminated UTF-8 string.
/// `out` must be a valid pointer to a `*mut CaciStore`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_store_open(
    store_dir: *const c_char,
    out: *mut *mut CaciStore,
) -> i32 {
    if store_dir.is_null() || out.is_null() {
        return CaciResult::NullPointer as i32;
    }

    let dir_str = match unsafe { CStr::from_ptr(store_dir) }.to_str() {
        Ok(s) => s,
        Err(_) => return CaciResult::InvalidArgument as i32,
    };
    let base_dir = PathBuf::from(dir_str);

    let cfg = match config::load_config(&base_dir) {
        Ok(c) => c,
        Err(_) => return CaciResult::Error as i32,
    };

    let store = match config::build_store(&cfg, &base_dir) {
        Ok(s) => s,
        Err(_) => return CaciResult::Error as i32,
    };

    let handle = Box::new(CaciStore {
        inner: Arc::from(store),
    });
    unsafe { *out = Box::into_raw(handle) };
    CaciResult::Ok as i32
}

/// Close and free a CACI store handle.
///
/// # Safety
/// `store` must be a handle returned by `caci_store_open`, or null (no-op).
/// Must not be used after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_store_close(store: *mut CaciStore) {
    if !store.is_null() {
        drop(unsafe { Box::from_raw(store) });
    }
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

/// Retrieve a blob by key.
///
/// On success, `*out_data` is set to a heap-allocated buffer containing the
/// blob data and `*out_len` is set to its length. The caller must free the
/// buffer with `caci_free`.
///
/// Returns 0 on success, 1 if not found, or a negative error code.
///
/// # Safety
/// All pointer arguments must be valid. `key` must point to exactly 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_get(
    store: *const CaciStore,
    key: *const [u8; 32],
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if store.is_null() || key.is_null() || out_data.is_null() || out_len.is_null() {
        return CaciResult::NullPointer as i32;
    }
    let store = unsafe { &*store };
    let key: &Key = unsafe { &*key };

    match store.inner.get(&GetRequest::new(key)) {
        Ok(Some(data)) => {
            let len = data.len();
            let buf = data.to_vec().into_boxed_slice();
            let ptr = Box::into_raw(buf) as *mut u8;
            unsafe {
                *out_data = ptr;
                *out_len = len;
            }
            CaciResult::Ok as i32
        }
        Ok(None) => CaciResult::NotFound as i32,
        Err(_) => CaciResult::Error as i32,
    }
}

/// Check whether a blob exists.
///
/// Returns 0 and sets `*out` to 1 (exists) or 0 (not found).
/// Returns a negative error code on I/O failure.
///
/// # Safety
/// All pointer arguments must be valid. `key` must point to exactly 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_has(
    store: *const CaciStore,
    key: *const [u8; 32],
    out: *mut i32,
) -> i32 {
    if store.is_null() || key.is_null() || out.is_null() {
        return CaciResult::NullPointer as i32;
    }
    let store = unsafe { &*store };
    let key: &Key = unsafe { &*key };

    match store.inner.has(&HasRequest::new(key)) {
        Ok(exists) => {
            unsafe { *out = exists as i32 };
            CaciResult::Ok as i32
        }
        Err(_) => CaciResult::Error as i32,
    }
}

/// Store a blob with a known key.
///
/// The store verifies that `hash(data) == key`. Returns 0 on success.
///
/// # Safety
/// All pointer arguments must be valid. `key` must point to 32 bytes.
/// `data` must point to `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_put(
    store: *const CaciStore,
    key: *const [u8; 32],
    data: *const u8,
    len: usize,
) -> i32 {
    if store.is_null() || key.is_null() || (data.is_null() && len > 0) {
        return CaciResult::NullPointer as i32;
    }
    let store = unsafe { &*store };
    let key: &Key = unsafe { &*key };
    let data = if len == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, len) }
    };

    match store.inner.put(&PutRequest::new(key, data)) {
        Ok(()) => CaciResult::Ok as i32,
        Err(_) => CaciResult::Error as i32,
    }
}

/// Store a blob, computing its content hash. Returns the key via `*out_key`.
///
/// # Safety
/// All pointer arguments must be valid. `data` must point to `len` bytes.
/// `out_key` must point to a 32-byte buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_store(
    store: *const CaciStore,
    data: *const u8,
    len: usize,
    out_key: *mut [u8; 32],
) -> i32 {
    if store.is_null() || (data.is_null() && len > 0) || out_key.is_null() {
        return CaciResult::NullPointer as i32;
    }
    let store = unsafe { &*store };
    let data = if len == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, len) }
    };

    match store.inner.store(&StoreRequest::new(data)) {
        Ok(key) => {
            unsafe { *out_key = key };
            CaciResult::Ok as i32
        }
        Err(_) => CaciResult::Error as i32,
    }
}

/// Delete a blob by key.
///
/// Returns 0 on success (deleted), 1 if not found, or negative on error.
///
/// # Safety
/// All pointer arguments must be valid. `key` must point to 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_delete(
    store: *const CaciStore,
    key: *const [u8; 32],
) -> i32 {
    if store.is_null() || key.is_null() {
        return CaciResult::NullPointer as i32;
    }
    let store = unsafe { &*store };
    let key: &Key = unsafe { &*key };

    match store.inner.delete(&DeleteRequest::new(key)) {
        Ok(true) => CaciResult::Ok as i32,
        Ok(false) => CaciResult::NotFound as i32,
        Err(_) => CaciResult::Error as i32,
    }
}

/// Compute the BLAKE3 hash of data. Returns the key via `*out_key`.
///
/// This is a pure function — it does not access the store.
///
/// # Safety
/// `data` must point to `len` bytes. `out_key` must point to a 32-byte buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_hash(
    data: *const u8,
    len: usize,
    out_key: *mut [u8; 32],
) -> i32 {
    if (data.is_null() && len > 0) || out_key.is_null() {
        return CaciResult::NullPointer as i32;
    }
    let data = if len == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, len) }
    };
    let key = caci_store::hash(data);
    unsafe { *out_key = key };
    CaciResult::Ok as i32
}

/// Free a buffer returned by `caci_get`.
///
/// # Safety
/// `ptr` must be a pointer returned by `caci_get`, or null (no-op).
/// `len` must be the length that was returned alongside `ptr`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn caci_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        drop(unsafe { Box::from_raw(std::slice::from_raw_parts_mut(ptr, len)) });
    }
}
