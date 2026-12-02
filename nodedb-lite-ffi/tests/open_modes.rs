// SPDX-License-Identifier: Apache-2.0

//! `nodedb_open_existing` and `nodedb_open_read_only`.

use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::path::PathBuf;

use nodedb_lite_ffi::*;

/// A fresh path under the system temp directory. The directory is removed
/// on drop.
struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "nodedb-ffi-open-modes-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create scratch dir");
        Self(dir)
    }

    fn store(&self) -> CString {
        CString::new(self.0.join("store").to_str().expect("utf-8 path")).expect("path")
    }

    fn is_empty(&self) -> bool {
        std::fs::read_dir(&self.0)
            .expect("read dir")
            .next()
            .is_none()
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

unsafe fn last_error() -> String {
    let raw = unsafe { nodedb_last_error(std::ptr::null_mut()) };
    assert!(!raw.is_null(), "a failure records a reason");
    let message = unsafe { CStr::from_ptr(raw) }
        .to_str()
        .expect("utf-8 error")
        .to_owned();
    unsafe { nodedb_free_string(raw) };
    message
}

#[test]
fn missing_store_opens_neither_existing_nor_read_only_and_creates_nothing() {
    let scratch = ScratchDir::new("missing");
    let path = scratch.store();
    let plaintext = CString::new("").expect("passphrase");
    let secret = CString::new("ffi-secret").expect("passphrase");
    for passphrase in [&plaintext, &secret] {
        unsafe {
            let handle = nodedb_open_existing(path.as_ptr(), 0, passphrase.as_ptr());
            assert!(handle.is_null());
            assert!(last_error().contains("no database exists"));

            let handle = nodedb_open_read_only(path.as_ptr(), 0, passphrase.as_ptr());
            assert!(handle.is_null());
            assert!(last_error().contains("no database exists"));
        }
    }
    assert!(scratch.is_empty(), "no directory, file or salt sidecar");
}

#[test]
fn memory_store_refuses_existing_and_read_only_modes() {
    let path = CString::new(":memory:").expect("path");
    unsafe {
        assert!(nodedb_open_existing(path.as_ptr(), 0, std::ptr::null()).is_null());
        assert!(last_error().contains(":memory:"));
        assert!(nodedb_open_read_only(path.as_ptr(), 0, std::ptr::null()).is_null());
        assert!(last_error().contains(":memory:"));
    }
}

#[test]
fn read_only_handle_reads_and_refuses_writes() {
    let scratch = ScratchDir::new("read-only");
    let path = scratch.store();
    let passphrase = CString::new("").expect("passphrase");
    let collection = CString::new("notes").expect("collection");
    let id = CString::new("n1").expect("id");
    let body = CString::new(r#"{"id":"n1","fields":{"title":{"String":"Hello"}}}"#).expect("body");
    unsafe {
        let writer = nodedb_open(path.as_ptr(), passphrase.as_ptr());
        assert!(!writer.is_null());
        let rc = nodedb_document_put(
            writer,
            collection.as_ptr(),
            body.as_ptr(),
            std::ptr::null_mut(),
        );
        assert_eq!(rc, NODEDB_OK);
        assert_eq!(nodedb_flush(writer), NODEDB_OK);
        nodedb_close(writer);

        let reader = nodedb_open_read_only(path.as_ptr(), 0, passphrase.as_ptr());
        assert!(!reader.is_null());
        let mut out: *mut c_char = std::ptr::null_mut();
        let rc = nodedb_document_get(reader, collection.as_ptr(), id.as_ptr(), &mut out);
        assert_eq!(rc, NODEDB_OK);
        assert!(
            CStr::from_ptr(out)
                .to_str()
                .expect("json")
                .contains("Hello")
        );
        nodedb_free_string(out);

        let rc = nodedb_document_put(
            reader,
            collection.as_ptr(),
            body.as_ptr(),
            std::ptr::null_mut(),
        );
        assert_eq!(rc, NODEDB_ERR_FAILED);
        assert!(last_error().contains("read-only"));
        assert_eq!(nodedb_flush(reader), NODEDB_ERR_FAILED);
        assert!(last_error().contains("read-only"));
        nodedb_close(reader);

        let existing = nodedb_open_existing(path.as_ptr(), 0, passphrase.as_ptr());
        assert!(!existing.is_null());
        let rc = nodedb_document_delete(existing, collection.as_ptr(), id.as_ptr());
        assert_eq!(rc, NODEDB_OK);
        nodedb_close(existing);
    }
}
