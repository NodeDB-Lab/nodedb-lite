use std::ffi::{CStr, CString};
use std::os::raw::c_char;

use nodedb_lite_ffi::*;

/// Closing a handle with active sync must not crash.
///
/// A sync task torn down with the runtime crashed the process. Close now
/// stops the database's tasks first.
///
/// Sync points at a local TCP listener and the test waits for the accept, so
/// the task has provably reached the connect path before the close. Closing
/// before the task is ever polled would test nothing.
#[test]
fn close_with_active_sync_does_not_crash() {
    unsafe {
        for _ in 0..10 {
            let path = CString::new(":memory:").unwrap();
            let handle = nodedb_open(path.as_ptr(), std::ptr::null());
            assert!(!handle.is_null());

            // Reachable endpoint: plain TCP listener. The client connects and
            // starts the WebSocket handshake, then stalls waiting for our
            // (never sent) response — the mid-connect state that crashed.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let url = CString::new(url).unwrap();
            let jwt = CString::new("some-jwt").unwrap();
            let rc = nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr());
            assert_eq!(rc, NODEDB_OK);

            listener.set_nonblocking(true).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut accepted = false;
            while std::time::Instant::now() < deadline {
                if listener.accept().is_ok() {
                    accepted = true;
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert!(accepted, "sync task never reached the connect path");

            nodedb_close(handle);
        }
    }
}

/// `nodedb_stop_sync` quiesces sync without closing the handle.
///
/// A second stop reports no task.
#[test]
fn stop_sync_quiesces_and_handle_stays_usable() {
    unsafe {
        let path = CString::new(":memory:").unwrap();
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let url = CString::new("ws://127.0.0.1:1").unwrap();
        let jwt = CString::new("some-jwt").unwrap();
        let rc = nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr());
        assert_eq!(rc, NODEDB_OK);

        // Stopping returns OK and does not invalidate the handle.
        let rc = nodedb_stop_sync(handle);
        assert_eq!(rc, NODEDB_OK);

        // Second stop: no sync task left.
        let rc = nodedb_stop_sync(handle);
        assert_eq!(rc, NODEDB_ERR_FAILED);

        // Handle still works after stop.
        let coll = CString::new("notes").unwrap();
        let body = CString::new(r#"{"id":"n1","fields":{"title":{"String":"Hello"}}}"#).unwrap();
        let rc = nodedb_document_put(handle, coll.as_ptr(), body.as_ptr(), std::ptr::null_mut());
        assert_eq!(rc, NODEDB_OK);

        nodedb_close(handle);
    }
}

/// A second `nodedb_start_sync` on a running handle must be rejected, not
/// silently detach the running loop (which would make it unstoppable).
#[test]
fn second_start_sync_is_rejected() {
    unsafe {
        let path = CString::new(":memory:").unwrap();
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let url = CString::new("ws://127.0.0.1:1").unwrap();
        let jwt = CString::new("some-jwt").unwrap();
        let rc = nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr());
        assert_eq!(rc, NODEDB_OK);

        // Second start while the first is still running: rejected, with a
        // reason the embedder can read.
        let rc = nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr());
        assert_eq!(rc, NODEDB_ERR_FAILED);
        let err = nodedb_last_error(handle);
        assert!(!err.is_null(), "the rejection must record a reason");
        let msg = CStr::from_ptr(err).to_str().unwrap();
        assert!(msg.contains("already running"), "unexpected reason: {msg}");
        nodedb_free_string(err);

        // After a stop, starting again succeeds.
        let rc = nodedb_stop_sync(handle);
        assert_eq!(rc, NODEDB_OK);
        let rc = nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr());
        assert_eq!(rc, NODEDB_OK);

        nodedb_close(handle);
    }
}

#[test]
fn start_and_stop_sync_reject_null_and_invalid_utf8_with_error() {
    let path = CString::new(":memory:").unwrap();
    unsafe {
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let url = CString::new("ws://127.0.0.1:1").unwrap();
        let jwt = CString::new("some-jwt").unwrap();
        let invalid_utf8 = [0xff_u8, 0x00];

        assert_eq!(
            nodedb_start_sync(std::ptr::null_mut(), url.as_ptr(), jwt.as_ptr()),
            NODEDB_ERR_NULL
        );
        let err = nodedb_last_error(std::ptr::null_mut());
        assert!(!err.is_null());
        nodedb_free_string(err);

        assert_eq!(
            nodedb_start_sync(handle, std::ptr::null(), jwt.as_ptr()),
            NODEDB_ERR_NULL
        );
        let err = nodedb_last_error(handle);
        assert!(!err.is_null());
        assert!(CStr::from_ptr(err).to_str().unwrap().contains("url"));
        nodedb_free_string(err);

        assert_eq!(
            nodedb_start_sync(handle, url.as_ptr(), std::ptr::null()),
            NODEDB_ERR_NULL
        );
        let err = nodedb_last_error(handle);
        assert!(!err.is_null());
        assert!(CStr::from_ptr(err).to_str().unwrap().contains("jwt_token"));
        nodedb_free_string(err);

        assert_eq!(
            nodedb_start_sync(handle, invalid_utf8.as_ptr().cast(), jwt.as_ptr()),
            NODEDB_ERR_UTF8
        );
        assert_eq!(
            nodedb_start_sync(handle, url.as_ptr(), invalid_utf8.as_ptr().cast()),
            NODEDB_ERR_UTF8
        );

        assert_eq!(nodedb_stop_sync(std::ptr::null_mut()), NODEDB_ERR_NULL);
        let err = nodedb_last_error(std::ptr::null_mut());
        assert!(!err.is_null());
        nodedb_free_string(err);

        nodedb_close(handle);
    }
}

#[test]
fn sync_state_and_faults_without_active_sync() {
    let path = CString::new(":memory:").unwrap();
    unsafe {
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let mut state: i32 = -1;
        assert_eq!(nodedb_sync_state(handle, &mut state), NODEDB_OK);
        assert_eq!(state, 0);

        let mut out_json: *mut c_char = std::ptr::null_mut();
        assert_eq!(nodedb_sync_faults(handle, &mut out_json), NODEDB_OK);
        assert!(!out_json.is_null());
        assert_eq!(CStr::from_ptr(out_json).to_str().unwrap(), "[]");
        nodedb_free_string(out_json);

        assert_eq!(
            nodedb_sync_state(std::ptr::null_mut(), &mut state),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_sync_state(handle, std::ptr::null_mut()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_sync_faults(std::ptr::null_mut(), &mut out_json),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_sync_faults(handle, std::ptr::null_mut()),
            NODEDB_ERR_NULL
        );

        nodedb_close(handle);
    }
}

#[test]
fn update_sync_token_fail_closed_and_active_sync() {
    let path = CString::new(":memory:").unwrap();
    unsafe {
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let empty = CString::new("").unwrap();
        let spaces = CString::new("   ").unwrap();
        let fresh = CString::new("fresh-jwt-token").unwrap();
        let invalid_utf8 = [0xff_u8, 0x00];

        assert_eq!(
            nodedb_update_sync_token(std::ptr::null_mut(), fresh.as_ptr()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_update_sync_token(handle, std::ptr::null()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_update_sync_token(handle, invalid_utf8.as_ptr().cast()),
            NODEDB_ERR_UTF8
        );
        assert_eq!(
            nodedb_update_sync_token(handle, empty.as_ptr()),
            NODEDB_ERR_FAILED
        );
        let err = nodedb_last_error(handle);
        assert!(!err.is_null());
        assert!(CStr::from_ptr(err).to_str().unwrap().contains("empty"));
        nodedb_free_string(err);

        assert_eq!(
            nodedb_update_sync_token(handle, spaces.as_ptr()),
            NODEDB_ERR_FAILED
        );
        // No active sync client yet.
        assert_eq!(
            nodedb_update_sync_token(handle, fresh.as_ptr()),
            NODEDB_ERR_FAILED
        );

        let url = CString::new("ws://127.0.0.1:1").unwrap();
        let initial = CString::new("initial-jwt").unwrap();
        assert_eq!(
            nodedb_start_sync(handle, url.as_ptr(), initial.as_ptr()),
            NODEDB_OK
        );

        // Empty token remains fail-closed even when sync is active.
        assert_eq!(
            nodedb_update_sync_token(handle, empty.as_ptr()),
            NODEDB_ERR_FAILED
        );
        assert_eq!(nodedb_update_sync_token(handle, fresh.as_ptr()), NODEDB_OK);

        let mut state: i32 = -1;
        assert_eq!(nodedb_sync_state(handle, &mut state), NODEDB_OK);
        assert!((0..=3).contains(&state));

        let mut faults_json: *mut c_char = std::ptr::null_mut();
        assert_eq!(nodedb_sync_faults(handle, &mut faults_json), NODEDB_OK);
        assert!(!faults_json.is_null());
        let json = CStr::from_ptr(faults_json).to_str().unwrap();
        assert!(json.starts_with('[') && json.ends_with(']'));
        nodedb_free_string(faults_json);

        assert_eq!(nodedb_stop_sync(handle), NODEDB_OK);
        assert_eq!(nodedb_sync_state(handle, &mut state), NODEDB_OK);
        assert_eq!(state, 0);

        nodedb_close(handle);
    }
}

#[test]
fn sync_subscribe_and_unsubscribe_shape() {
    let path = CString::new(":memory:").unwrap();
    unsafe {
        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        let bad_json = CString::new("{not valid json").unwrap();
        assert_eq!(
            nodedb_sync_subscribe_shape(handle, bad_json.as_ptr()),
            NODEDB_ERR_FAILED
        );

        let empty_id_shape = CString::new(
            r#"{"shape_id":"","tenant_id":1,"shape_type":{"document":{"collection":"notes","predicate":[]}},"description":"bad"}"#,
        )
        .unwrap();
        assert_eq!(
            nodedb_sync_subscribe_shape(handle, empty_id_shape.as_ptr()),
            NODEDB_ERR_FAILED
        );

        let shape = CString::new(
            r#"{"shape_id":"notes-all","tenant_id":1,"shape_type":{"document":{"collection":"notes","predicate":[]}},"description":"all notes"}"#,
        )
        .unwrap();
        let shape_id = CString::new("notes-all").unwrap();
        let empty_id = CString::new("").unwrap();

        assert_eq!(
            nodedb_sync_subscribe_shape(handle, shape.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_sync_unsubscribe_shape(handle, empty_id.as_ptr()),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_sync_unsubscribe_shape(handle, shape_id.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_sync_unsubscribe_shape(handle, shape_id.as_ptr()),
            NODEDB_ERR_NOT_FOUND
        );

        let url = CString::new("ws://127.0.0.1:1").unwrap();
        let jwt = CString::new("some-jwt").unwrap();
        assert_eq!(
            nodedb_start_sync(handle, url.as_ptr(), jwt.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_sync_subscribe_shape(handle, shape.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_sync_unsubscribe_shape(handle, shape_id.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(nodedb_stop_sync(handle), NODEDB_OK);

        nodedb_close(handle);
    }
}

#[test]
fn set_and_clear_auth_context_validate_inputs() {
    let path = CString::new(":memory:").unwrap();
    let valid_auth = CString::new(
        r#"{"sub":"u1","org_id":"org-a","roles":["editor"],"permissions":["read"],"act":"bot","impersonated_by":"admin","custom":{"region":"eu-west"}}"#,
    )
    .unwrap();
    let bad_json = CString::new("{invalid json").unwrap();
    let invalid_utf8 = [0xff_u8, 0x00];

    unsafe {
        assert_eq!(
            nodedb_set_auth_context(std::ptr::null_mut(), valid_auth.as_ptr()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_clear_auth_context(std::ptr::null_mut()),
            NODEDB_ERR_NULL
        );

        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        assert_eq!(
            nodedb_set_auth_context(handle, std::ptr::null()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_set_auth_context(handle, invalid_utf8.as_ptr().cast()),
            NODEDB_ERR_UTF8
        );
        assert_eq!(
            nodedb_set_auth_context(handle, bad_json.as_ptr()),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_set_auth_context(handle, valid_auth.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(nodedb_clear_auth_context(handle), NODEDB_OK);

        nodedb_close(handle);
    }
}

#[test]
fn set_and_remove_rls_policy_with_auth_context() {
    let path = CString::new(":memory:").unwrap();
    let collection = CString::new("notes").unwrap();
    let empty = CString::new("").unwrap();
    let valid_auth = CString::new(r#"{"sub":"u1","org_id":"org-a"}"#).unwrap();
    let valid_policy = CString::new(
        r#"{"id":"notes_rls","collection":"notes","using_expr":"org_id = $auth.org_id AND owner_id = $auth.id"}"#,
    )
    .unwrap();
    let policy_id = CString::new("notes_rls").unwrap();
    let default_policy = CString::new(r#"{"using_expr":"org_id = $auth.org_id"}"#).unwrap();
    let mismatched = CString::new(
        r#"{"id":"other_rls","collection":"other","using_expr":"org_id = $auth.org_id"}"#,
    )
    .unwrap();
    let bad_json = CString::new("{invalid json").unwrap();
    let invalid_utf8 = [0xff_u8, 0x00];

    unsafe {
        assert_eq!(
            nodedb_set_rls_policy(
                std::ptr::null_mut(),
                collection.as_ptr(),
                valid_policy.as_ptr()
            ),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_remove_rls_policy(std::ptr::null_mut(), collection.as_ptr()),
            NODEDB_ERR_NULL
        );

        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        assert_eq!(
            nodedb_set_rls_policy(handle, std::ptr::null(), valid_policy.as_ptr()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), std::ptr::null()),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, invalid_utf8.as_ptr().cast(), valid_policy.as_ptr()),
            NODEDB_ERR_UTF8
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, empty.as_ptr(), valid_policy.as_ptr()),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), bad_json.as_ptr()),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), mismatched.as_ptr()),
            NODEDB_ERR_FAILED
        );

        assert_eq!(
            nodedb_set_auth_context(handle, valid_auth.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), valid_policy.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_remove_rls_policy(handle, collection.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_remove_rls_policy(handle, collection.as_ptr()),
            NODEDB_ERR_NOT_FOUND
        );

        // Policy ID removal and omitted id/collection/ops defaults.
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), valid_policy.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_remove_rls_policy(handle, policy_id.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_set_rls_policy(handle, collection.as_ptr(), default_policy.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_remove_rls_policy(handle, collection.as_ptr()),
            NODEDB_OK
        );
        assert_eq!(nodedb_clear_auth_context(handle), NODEDB_OK);

        nodedb_close(handle);
    }
}
