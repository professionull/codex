use super::acquire_thread_input_admission;
use crate::thread_state::PendingThreadUnloads;
use codex_protocol::ThreadId;
use std::sync::Arc;
use tokio::sync::Semaphore;

#[tokio::test]
async fn admitted_input_holds_unload_gate_until_core_admission_finishes() {
    let thread_id = ThreadId::new();
    let permit = Arc::new(Semaphore::new(1));
    let pending_unloads = Arc::new(PendingThreadUnloads::default());
    let input_admission = acquire_thread_input_admission(&permit, &pending_unloads, thread_id)
        .await
        .expect("input should win admission");

    let unload_permit = Arc::clone(&permit);
    let unload = tokio::spawn(async move {
        unload_permit
            .acquire_owned()
            .await
            .expect("unload gate should stay open")
    });
    tokio::task::yield_now().await;
    assert!(!unload.is_finished());

    drop(input_admission);
    drop(unload.await.expect("unload waiter should finish"));
}

#[tokio::test]
async fn pending_unload_refuses_new_input_after_unload_wins_gate() {
    let thread_id = ThreadId::new();
    let permit = Semaphore::new(1);
    let pending_unloads = PendingThreadUnloads::default();
    pending_unloads.lock().await.insert(thread_id);

    let error = acquire_thread_input_admission(&permit, &pending_unloads, thread_id)
        .await
        .expect_err("pending unload should win admission");

    assert_eq!(
        error.message,
        format!("thread {thread_id} is closing; retry input after the thread is closed")
    );
}

#[tokio::test]
async fn dropped_subtree_lease_synchronously_releases_logical_pending_state() {
    let thread_id = ThreadId::new();
    let pending_unloads = PendingThreadUnloads::default();
    let lease = pending_unloads.lock().await.reserve_subtree(&[thread_id]);
    assert!(pending_unloads.lock().await.contains(&thread_id));

    drop(lease);

    assert!(!pending_unloads.lock().await.contains(&thread_id));
}
