use std::collections::HashMap;
use std::sync::Mutex;

use tokio::sync::oneshot;

#[derive(Default)]
pub(crate) struct PendingInterAgentCommunicationAdmissions {
    pending: Mutex<HashMap<String, oneshot::Sender<()>>>,
}

impl PendingInterAgentCommunicationAdmissions {
    pub(crate) fn register(
        &self,
        submission_id: String,
    ) -> (
        PendingInterAgentCommunicationAdmissionGuard<'_>,
        oneshot::Receiver<()>,
    ) {
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(submission_id.clone(), sender);
        (
            PendingInterAgentCommunicationAdmissionGuard {
                admissions: self,
                submission_id,
                committed: false,
            },
            receiver,
        )
    }

    pub(crate) fn complete(&self, submission_id: &str) {
        let admission_sender = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(submission_id);
        if let Some(sender) = admission_sender {
            let _ = sender.send(());
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    fn remove(&self, submission_id: &str) {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(submission_id);
    }
}

pub(crate) struct PendingInterAgentCommunicationAdmissionGuard<'a> {
    admissions: &'a PendingInterAgentCommunicationAdmissions,
    submission_id: String,
    committed: bool,
}

impl PendingInterAgentCommunicationAdmissionGuard<'_> {
    /// Transfer ownership of the marker to the target session after the
    /// submission has entered its channel. Handler completion removes it.
    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for PendingInterAgentCommunicationAdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.admissions.remove(&self.submission_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_admission_survives_waiter_cancellation_until_handler_completion() {
        let admissions = PendingInterAgentCommunicationAdmissions::default();
        let (pending, receiver) = admissions.register("submission".to_string());
        pending.commit();
        drop(receiver);

        assert!(admissions.has_pending());
        admissions.complete("submission");
        assert!(!admissions.has_pending());
    }

    #[test]
    fn uncommitted_admission_is_removed_when_send_does_not_complete() {
        let admissions = PendingInterAgentCommunicationAdmissions::default();
        let (pending, _receiver) = admissions.register("submission".to_string());
        drop(pending);

        assert!(!admissions.has_pending());
    }
}
