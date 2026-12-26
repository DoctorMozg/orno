//! Live executor tasks, deferred publications, and cutoff broadcast for [`Driver`](super::Driver).

use std::collections::HashMap;

use tokio::sync::watch;
use tokio::task::{Id, JoinSet};

use super::super::Running;
use super::super::custom_timing::CompletedCall;
use crate::events::NodeFailure;

/// Owns spawned call tasks, their metadata by task ID, and the cutoff signal.
pub(in crate::execution::script_run) struct RunningCalls {
    pub(in crate::execution::script_run) tasks: JoinSet<CompletedCall>,
    pub(super) pending_publications: JoinSet<CompletedCall>,
    pub(in crate::execution::script_run) active: HashMap<Id, Running>,
    undispatched: Option<Box<(Running, NodeFailure)>>,
    agent_cutoff: watch::Sender<Option<String>>,
}

impl RunningCalls {
    pub(super) fn new() -> Self {
        Self {
            tasks: JoinSet::new(),
            pending_publications: JoinSet::new(),
            active: HashMap::new(),
            undispatched: None,
            agent_cutoff: watch::channel(None).0,
        }
    }

    pub(super) fn task_count(&self) -> usize {
        self.tasks.len()
    }

    pub(super) fn has_in_flight_tasks(&self) -> bool {
        !self.tasks.is_empty() || !self.pending_publications.is_empty()
    }

    pub(super) fn is_idle(&self) -> bool {
        self.active.is_empty() && !self.has_in_flight_tasks()
    }

    pub(super) fn stage_undispatched(&mut self, running: Running, failure: NodeFailure) {
        self.undispatched = Some(Box::new((running, failure)));
    }

    pub(super) fn take_undispatched(&mut self) -> Option<(Running, NodeFailure)> {
        self.undispatched.take().map(|boxed| *boxed)
    }

    pub(super) fn subscribe_cutoff(&self) -> watch::Receiver<Option<String>> {
        self.agent_cutoff.subscribe()
    }

    pub(super) fn notify_cutoff(&self, reason: String) {
        self.agent_cutoff.send_replace(Some(reason));
        for task in self
            .active
            .values()
            .filter_map(|running| running.abort_on_cutoff.as_ref())
        {
            task.abort();
        }
    }

    pub(super) fn track(&mut self, id: Id, running: Running) {
        self.active.insert(id, running);
    }

    pub(super) fn defer_publications(&mut self, running: Running, mut completed: CompletedCall) {
        // Cancellation frees the executor slot while the terminal writes keep their order.
        let publications = std::mem::take(&mut completed.publications);
        let publisher = self.pending_publications.spawn(async move {
            publications.settle().await;
            completed
        });
        self.active.insert(publisher.id(), running);
    }

    pub(super) fn remove(&mut self, id: Id) -> Option<Running> {
        self.active.remove(&id)
    }

    pub(super) fn is_custom(&self, id: Id) -> bool {
        self.active
            .get(&id)
            .is_some_and(|running| running.custom_timing.is_some())
    }
}
