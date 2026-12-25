//! Settlement of admitted external calls.

use super::*;
use crate::script::SettlementDisposition;

#[tokio::test]
async fn duplicate_external_settlements_send_one_reply_without_notifying_the_gate() {
    use tokio::sync::mpsc::{self, error::TryRecvError};

    let memory = Arc::new(InMemorySink::new());
    let fixture = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        memory.clone(),
        ScriptTape::default(),
        &fixture,
        Arc::default(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    let (sender, mut candidates) = mpsc::unbounded_channel();
    let call = |id| {
        let request = AdmissionRequest::command(id, 1, "echo#1").request();
        HostCall::external_with_settlement(fixture_id(id), request, sender.clone())
            .expect("external command")
    };
    assert!(driver.admit(call(81)).is_none());
    assert!(driver.start_ready().await.is_none());
    let complete = tokio::time::timeout(
        Duration::from_secs(8),
        driver.running.tasks.join_next_with_id(),
    )
    .await
    .expect("command completes")
    .expect("command task");
    assert!(driver.complete(complete).await.is_none());
    let accepted = candidates.try_recv().expect("admitted candidate");
    AdmissionRequest::command(81, 1, "echo#1").assert_reply(accepted.reply(), false);
    assert_eq!(accepted.node_id(), "echo#1");
    assert_eq!(admission_events(&memory).len(), 1);
    assert_eq!(admission_events(&memory)[0]["type"], "node_started");

    // The accepted candidate holds the only slot until it sends its gate notice.
    for (id, commit) in [(82, true), (83, false)] {
        assert!(driver.admit(call(id)).is_none());
        let rejected = candidates
            .try_recv()
            .expect("duplicate replied while the slot is held");
        AdmissionRequest::command(id, 1, "echo#1").assert_reply(rejected.reply(), true);
        if commit {
            rejected
                .commit(|_| Ok::<_, std::convert::Infallible>(SettlementDisposition::Original))
                .expect("consume duplicate through commit");
        } else {
            drop(rejected);
        }
        assert!(matches!(
            driver.settlements.notices.try_recv(),
            Err(TryRecvError::Empty)
        ));
        assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(driver.limits.cmd_calls, 1);
        assert!(driver.admissions.pending.is_empty());
        assert_eq!(driver.settlements.pending.len(), 1);
    }

    assert_admitted_settlement_finishes_once(&mut driver, &memory, accepted, &mut candidates).await;
    assert_eq!(fixture.shell_calls.load(Ordering::SeqCst), 1);
}

async fn assert_admitted_settlement_finishes_once(
    driver: &mut Driver<'_>,
    memory: &InMemorySink,
    accepted: ExternalSettlement,
    candidates: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalSettlement>,
) {
    use tokio::sync::mpsc::error::TryRecvError;

    let terminal = accepted.node_finished(SettlementDisposition::Original);
    assert!(
        accepted
            .commit(|_| Ok::<_, std::convert::Infallible>(SettlementDisposition::Original))
            .expect("commit admitted reply")
    );
    memory.record(terminal).await;
    let notice = driver
        .settlements
        .notices
        .try_recv()
        .expect("admitted commit notifies the gate");
    assert!(matches!(
        notice.disposition,
        Some(SettlementDisposition::Original)
    ));
    driver.settlements.account(&notice);
    assert!(matches!(
        driver.settlements.notices.try_recv(),
        Err(TryRecvError::Empty)
    ));
    assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
    let events = admission_events(memory);
    let [started, finished] = events.as_slice() else {
        panic!("expected one node pair: {events:?}");
    };
    assert_eq!(started["node_id"], "echo#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "echo#1");
    assert_eq!(finished["ok"], true);
    assert!(driver.settlements.failed.is_empty());
}

#[test]
fn directly_rejected_settlement_exposes_an_eventless_reply() {
    let (sender, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::command(82, 1, "echo#1");
    let call =
        HostCall::external_with_settlement(fixture_id(request.id), request.request(), sender)
            .expect("external command");
    call.reject(
        &json!({"kind": "duplicate_node_id", "node_id": "echo#1", "message": "duplicate node ID"}),
    );
    let rejected = candidates
        .try_recv()
        .expect("external rejection uses the settlement channel");
    assert!(!rejected.has_terminal_event());
    assert!(
        rejected
            .terminal_event(SettlementDisposition::Original)
            .is_none()
    );
    assert!(
        rejected
            .terminal_event(SettlementDisposition::PrivacyBlocked)
            .is_none()
    );
    request.assert_reply(&rejected.into_reply(), true);
    assert!(matches!(
        candidates.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}

#[test]
fn pre_admission_rejection_yields_one_eventless_candidate_with_wide_id() {
    let id = u64::from(u32::MAX) + 1;
    let external_id = serde_json::from_value(json!(id)).expect("Rust external ID supports u64");
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::command(71, 1, "echo#1").request();
    let call = HostCall::external_with_settlement(external_id, request, settlements)
        .expect("external command");
    call.reject(&json!({"kind":"duplicate_node_id", "node_id":"echo#1"}));
    let rejected = candidates
        .try_recv()
        .expect("eventless rejection candidate");
    assert!(!rejected.has_terminal_event());
    assert!(
        rejected
            .terminal_event(SettlementDisposition::Original)
            .is_none()
    );
    assert!(
        rejected
            .terminal_event(SettlementDisposition::PrivacyBlocked)
            .is_none()
    );
    let reply = rejected.into_reply();
    assert_eq!(json!(reply.id), id);
    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "duplicate_node_id");
    assert!(matches!(
        candidates.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}
