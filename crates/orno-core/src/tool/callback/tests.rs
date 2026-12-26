use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use rstest::rstest;
use serde_json::{Value, json};

use super::{
    CallbackCall, CallbackFailure, CallbackHub, CallbackReply, CallbackToolHandler,
    callback_tool_handlers,
};
use crate::error::{RecoverableKind, ToolError};
use crate::pipeline::CallbackToolSpec;
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};

fn spec(effect: &str, timeout_secs: Option<u64>) -> CallbackToolSpec {
    let mut value = json!({
        "description": "Look a user up by name.",
        "input_schema": {
            "type": "object",
            "properties": { "q": { "type": "string" } },
            "required": ["q"],
        },
        "effect": effect,
    });
    if let Some(secs) = timeout_secs {
        value["timeout_secs"] = json!(secs);
    }
    serde_json::from_value(value).expect("literal callback tool spec")
}

fn lookup(timeout_secs: Option<u64>) -> (CallbackToolHandler, Arc<CallbackHub>, CallbackRx) {
    let (hub, rx) = CallbackHub::new();
    let handler =
        CallbackToolHandler::new("lookup", &spec("read_only", timeout_secs), Arc::clone(&hub));
    (handler, hub, rx)
}

type CallbackRx = tokio::sync::mpsc::UnboundedReceiver<CallbackCall>;

fn invocation() -> ToolInvocation<'static> {
    ToolInvocation {
        node_id: "helper#1",
        ..ToolInvocation::for_test("c1")
    }
}

/// Invokes `handler` while a fake host answers the first call with `reply`.
async fn answered(
    handler: &CallbackToolHandler,
    hub: &CallbackHub,
    rx: &mut CallbackRx,
    args: Value,
    reply: CallbackReply,
) -> (Result<String, ToolError>, CallbackCall) {
    let host = async {
        let call = rx.recv().await.expect("the handler sent a call");
        hub.resolve(call.id, reply);
        call
    };
    tokio::join!(handler.invoke(invocation(), args), host)
}

#[test]
fn callback_handler_exposes_name_description_and_input_schema() {
    let (handler, _hub, _rx) = lookup(None);

    assert_eq!(handler.name(), "callback.lookup");
    assert_eq!(handler.description(), "Look a user up by name.");
    assert_eq!(
        handler.schema(),
        spec("read_only", None).input_schema,
        "the model sees the declared input_schema"
    );
}

#[rstest]
#[case::read_only("read_only", ToolEffect::ReadOnly)]
#[case::network("network", ToolEffect::Network)]
#[case::mutations("mutations", ToolEffect::Mutations)]
#[case::both("mutations_and_network", ToolEffect::MutationsAndNetwork)]
fn callback_effect_is_the_declared_effect(#[case] declared: &str, #[case] expected: ToolEffect) {
    let (hub, _rx) = CallbackHub::new();
    let handler = CallbackToolHandler::new("lookup", &spec(declared, None), hub);

    assert_eq!(handler.effect(), expected);
}

#[tokio::test]
async fn callback_string_content_is_returned_verbatim() {
    let (handler, hub, mut rx) = lookup(None);
    let reply = CallbackReply {
        ok: true,
        content: json!("ada: admin since 2019"),
    };

    let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

    assert_eq!(result.expect("ok reply"), "ada: admin since 2019");
}

#[tokio::test]
async fn callback_non_string_content_is_compact_json() {
    let (handler, hub, mut rx) = lookup(None);
    let reply = CallbackReply {
        ok: true,
        content: json!({ "answer": 42, "tags": ["x", "y"] }),
    };

    let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

    assert_eq!(
        result.expect("ok reply"),
        r#"{"answer":42,"tags":["x","y"]}"#
    );
}

#[tokio::test]
async fn callback_call_carries_the_bare_name_args_and_agent_node_id() {
    let (handler, hub, mut rx) = lookup(None);
    let reply = CallbackReply {
        ok: true,
        content: json!("x"),
    };

    let (_, call) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

    assert_eq!(call.tool, "lookup");
    assert_eq!(call.args, json!({ "q": "ada" }));
    assert_eq!(call.agent_node_id, "helper#1");
}

#[tokio::test]
async fn callback_ok_false_is_a_recoverable_tool_reported_error() {
    let (handler, hub, mut rx) = lookup(None);
    let reply = CallbackReply {
        ok: false,
        content: json!("LookupError: no user named ada"),
    };

    let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

    match result {
        Err(ToolError::Recoverable {
            kind: RecoverableKind::ToolReported,
            message,
            ..
        }) => assert!(message.contains("no user named ada"), "{message}"),
        other => panic!("expected a recoverable ToolReported error, got {other:?}"),
    }
}

#[tokio::test]
async fn callback_past_timeout_is_recoverable_and_a_late_reply_is_ignored() {
    let (handler, hub, mut rx) = lookup(Some(1));

    let started = Instant::now();
    let (result, first) = tokio::join!(handler.invoke(invocation(), json!({ "q": "a" })), async {
        rx.recv().await.expect("the handler sent a call")
    });

    assert!(
        matches!(
            result,
            Err(ToolError::Recoverable {
                kind: RecoverableKind::Timeout,
                ..
            })
        ),
        "{result:?}"
    );
    assert!(started.elapsed().as_secs() < 5, "the 1 s timeout held");
    hub.resolve(
        first.id,
        CallbackReply {
            ok: true,
            content: json!("late"),
        },
    );
    let fresh = CallbackReply {
        ok: true,
        content: json!("fresh"),
    };
    let (second, call) = answered(&handler, &hub, &mut rx, json!({ "q": "b" }), fresh).await;
    assert_ne!(call.id, first.id, "each call gets its own id");
    assert_eq!(second.expect("the next call still works"), "fresh");
}

#[tokio::test]
async fn callback_after_the_agent_deadline_times_out_without_a_call() {
    let (handler, _hub, mut rx) = lookup(None);
    let inv = ToolInvocation {
        deadline: Some(Instant::now()),
        ..invocation()
    };

    let result = handler.invoke(inv, json!({ "q": "a" })).await;

    assert!(
        matches!(
            result,
            Err(ToolError::Recoverable {
                kind: RecoverableKind::Timeout,
                ..
            })
        ),
        "{result:?}"
    );
    assert!(rx.try_recv().is_err(), "no call reaches the host");
}

#[tokio::test]
async fn callback_on_a_closed_hub_is_a_terminal_invocation_error() {
    let (handler, hub, _rx) = lookup(None);
    hub.close();

    let result = handler.invoke(invocation(), json!({ "q": "a" })).await;

    assert!(
        matches!(result, Err(ToolError::Invocation { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn callback_pending_when_the_host_goes_away_is_a_terminal_invocation_error() {
    let (handler, hub, mut rx) = lookup(None);

    let (result, ()) = tokio::join!(handler.invoke(invocation(), json!({ "q": "a" })), async {
        rx.recv().await.expect("the handler sent a call");
        hub.close();
    });

    let Err(ToolError::Invocation { source, .. }) = result else {
        panic!("expected host disconnect, got {result:?}");
    };
    assert!(super::CutOffCause::of(source.as_ref()).is_none());
}

#[tokio::test]
async fn session_close_preserves_a_sealed_cutoff() {
    let (handler, hub, mut rx) = lookup(None);
    hub.close_dispatch().release().await;
    hub.close();

    let result = handler.invoke(invocation(), json!({"q": "late"})).await;
    let Err(ToolError::Invocation { source, .. }) = result else {
        panic!("expected a terminal refusal, got {result:?}");
    };
    let cause = super::CutOffCause::of(source.as_ref()).expect("typed cutoff after close");
    #[cfg(feature = "script")]
    assert!(cause.publication.is_none(), "close must preserve the seal");
    #[cfg(not(feature = "script"))]
    let _ = cause;
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn session_close_refuses_a_sent_callback_after_interrupted_settlement() {
    let (handler, hub, mut rx) = lookup(None);
    let (result, ()) = tokio::join!(handler.invoke(invocation(), json!({"q": "held"})), async {
        let call = rx.recv().await.expect("the handler sent a call");
        hub.mark_sent(call.id);
        drop(hub.close_dispatch());
        hub.close();
    });

    let Err(ToolError::Invocation { source, .. }) = result else {
        panic!("expected a terminal refusal, got {result:?}");
    };
    assert!(super::CutOffCause::of(source.as_ref()).is_some());
}

#[cfg(feature = "script")]
#[tokio::test]
async fn dropping_cutoff_seals_enrollment_with_an_active_ticket() {
    let (handler, hub, _rx) = lookup(None);
    let cutoff = hub.close_dispatch();
    let accepted = handler.invoke(invocation(), json!({"q": "accepted"})).await;
    let Err(ToolError::Invocation { source, .. }) = &accepted else {
        panic!("expected a terminal refusal, got {accepted:?}");
    };
    assert!(
        super::CutOffCause::of(source.as_ref())
            .unwrap()
            .publication
            .is_some()
    );

    assert!(
        tokio::time::timeout_at(tokio::time::Instant::now(), cutoff.release())
            .await
            .is_err(),
        "the held ticket outlives the publication deadline"
    );
    let late = handler.invoke(invocation(), json!({"q": "late"})).await;
    let Err(ToolError::Invocation { source, .. }) = late else {
        panic!("expected a terminal refusal, got {late:?}");
    };
    assert!(
        super::CutOffCause::of(source.as_ref())
            .unwrap()
            .publication
            .is_none()
    );
    drop(accepted);
}

#[cfg(feature = "script")]
#[tokio::test]
async fn cutoff_waits_for_a_refusal_before_its_publisher_is_polled() {
    let (handler, hub, _rx) = lookup(None);
    let cutoff = hub.close_dispatch();
    let first = handler.invoke(invocation(), json!({"q": "first"})).await;
    let Err(ToolError::Invocation { mut source, .. }) = first else {
        panic!("expected a terminal refusal, got {first:?}");
    };
    let first = super::CutOffCause::of_mut(source.as_mut()).expect("typed cutoff");
    let mut release = std::pin::pin!(cutoff.release());
    assert!(
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(release.as_mut().poll(cx).is_pending())
        })
        .await,
        "the barrier must account for an issued refusal before publication begins"
    );
    drop(first.defer_publication().await);
    release.await;
}

#[cfg(feature = "script")]
#[tokio::test]
async fn cutoff_enrolls_a_late_refusal_while_a_child_event_waits_for_capacity() {
    use std::task::{Context, Poll, Waker};
    use tokio::sync::Semaphore;

    use crate::events::{Event, EventSink};

    struct BackpressuredSink(Semaphore);

    #[async_trait::async_trait]
    impl EventSink for BackpressuredSink {
        async fn record(&self, _event: Event) {
            self.0.acquire().await.expect("event slot").forget();
        }
    }

    let (hub, _rx) = CallbackHub::new();
    let cutoff = hub.close_dispatch();
    let refuse = |node: &str| {
        let result = hub.send(CallbackCall {
            id: 0,
            tool: "lookup".to_owned(),
            args: json!({}),
            agent_node_id: node.to_owned(),
        });
        let Err(CallbackFailure::CutOff(cause)) = result else {
            panic!("expected typed cutoff for {node}, got {result:?}");
        };
        cause
    };
    let mut first = refuse("first#1");
    hub.finish_dispatch();

    let sink = Arc::new(BackpressuredSink(Semaphore::new(0)));
    first.push_subagent_failure(
        Arc::<BackpressuredSink>::clone(&sink),
        Event::SubagentFailed {
            run_id: "run_test".to_owned(),
            parent_node_id: "first#1".to_owned(),
            child_agent: "child".to_owned(),
            depth: 1,
            error: "callback closed".to_owned(),
        },
    );
    let mut cx = Context::from_waker(Waker::noop());
    let mut barrier = std::pin::pin!(cutoff.release());
    assert!(barrier.as_mut().poll(&mut cx).is_pending());
    let mut first_publisher = std::pin::pin!(first.defer_publication());
    assert!(first_publisher.as_mut().poll(&mut cx).is_pending());

    let mut late = refuse("late#1");
    sink.0.add_permits(1);
    let Poll::Ready(first_root) = first_publisher.as_mut().poll(&mut cx) else {
        panic!("child publication should finish when capacity is available");
    };
    drop(first_root);
    assert!(barrier.as_mut().poll(&mut cx).is_pending());

    let mut late_publisher = std::pin::pin!(late.defer_publication());
    let Poll::Ready(late_root) = late_publisher.as_mut().poll(&mut cx) else {
        panic!("the late refusal can publish after release");
    };
    assert!(barrier.as_mut().poll(&mut cx).is_pending());
    drop(late_root);
    assert!(barrier.as_mut().poll(&mut cx).is_ready());

    let mut after_seal = refuse("sealed#1");
    let mut sealed_publisher = std::pin::pin!(after_seal.defer_publication());
    assert!(sealed_publisher.as_mut().poll(&mut cx).is_pending());
}

#[tokio::test]
async fn callback_dropped_invoke_clears_its_pending_entry() {
    let (handler, hub, mut rx) = lookup(None);
    // async_trait boxes the future, so dropping it drops the in-flight call.
    let mut invoke = handler.invoke(invocation(), json!({ "q": "a" }));

    let call = tokio::select! {
        result = &mut invoke => panic!("no reply was sent, yet invoke finished: {result:?}"),
        call = rx.recv() => call.expect("the handler sent a call"),
    };
    assert!(
        hub.lock().pending.contains_key(&call.id),
        "the in-flight call is pending"
    );

    drop(invoke);

    assert!(
        hub.lock().pending.is_empty(),
        "a cancelled call leaves no pending entry"
    );
}

#[rstest]
#[case::string(json!("ada"))]
#[case::array(json!(["ada"]))]
#[case::null(Value::Null)]
#[tokio::test]
async fn callback_non_object_args_are_invalid(#[case] args: Value) {
    let (handler, _hub, mut rx) = lookup(None);

    let result = handler.invoke(invocation(), args).await;

    assert!(
        matches!(result, Err(ToolError::InvalidArgs { .. })),
        "{result:?}"
    );
    assert!(rx.try_recv().is_err(), "no call reaches the host");
}

fn call_from(node: &str) -> CallbackCall {
    CallbackCall {
        id: 0,
        tool: "lookup".to_string(),
        args: json!({ "q": "ada" }),
        agent_node_id: node.to_string(),
    }
}

#[test]
fn cancel_node_drops_a_queued_call_of_that_node() {
    let (hub, mut rx) = CallbackHub::new();
    let (id, mut waiting) = hub.send(call_from("helper#1")).expect("an open hub");

    hub.cancel_node("helper#1");

    assert!(!hub.is_pending(id), "the cancelled call is still pending");
    assert!(
        matches!(waiting.try_recv(), Ok(Err(CallbackFailure::Retired))),
        "the waiter must see cancellation retirement"
    );
    // Still queued for the bridge, which must now skip it.
    assert_eq!(rx.try_recv().expect("the call was queued").id, id);
}

#[test]
fn cancel_node_refuses_later_calls_of_that_node() {
    let (hub, mut rx) = CallbackHub::new();
    hub.cancel_node("helper#1");

    assert!(matches!(
        hub.send(call_from("helper#1")),
        Err(CallbackFailure::Retired)
    ));
    assert!(rx.try_recv().is_err(), "a refused call reached the host");
}

#[test]
fn cancel_node_leaves_other_nodes_calls_pending_and_callable() {
    let (hub, _rx) = CallbackHub::new();
    let (_, _cancelled) = hub.send(call_from("helper#1")).expect("an open hub");
    let (other, _other_waiting) = hub.send(call_from("helper#2")).expect("an open hub");

    hub.cancel_node("helper#1");

    assert!(hub.is_pending(other), "another node's call was dropped");
    assert!(
        hub.send(call_from("helper#2")).is_ok(),
        "another node's later call was refused"
    );
}

#[test]
fn a_reply_to_a_call_dropped_by_cancel_node_is_ignored() {
    let (hub, _rx) = CallbackHub::new();
    let (dropped, _waiting) = hub.send(call_from("helper#1")).expect("an open hub");
    let (other, mut other_waiting) = hub.send(call_from("helper#2")).expect("an open hub");
    hub.cancel_node("helper#1");

    hub.resolve(
        dropped,
        CallbackReply {
            ok: true,
            content: json!("late"),
        },
    );

    assert!(!hub.is_pending(dropped));
    assert!(
        hub.is_pending(other),
        "the stray reply disturbed another call"
    );
    assert!(
        other_waiting.try_recv().is_err(),
        "the stray reply went elsewhere"
    );
}

#[test]
fn callback_tool_handlers_builds_one_handler_per_declared_tool() {
    let (hub, _rx) = CallbackHub::new();
    let tools = BTreeMap::from([
        ("lookup".to_string(), spec("read_only", None)),
        ("notify".to_string(), spec("network", Some(5))),
    ]);

    let handlers = callback_tool_handlers(&tools, &hub);

    let names: Vec<&str> = handlers.iter().map(|handler| handler.name()).collect();
    assert_eq!(names, ["callback.lookup", "callback.notify"]);
    assert_eq!(handlers[1].effect(), ToolEffect::Network);
}
