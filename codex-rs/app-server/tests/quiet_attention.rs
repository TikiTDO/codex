//! Disposable native API fixtures. The local HTTP server replays canned
//! Responses events; no live model, credential, operator term or adapter runs.

use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_final_assistant_message_sse_response;
use app_test_support::create_mock_responses_server_sequence;
use codex_app_server_protocol::AttentionTurnStartedNotification;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_protocol::ThreadAttentionDelivery;
use codex_app_server_protocol::ThreadAttentionListParams;
use codex_app_server_protocol::ThreadAttentionListResponse;
use codex_app_server_protocol::ThreadAttentionOrigin;
use codex_app_server_protocol::ThreadAttentionOriginKind;
use codex_app_server_protocol::ThreadAttentionParams;
use codex_app_server_protocol::ThreadAttentionResponse;
use codex_app_server_protocol::ThreadHistoryMode;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnStartedNotification;
use serde_json::Value;
use tempfile::TempDir;
use tokio::time::Duration;
use tokio::time::timeout;

const READ_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn quiet_attention_idle_is_internal_ordered_and_deduplicated_after_cold_resume() -> Result<()>
{
    for mode in [None, Some(ThreadHistoryMode::Legacy)] {
        for exclude_turns in [false, true] {
            quiet_attention_idle_case(mode, exclude_turns).await?;
        }
    }
    Ok(())
}

async fn quiet_attention_idle_case(
    mode: Option<ThreadHistoryMode>,
    exclude_turns: bool,
) -> Result<()> {
    let server =
        create_mock_responses_server_sequence(vec![create_final_assistant_message_sse_response(
            "fixture attention complete",
        )?])
        .await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let thread = app
        .start_thread(ThreadStartParams {
            history_mode: mode,
            ..Default::default()
        })
        .await?
        .thread;
    assert_eq!(
        thread.history_mode,
        mode.unwrap_or(ThreadHistoryMode::Paginated)
    );
    let params = ThreadAttentionParams {
        thread_id: thread.id.clone(),
        batch_id: "quiet-fixture:idle".into(),
        origins: vec![ThreadAttentionOrigin {
            kind: ThreadAttentionOriginKind::Peer,
            source_ref: "cue:fixture".into(),
            sender: Some("fixture-peer".into()),
        }],
        presentation_hint: None,
    };
    let receipt: ThreadAttentionResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: params.clone(),
        }),
    )
    .await??;
    let ThreadAttentionResponse::Accepted {
        delivery: ThreadAttentionDelivery::Started,
        turn_id: Some(turn_id),
    } = &receipt
    else {
        panic!("idle attention must start internally: {receipt:?}");
    };

    let mut marker_seen = false;
    let mut start_seen = false;
    timeout(READ_TIMEOUT, async {
        loop {
            let JSONRPCMessage::Notification(notification) = app.read_next_message().await? else {
                continue;
            };
            let p = notification.params.unwrap_or(Value::Null);
            if p.get("threadId").and_then(Value::as_str) != Some(thread.id.as_str()) {
                continue;
            }
            match notification.method.as_str() {
                "attention/turn/started" => {
                    assert!(!start_seen, "native provenance arrived after TurnStarted");
                    assert_eq!(p["turnId"], *turn_id);
                    marker_seen = true;
                }
                "turn/started" => {
                    assert!(marker_seen, "idle task started before native provenance");
                    assert_eq!(p["turn"]["id"], *turn_id);
                    start_seen = true;
                }
                "item/started" | "item/completed" => {
                    assert_ne!(
                        p["item"]["type"], "userMessage",
                        "quiet attention emitted user input"
                    );
                }
                "turn/completed" => {
                    assert!(marker_seen && start_seen);
                    assert_eq!(p["turn"]["id"], *turn_id);
                    break;
                }
                _ => {}
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    app.clear_message_buffer();
    let warm = timeout(
        READ_TIMEOUT,
        quiet_attention_resume_barrier(&mut app, &thread.id, exclude_turns),
    )
    .await??;
    assert_eq!(warm.thread.history_mode, thread.history_mode);
    assert_eq!(warm.thread.turns.is_empty(), exclude_turns);
    let restored: AttentionTurnStartedNotification = timeout(
        READ_TIMEOUT,
        app.read_notification("attention/turn/started"),
    )
    .await??;
    assert_eq!(restored.thread_id, thread.id);
    assert_eq!(&restored.turn_id, turn_id);
    app.clear_message_buffer();
    let requests = server.received_requests().await.unwrap();
    let requests = requests
        .iter()
        .filter(|request| request.url.path().ends_with("/responses"))
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 1);
    let body = requests[0].body_json::<Value>()?;
    let notifications = body["input"]
        .as_array()
        .expect("input items")
        .iter()
        .filter(|item| {
            item["type"] == "function_call_output"
                && item["name"] == "attention"
                && item["namespace"] == "observatory"
        })
        .collect::<Vec<_>>();
    assert_eq!(notifications.len(), 1);
    assert!(notifications[0].get("role").is_none());
    assert!(notifications[0]["call_id"].is_null());
    let output: Value = serde_json::from_str(
        notifications[0]["output"]
            .as_str()
            .expect("notification output"),
    )?;
    assert_eq!(output["type"], "attention");
    assert_eq!(output["thread_id"], thread.id);
    assert_eq!(output["origins"][0]["sourceRef"], "cue:fixture");
    // Cold recovery requires the old server's actual persistence teardown, not
    // merely a dropped observer or kill-on-drop's best-effort process cleanup.
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    drop(app);

    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let resumed: ThreadResumeResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: thread.id.clone(),
                exclude_turns,
                ..Default::default()
            },
        }),
    )
    .await??;
    assert!(
        resumed
            .thread
            .turns
            .iter()
            .flat_map(|turn| &turn.items)
            .all(|item| !matches!(&item.payload, ThreadItemPayload::UserMessage { .. }))
    );
    let retry: ThreadAttentionResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: params.clone(),
        }),
    )
    .await??;
    assert_eq!(retry, receipt);
    let snapshot: ThreadAttentionListResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttentionList {
            request_id,
            params: ThreadAttentionListParams {
                thread_id: thread.id.clone(),
            },
        }),
    )
    .await??;
    assert_eq!(snapshot.notices.len(), 1);
    assert_eq!(snapshot.notices[0].batch_id, params.batch_id);
    assert_eq!(snapshot.notices[0].origins, params.origins);
    assert_eq!(snapshot.notices[0].admission, receipt);
    assert_eq!(resumed.thread.history_mode, thread.history_mode);
    assert_eq!(resumed.thread.turns.is_empty(), exclude_turns);
    // Retry/list share the exact-thread serialization queue with resume and
    // occur after its listener restoration, so this is a real cold-replay marker.
    let restored: AttentionTurnStartedNotification = timeout(
        READ_TIMEOUT,
        app.read_notification("attention/turn/started"),
    )
    .await??;
    assert_eq!(restored.thread_id, thread.id);
    assert_eq!(&restored.turn_id, turn_id);
    assert_eq!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|request| request.url.path().ends_with("/responses"))
            .count(),
        1,
        "cold retry started another model request"
    );
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    Ok(())
}

#[tokio::test]
async fn quiet_attention_invalid_metadata_never_admits_or_calls_model() -> Result<()> {
    let server = create_mock_responses_server_sequence(Vec::new()).await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let thread = app.start_thread(ThreadStartParams::default()).await?.thread;
    let params = ThreadAttentionParams {
        thread_id: thread.id.clone(),
        batch_id: "quiet-fixture:invalid".into(),
        origins: vec![ThreadAttentionOrigin {
            kind: ThreadAttentionOriginKind::Peer,
            source_ref: "this is prose, not a coordinate".into(),
            sender: Some("fixture-peer".into()),
        }],
        presentation_hint: None,
    };
    let request_id = app
        .send_request("thread/attention", Some(serde_json::to_value(params)?))
        .await?;
    let rejected = timeout(
        READ_TIMEOUT,
        app.read_stream_until_error_message(codex_app_server_protocol::RequestId::Integer(
            request_id,
        )),
    )
    .await??;
    assert_eq!(rejected.error.code, -32600);
    assert!(rejected.error.message.contains("bounded references"));
    let snapshot: ThreadAttentionListResponse = app
        .request(|request_id| ClientRequest::ThreadAttentionList {
            request_id,
            params: ThreadAttentionListParams {
                thread_id: thread.id,
            },
        })
        .await?;
    assert!(snapshot.notices.is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    Ok(())
}

// The next exact-thread RPC is serialized behind the entire resume listener
// command (including restoration), not merely behind its early response. Both
// marker notifications and the barrier reply share the outgoing FIFO. Reading
// through that reply therefore makes buffered absence meaningful.
async fn quiet_attention_resume_barrier(
    app: &mut TestAppServer,
    thread_id: &str,
    exclude_turns: bool,
) -> Result<ThreadResumeResponse> {
    let resumed = app
        .request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: thread_id.into(),
                exclude_turns,
                ..Default::default()
            },
        })
        .await?;
    let _: ThreadAttentionListResponse = app
        .request(|request_id| ClientRequest::ThreadAttentionList {
            request_id,
            params: ThreadAttentionListParams {
                thread_id: thread_id.into(),
            },
        })
        .await?;
    Ok(resumed)
}

#[tokio::test]
async fn quiet_attention_consumed_genuine_steer_warm_resume_does_not_restore_background()
-> Result<()> {
    for mode in [None, Some(ThreadHistoryMode::Legacy)] {
        for exclude_turns in [false, true] {
            quiet_attention_consumed_steer_case(mode, exclude_turns).await?;
        }
    }
    Ok(())
}

async fn quiet_attention_consumed_steer_case(
    mode: Option<ThreadHistoryMode>,
    exclude_turns: bool,
) -> Result<()> {
    use codex_app_server_protocol::TurnSteerParams;
    use codex_app_server_protocol::TurnSteerResponse;
    use codex_app_server_protocol::UserInput;
    use core_test_support::responses::ev_assistant_message;
    use core_test_support::responses::ev_completed;
    use core_test_support::responses::ev_response_created;
    use core_test_support::responses::sse;
    use core_test_support::streaming_sse::StreamingSseChunk;
    use core_test_support::streaming_sse::start_streaming_sse_server;
    use tokio::sync::oneshot;

    let (release_first, first_gate) = oneshot::channel();
    let (release_second, second_gate) = oneshot::channel();
    let (server, _) = start_streaming_sse_server(vec![
        vec![
            StreamingSseChunk {
                gate: None,
                body: sse(vec![ev_response_created("quiet-first")]),
            },
            StreamingSseChunk {
                gate: Some(first_gate),
                body: sse(vec![ev_completed("quiet-first")]),
            },
        ],
        vec![
            StreamingSseChunk {
                gate: None,
                body: sse(vec![ev_response_created("quiet-second")]),
            },
            StreamingSseChunk {
                gate: Some(second_gate),
                body: sse(vec![
                    ev_assistant_message("quiet-final", "fixture complete"),
                    ev_completed("quiet-second"),
                ]),
            },
        ],
    ])
    .await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(server.uri()).write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let thread = app
        .start_thread(ThreadStartParams {
            history_mode: mode,
            ..Default::default()
        })
        .await?
        .thread;
    assert_eq!(
        thread.history_mode,
        mode.unwrap_or(ThreadHistoryMode::Paginated)
    );
    let receipt: ThreadAttentionResponse = app
        .request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: ThreadAttentionParams {
                thread_id: thread.id.clone(),
                batch_id: "quiet-fixture:consumed-steer".into(),
                origins: vec![ThreadAttentionOrigin {
                    kind: ThreadAttentionOriginKind::Peer,
                    source_ref: "cue:consumed-fixture".into(),
                    sender: Some("fixture-peer".into()),
                }],
                presentation_hint: None,
            },
        })
        .await?;
    let ThreadAttentionResponse::Accepted {
        delivery: ThreadAttentionDelivery::Started,
        turn_id: Some(turn_id),
    } = receipt
    else {
        panic!("idle attention was not started: {receipt:?}")
    };
    timeout(READ_TIMEOUT, server.wait_for_request_count(1)).await?;
    // Read BOTH original events before clearing; unread stdout is not the buffer.
    let original: AttentionTurnStartedNotification = timeout(
        READ_TIMEOUT,
        app.read_notification("attention/turn/started"),
    )
    .await??;
    assert_eq!(original.thread_id, thread.id);
    assert_eq!(original.turn_id, turn_id);
    let original_start: TurnStartedNotification =
        timeout(READ_TIMEOUT, app.read_notification("turn/started")).await??;
    assert_eq!(original_start.thread_id, thread.id);
    assert_eq!(original_start.turn.id, turn_id);
    app.clear_message_buffer();
    // Genuine background warm-resume positive through the very same route.
    let background = timeout(
        READ_TIMEOUT,
        quiet_attention_resume_barrier(&mut app, &thread.id, exclude_turns),
    )
    .await??;
    assert!(
        background
            .thread
            .turns
            .iter()
            .flat_map(|turn| &turn.items)
            .all(|item| !matches!(item.payload, ThreadItemPayload::UserMessage { .. }))
    );
    assert_eq!(background.thread.turns.is_empty(), exclude_turns);
    let restored: AttentionTurnStartedNotification = timeout(
        READ_TIMEOUT,
        app.read_notification("attention/turn/started"),
    )
    .await??;
    assert_eq!(restored.thread_id, thread.id);
    assert_eq!(restored.turn_id, turn_id);
    app.clear_message_buffer();

    let text = "GENUINE_STEER_MUST_BE_CONSUMED_UNDER_SAME_ID";
    let steered: TurnSteerResponse = app
        .request(|request_id| ClientRequest::TurnSteer {
            request_id,
            params: TurnSteerParams {
                thread_id: thread.id.clone(),
                client_user_message_id: Some("fixture-genuine-user".into()),
                input: vec![UserInput::Text {
                    text: text.into(),
                    text_elements: Vec::new(),
                }],
                responsesapi_client_metadata: None,
                responsesapi_client_metadata_patch: None,
                additional_context: None,
                expected_turn_id: turn_id.clone(),
            },
        })
        .await?;
    assert_eq!(steered.turn_id, turn_id);
    release_first.send(()).expect("first native response gate");
    // A steer response is only pending admission. The second native model
    // request must independently contain this input before we call it consumed.
    timeout(READ_TIMEOUT, server.wait_for_request_count(2)).await?;
    let requests = server.requests().await;
    let consumed: Value = serde_json::from_slice(&requests[1])?;
    assert!(consumed["input"].to_string().contains(text));
    timeout(READ_TIMEOUT, async {
        loop {
            let JSONRPCMessage::Notification(n) = app.read_next_message().await? else {
                continue;
            };
            let p = n.params.unwrap_or(Value::Null);
            if n.method == "item/completed"
                && p["threadId"] == thread.id
                && p["turnId"] == turn_id
                && p["item"]["type"] == "userMessage"
            {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    app.clear_message_buffer();
    let resumed = timeout(
        READ_TIMEOUT,
        quiet_attention_resume_barrier(&mut app, &thread.id, exclude_turns),
    )
    .await??;
    assert_eq!(resumed.thread.turns.is_empty(), exclude_turns);
    if !exclude_turns {
        let resumed_turn = resumed
            .thread
            .turns
            .iter()
            .find(|turn| turn.id == turn_id)
            .expect("same active turn must resume");
        assert!(
            resumed_turn
                .items
                .iter()
                .any(|item| matches!(item.payload, ThreadItemPayload::UserMessage { .. }))
        );
    }
    assert!(
        !app.pending_notification_methods()
            .iter()
            .any(|m| m == "attention/turn/started"),
        "historical background provenance was republished after genuine input"
    );
    release_second
        .send(())
        .expect("second native response gate");
    timeout(READ_TIMEOUT, async {
        loop {
            let JSONRPCMessage::Notification(n) = app.read_next_message().await? else {
                continue;
            };
            let p = n.params.unwrap_or(Value::Null);
            if n.method == "turn/completed"
                && p["threadId"] == thread.id
                && p["turn"]["id"] == turn_id
            {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    drop(app);
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let cold = timeout(
        READ_TIMEOUT,
        quiet_attention_resume_barrier(&mut app, &thread.id, exclude_turns),
    )
    .await??;
    assert_eq!(cold.thread.history_mode, thread.history_mode);
    assert_eq!(cold.thread.turns.is_empty(), exclude_turns);
    if !exclude_turns {
        assert!(
            cold.thread
                .turns
                .iter()
                .find(|turn| turn.id == turn_id)
                .expect("cold retained genuine turn")
                .items
                .iter()
                .any(|item| matches!(item.payload, ThreadItemPayload::UserMessage { .. }))
        );
    }
    assert!(
        !app.pending_notification_methods()
            .iter()
            .any(|m| m == "attention/turn/started"),
        "cold resume restored background after independently consumed genuine input"
    );
    assert_eq!(
        server.requests().await.len(),
        2,
        "resume must not request another model response"
    );
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn quiet_attention_resume_condenses_native_monitor_batches_and_preserves_mixed_version_receipts()
-> Result<()> {
    use codex_app_server_protocol::ThreadAttentionHeldReason;
    use codex_app_server_protocol::ThreadAttentionNotification;
    use codex_app_server_protocol::ThreadAttentionPresentationHint;
    use codex_app_server_protocol::WarningNotification;
    use std::io::Write;

    let server =
        create_mock_responses_server_sequence(vec![create_final_assistant_message_sse_response(
            "seed turn complete",
        )?])
        .await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let thread = app
        .start_thread(ThreadStartParams::default())
        .await?
        .thread;

    // Admit one real native wrapped monitor batch (unhinted, matching pre-upgrade live bridge).
    let seed_batch = "batch:batch-mira-immediate-1-zz-seed";
    let seed_receipt: ThreadAttentionResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: ThreadAttentionParams {
                thread_id: thread.id.clone(),
                batch_id: seed_batch.into(),
                origins: vec![ThreadAttentionOrigin {
                    kind: ThreadAttentionOriginKind::Monitor,
                    source_ref: format!("{seed_batch}/0"),
                    sender: None,
                }],
                presentation_hint: None,
            },
        }),
    )
    .await??;
    assert!(matches!(
        seed_receipt,
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Started,
            ..
        }
    ));
    timeout(READ_TIMEOUT, async {
        loop {
            let JSONRPCMessage::Notification(n) = app.read_next_message().await? else {
                continue;
            };
            if n.method == "turn/completed" {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;

    let resumed_for_path: ThreadResumeResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: thread.id.clone(),
                ..Default::default()
            },
        }),
    )
    .await??;
    let rollout_path = resumed_for_path
        .thread
        .path
        .expect("materialized rollout path");
    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    drop(app);

    // Append 134 REAL wrapped native monitor batch receipts (kind="monitor", sender=None,
    // sourceRef="batch:<id>/0" — matching tools/codex-attention/monitor_batches.go):
    // - 80 old chatter monitor batches (presentationHint="chatter")
    // - 40 old legacy/operator unhinted monitor batches (NO presentationHint field on disk!)
    // - 1 fresh direct reply through the native monitor batch path (kind="monitor", sender=None,
    //   presentationHint="directReply")
    // - 1 unanswered question (Held BlockingRequest, kind="monitor", sender=None)
    // - 12 newer chatter monitor batches arriving after the direct reply.
    let existing = std::fs::read_to_string(&rollout_path)?;
    let mut next_ordinal = existing.lines().count() as u64;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&rollout_path)?;
    let mut append_monitor_notice =
        |batch_id: &str, admission: serde_json::Value, hint: Option<&str>| -> Result<()> {
            let mut payload = serde_json::json!({
                "type": "thread_attention",
                "threadId": thread.id,
                "batchId": batch_id,
                "origins": [{
                    "kind": "monitor",
                    "sourceRef": format!("{batch_id}/0"),
                }],
                "admission": admission,
            });
            if let Some(hint) = hint {
                payload["presentationHint"] = serde_json::Value::String(hint.to_owned());
            }
            let line = serde_json::json!({
                "timestamp": "2026-12-11T22:00:00.000Z",
                "ordinal": next_ordinal,
                "type": "event_msg",
                "payload": payload,
            });
            next_ordinal += 1;
            writeln!(file, "{line}")?;
            Ok(())
        };

    for i in 0..80 {
        append_monitor_notice(
            &format!("batch:batch-mira-immediate-1-chatter-{i:03}"),
            serde_json::json!({
                "status": "accepted",
                "delivery": "buffered",
                "turnId": format!("old-chatter-{i:03}"),
            }),
            Some("chatter"),
        )?;
    }
    for i in 0..40 {
        append_monitor_notice(
            &format!("batch:batch-mira-operator_burst-1-legacy-{i:03}"),
            serde_json::json!({
                "status": "accepted",
                "delivery": "started",
                "turnId": format!("legacy-turn-{i:03}"),
            }),
            None,
        )?;
    }
    let direct_batch = "batch:batch-mira-immediate-1-00-direct-reply";
    append_monitor_notice(
        direct_batch,
        serde_json::json!({
            "status": "accepted",
            "delivery": "buffered",
            "turnId": "reply-turn",
        }),
        Some("directReply"),
    )?;
    let held_batch = "batch:batch-mira-immediate-1-01-unanswered";
    append_monitor_notice(
        held_batch,
        serde_json::json!({
            "status": "held",
            "reason": "blockingRequest",
        }),
        None,
    )?;
    for i in 0..12 {
        append_monitor_notice(
            &format!("batch:batch-mira-immediate-1-newer-{i:02}"),
            serde_json::json!({
                "status": "accepted",
                "delivery": "buffered",
                "turnId": format!("newer-turn-{i:02}"),
            }),
            Some("chatter"),
        )?;
    }
    file.flush()?;
    drop(file);

    // Cold restart & resume!
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let _: ThreadResumeResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: thread.id.clone(),
                ..Default::default()
            },
        }),
    )
    .await??;
    let full_ledger: ThreadAttentionListResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttentionList {
            request_id,
            params: ThreadAttentionListParams {
                thread_id: thread.id.clone(),
            },
        }),
    )
    .await??;
    assert_eq!(
        full_ledger.notices.len(),
        135,
        "startup condensation must NEVER acknowledge, clear, or drop any ledger receipt"
    );

    let methods = app.pending_notification_methods();
    assert_eq!(
        methods.iter().filter(|m| m.as_str() == "warning").count(),
        1,
        "expected exactly 1 condensed summary notice"
    );
    let replayed_count = methods
        .iter()
        .filter(|m| m.as_str() == "thread/attention")
        .count();
    assert_eq!(
        replayed_count, 10,
        "expected 8 recent monitor notices + 1 wrapped directReply + 1 held unanswered question, got {replayed_count}"
    );

    let summary: WarningNotification =
        timeout(READ_TIMEOUT, app.read_notification("warning")).await??;
    assert!(
        summary
            .message
            .contains("125 earlier accepted notices omitted from startup view (84 chatter, 41 unhinted;"),
        "summary must separate chatter vs legacy unhinted honestly: {}",
        summary.message
    );
    assert!(
        summary
            .message
            .contains("all 135 remain intact in the attention ledger"),
        "unexpected summary message: {}",
        summary.message
    );

    let mut replayed = Vec::with_capacity(replayed_count);
    for _ in 0..replayed_count {
        let notice: ThreadAttentionNotification =
            timeout(READ_TIMEOUT, app.read_notification("thread/attention")).await??;
        replayed.push(notice);
    }
    let replayed_ids: Vec<&str> = replayed.iter().map(|n| n.batch_id.as_str()).collect();
    assert!(
        replayed_ids.contains(&direct_batch),
        "wrapped monitor directReply must survive newer chatter on resume: {replayed_ids:?}"
    );
    assert!(
        replayed_ids.contains(&held_batch),
        "held BlockingRequest unanswered question must remain visible: {replayed_ids:?}"
    );
    assert!(
        replayed.iter().any(|n| {
            n.batch_id == held_batch
                && n.admission
                    == ThreadAttentionResponse::Held {
                        reason: ThreadAttentionHeldReason::BlockingRequest,
                    }
        }),
        "held unanswered question status must remain intact"
    );
    assert!(
        !replayed_ids.contains(&"batch:batch-mira-immediate-1-chatter-000"),
        "old chatter must be omitted from startup replay: {replayed_ids:?}"
    );
    assert_eq!(
        replayed_ids.last().copied(),
        Some("batch:batch-mira-immediate-1-newer-11"),
        "chronological order must place newest notice last: {replayed_ids:?}"
    );

    // Mixed-version retry 1: retry an old unhinted settled batch WITH a presentationHint.
    // Must return settled receipt cleanly and must NOT overwrite the stored hint (None).
    let legacy_batch = "batch:batch-mira-operator_burst-1-legacy-000";
    let retry_add_hint: ThreadAttentionResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: ThreadAttentionParams {
                thread_id: thread.id.clone(),
                batch_id: legacy_batch.into(),
                origins: vec![ThreadAttentionOrigin {
                    kind: ThreadAttentionOriginKind::Monitor,
                    source_ref: format!("{legacy_batch}/0"),
                    sender: None,
                }],
                presentation_hint: Some(ThreadAttentionPresentationHint::DirectReply),
            },
        }),
    )
    .await??;
    assert_eq!(
        retry_add_hint,
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Started,
            turn_id: Some("legacy-turn-000".into()),
        }
    );

    // Mixed-version retry 2: retry a hinted settled batch WITHOUT a presentationHint.
    // Must return settled receipt cleanly and must NOT clear the stored hint (DirectReply).
    let retry_drop_hint: ThreadAttentionResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttention {
            request_id,
            params: ThreadAttentionParams {
                thread_id: thread.id.clone(),
                batch_id: direct_batch.into(),
                origins: vec![ThreadAttentionOrigin {
                    kind: ThreadAttentionOriginKind::Monitor,
                    source_ref: format!("{direct_batch}/0"),
                    sender: None,
                }],
                presentation_hint: None,
            },
        }),
    )
    .await??;
    assert_eq!(
        retry_drop_hint,
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Buffered,
            turn_id: Some("reply-turn".into()),
        }
    );

    // Verify neither mixed-version retry mutated the settled ledger receipts.
    let ledger_after: ThreadAttentionListResponse = timeout(
        READ_TIMEOUT,
        app.request(|request_id| ClientRequest::ThreadAttentionList {
            request_id,
            params: ThreadAttentionListParams {
                thread_id: thread.id.clone(),
            },
        }),
    )
    .await??;
    assert_eq!(ledger_after.notices.len(), 135);
    assert_eq!(
        ledger_after
            .notices
            .iter()
            .find(|n| n.batch_id == legacy_batch)
            .unwrap()
            .presentation_hint,
        None,
        "mixed-version retry must not overwrite settled unhinted receipt"
    );
    assert_eq!(
        ledger_after
            .notices
            .iter()
            .find(|n| n.batch_id == direct_batch)
            .unwrap()
            .presentation_hint,
        Some(ThreadAttentionPresentationHint::DirectReply),
        "mixed-version retry must not overwrite settled hinted receipt"
    );

    assert!(
        timeout(READ_TIMEOUT, app.shutdown_gracefully())
            .await??
            .success()
    );
    Ok(())
}
