//! Publication join only; native scoped source/capture has store witnesses.
use super::*;

fn presentation(target: ThreadId) -> codex_thread_store::CanonicalAttentionPresentation {
    codex_thread_store::CanonicalAttentionPresentation {
        thread_id: target,
        markers: vec![
            codex_app_server_protocol::AttentionTurnStartedNotification {
                thread_id: target.to_string(),
                turn_id: "t".into(),
            },
        ],
        foreground_turn_ids: HashSet::new(),
        retained_turn_ids: HashSet::from(["t".into()]),
        coverage: Vec::new(),
        scope: Vec::new(),
    }
}
#[test]
fn quiet_attention_resume_join_preserves_background_and_both_foreground_vetoes() {
    let target = ThreadId::new();
    assert_eq!(
        attention_resume_markers(target, presentation(target), HashSet::new(), None)
            .unwrap()
            .len(),
        1
    );
    assert!(
        attention_resume_markers(
            target,
            presentation(target),
            HashSet::from(["t".into()]),
            None
        )
        .unwrap()
        .is_empty()
    );
    let mut source = presentation(target);
    source.foreground_turn_ids.insert("t".into());
    assert!(
        attention_resume_markers(target, source, HashSet::new(), None)
            .unwrap()
            .is_empty()
    );
}
#[test]
fn quiet_attention_resume_join_requires_retained_or_real_active_turn_not_marker() {
    let target = ThreadId::new();
    let mut source = presentation(target);
    source.retained_turn_ids.clear();
    assert!(
        attention_resume_markers(target, source, HashSet::new(), None)
            .unwrap()
            .is_empty()
    );
    let mut source = presentation(target);
    source.retained_turn_ids.clear();
    assert_eq!(
        attention_resume_markers(target, source, HashSet::new(), Some("t".into()))
            .unwrap()
            .len(),
        1
    );
}
#[test]
fn quiet_attention_resume_join_refuses_wrong_source_and_foreign_marker() {
    let target = ThreadId::new();
    assert!(
        attention_resume_markers(target, presentation(ThreadId::new()), HashSet::new(), None)
            .is_none()
    );
    let mut source = presentation(target);
    source.markers[0].thread_id = ThreadId::new().to_string();
    assert!(
        attention_resume_markers(target, source, HashSet::new(), None)
            .unwrap()
            .is_empty()
    );
}

fn sample_monitor_notice(
    thread_id: &str,
    batch_id: &str,
    admission: codex_app_server_protocol::ThreadAttentionResponse,
    presentation_hint: Option<codex_app_server_protocol::ThreadAttentionPresentationHint>,
) -> codex_app_server_protocol::ThreadAttentionNotification {
    codex_app_server_protocol::ThreadAttentionNotification {
        thread_id: thread_id.to_owned(),
        batch_id: batch_id.to_owned(),
        origins: vec![codex_app_server_protocol::ThreadAttentionOrigin {
            kind: codex_app_server_protocol::ThreadAttentionOriginKind::Monitor,
            source_ref: format!("{batch_id}/0"),
            sender: None,
        }],
        admission,
        presentation_hint,
    }
}

#[test]
fn select_attention_notices_keeps_small_history_losslessly() {
    use codex_app_server_protocol::ThreadAttentionDelivery;
    use codex_app_server_protocol::ThreadAttentionResponse;

    let notices = (0..RESUME_ATTENTION_RECENT_LIMIT)
        .map(|i| {
            sample_monitor_notice(
                "thread-1",
                &format!("batch:batch-mira-immediate-1-{i}"),
                ThreadAttentionResponse::Accepted {
                    delivery: ThreadAttentionDelivery::Buffered,
                    turn_id: Some(format!("turn-{i}")),
                },
                None,
            )
        })
        .collect::<Vec<_>>();
    let selection = select_attention_notices_for_resume(notices.clone(), None);
    assert_eq!(selection.omitted_total(), 0);
    assert_eq!(selection.summary_message(), None);
    assert_eq!(selection.total_ledger_count, notices.len());
    assert_eq!(selection.notices, notices);
}

#[test]
fn select_attention_notices_handles_wrapped_monitor_direct_chatter_and_unhinted_honestly() {
    use codex_app_server_protocol::ThreadAttentionDelivery;
    use codex_app_server_protocol::ThreadAttentionHeldReason;
    use codex_app_server_protocol::ThreadAttentionPresentationHint;
    use codex_app_server_protocol::ThreadAttentionResponse;

    let mut notices = Vec::new();
    // 100 old wrapped monitor chatter batches
    for i in 0..100 {
        notices.push(sample_monitor_notice(
            "thread-1",
            &format!("batch:batch-mira-immediate-1-chatter-{i:03}"),
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("chatter-turn-{i}")),
            },
            Some(ThreadAttentionPresentationHint::Chatter),
        ));
    }
    // 50 old legacy/operator wrapped monitor batches WITHOUT hint (unknown, NOT chatter!)
    for i in 0..50 {
        notices.push(sample_monitor_notice(
            "thread-1",
            &format!("batch:batch-mira-operator_burst-1-legacy-{i:03}"),
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Started,
                turn_id: Some(format!("legacy-turn-{i}")),
            },
            None,
        ));
    }
    // Active-turn notice
    notices.push(sample_monitor_notice(
        "thread-1",
        "batch:batch-mira-immediate-1-active",
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Started,
            turn_id: Some("live-turn".into()),
        },
        None,
    ));
    // Fresh direct reply arriving via wrapped kind=monitor, sender=None, hint=DirectReply
    notices.push(sample_monitor_notice(
        "thread-1",
        "batch:batch-mira-immediate-1-00-direct-reply",
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Buffered,
            turn_id: Some("reply-turn".into()),
        },
        Some(ThreadAttentionPresentationHint::DirectReply),
    ));
    // Unanswered question (Held BlockingRequest)
    notices.push(sample_monitor_notice(
        "thread-1",
        "batch:batch-mira-immediate-1-01-unanswered",
        ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::BlockingRequest,
        },
        None,
    ));
    // Uncertain admission
    notices.push(sample_monitor_notice(
        "thread-1",
        "batch:batch-mira-immediate-1-02-uncertain",
        ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::AdmissionUncertain,
        },
        None,
    ));
    // 25 newer wrapped monitor chatter batches
    for i in 0..25 {
        notices.push(sample_monitor_notice(
            "thread-1",
            &format!("batch:batch-mira-immediate-1-newer-{i:02}"),
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("newer-turn-{i}")),
            },
            Some(ThreadAttentionPresentationHint::Chatter),
        ));
    }

    let total = notices.len();
    let selection = select_attention_notices_for_resume(notices, Some("live-turn"));
    let ids: Vec<&str> = selection
        .notices
        .iter()
        .map(|n| n.batch_id.as_str())
        .collect();

    assert_eq!(selection.total_ledger_count, total);
    assert_eq!(selection.notices.len(), RESUME_ATTENTION_RECENT_LIMIT + 4);
    assert_eq!(selection.omitted_chatter_count, 100 + (25 - RESUME_ATTENTION_RECENT_LIMIT));
    assert_eq!(selection.omitted_unhinted_count, 50);
    let summary = selection.summary_message().expect("summary message");
    assert!(summary.contains("117 chatter, 50 unhinted"), "{summary}");
    assert!(ids.contains(&"batch:batch-mira-immediate-1-active"));
    assert!(ids.contains(&"batch:batch-mira-immediate-1-00-direct-reply"));
    assert!(ids.contains(&"batch:batch-mira-immediate-1-01-unanswered"));
    assert!(ids.contains(&"batch:batch-mira-immediate-1-02-uncertain"));
    assert!(ids.contains(&"batch:batch-mira-immediate-1-newer-24"));
    assert!(!ids.contains(&"batch:batch-mira-immediate-1-chatter-000"));
    let reply_pos = ids
        .iter()
        .position(|id| *id == "batch:batch-mira-immediate-1-00-direct-reply")
        .unwrap();
    let newest_pos = ids
        .iter()
        .position(|id| *id == "batch:batch-mira-immediate-1-newer-24")
        .unwrap();
    assert_eq!(selection.omitted_direct_reply_count, 0);
    assert!(reply_pos < newest_pos);
}

#[test]
fn select_attention_notices_counts_overflow_direct_replies_separately_from_unhinted() {
    use codex_app_server_protocol::ThreadAttentionDelivery;
    use codex_app_server_protocol::ThreadAttentionPresentationHint;
    use codex_app_server_protocol::ThreadAttentionResponse;

    let mut notices = Vec::new();
    // 6 older typed direct replies (exceeds RESUME_ATTENTION_DIRECT_REPLY_LIMIT = 4)
    for i in 0..6 {
        notices.push(sample_monitor_notice(
            "thread-1",
            &format!("batch:batch-mira-immediate-1-direct-{i:02}"),
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("direct-turn-{i}")),
            },
            Some(ThreadAttentionPresentationHint::DirectReply),
        ));
    }
    // 10 newer chatter notices fill the 8-item recency window and push the oldest 2 direct replies out
    for i in 0..10 {
        notices.push(sample_monitor_notice(
            "thread-1",
            &format!("batch:batch-mira-immediate-1-chatter-{i:02}"),
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("chatter-turn-{i}")),
            },
            Some(ThreadAttentionPresentationHint::Chatter),
        ));
    }

    let selection = select_attention_notices_for_resume(notices, None);
    assert_eq!(selection.notices.len(), RESUME_ATTENTION_RECENT_LIMIT + RESUME_ATTENTION_DIRECT_REPLY_LIMIT);
    assert_eq!(selection.omitted_direct_reply_count, 2);
    assert_eq!(selection.omitted_chatter_count, 2);
    assert_eq!(selection.omitted_unhinted_count, 0);
    let summary = selection.summary_message().expect("summary message");
    assert!(
        summary.contains("4 earlier accepted notices omitted from startup view (2 chatter, 2 earlier direct replies;"),
        "overflow direct replies must never be mislabeled as unhinted: {summary}"
    );
}
