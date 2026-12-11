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

fn sample_notice(
    thread_id: &str,
    batch_id: &str,
    kind: codex_app_server_protocol::ThreadAttentionOriginKind,
    sender: Option<&str>,
    admission: codex_app_server_protocol::ThreadAttentionResponse,
) -> codex_app_server_protocol::ThreadAttentionNotification {
    codex_app_server_protocol::ThreadAttentionNotification {
        thread_id: thread_id.to_owned(),
        batch_id: batch_id.to_owned(),
        origins: vec![codex_app_server_protocol::ThreadAttentionOrigin {
            kind,
            source_ref: format!("ref:{batch_id}"),
            sender: sender.map(str::to_owned),
        }],
        admission,
    }
}

#[test]
fn select_attention_notices_keeps_small_history_losslessly() {
    use codex_app_server_protocol::ThreadAttentionDelivery;
    use codex_app_server_protocol::ThreadAttentionOriginKind;
    use codex_app_server_protocol::ThreadAttentionResponse;

    let notices = (0..RESUME_ATTENTION_RECENT_LIMIT)
        .map(|i| {
            sample_notice(
                "thread-1",
                &format!("batch-{i}"),
                ThreadAttentionOriginKind::Monitor,
                None,
                ThreadAttentionResponse::Accepted {
                    delivery: ThreadAttentionDelivery::Buffered,
                    turn_id: Some(format!("turn-{i}")),
                },
            )
        })
        .collect::<Vec<_>>();
    let selection = select_attention_notices_for_resume(notices.clone(), None);
    assert_eq!(selection.omitted_accepted_count, 0);
    assert_eq!(selection.total_ledger_count, notices.len());
    assert_eq!(selection.notices, notices);
}

#[test]
fn select_attention_notices_condenses_old_chatter_while_preserving_held_active_and_direct_replies() {
    use codex_app_server_protocol::ThreadAttentionDelivery;
    use codex_app_server_protocol::ThreadAttentionHeldReason;
    use codex_app_server_protocol::ThreadAttentionOriginKind;
    use codex_app_server_protocol::ThreadAttentionResponse;

    let mut notices = Vec::new();
    // 200 old monitor/periodic chatter notices
    for i in 0..200 {
        notices.push(sample_notice(
            "thread-1",
            &format!("zz-old-{i:04}"),
            if i % 2 == 0 {
                ThreadAttentionOriginKind::Monitor
            } else {
                ThreadAttentionOriginKind::Periodic
            },
            None,
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("old-turn-{i}")),
            },
        ));
    }
    // An older active-turn notice
    notices.push(sample_notice(
        "thread-1",
        "active-turn-notice",
        ThreadAttentionOriginKind::Monitor,
        None,
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Started,
            turn_id: Some("live-turn".into()),
        },
    ));
    // A fresh direct reply buried behind 25 newer monitor chatter notices
    notices.push(sample_notice(
        "thread-1",
        "00-fresh-direct-reply",
        ThreadAttentionOriginKind::DeskComment,
        Some("tiki"),
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Buffered,
            turn_id: Some("reply-turn".into()),
        },
    ));
    // An unanswered question (Held BlockingRequest)
    notices.push(sample_notice(
        "thread-1",
        "01-unanswered-question",
        ThreadAttentionOriginKind::Peer,
        Some("mira"),
        ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::BlockingRequest,
        },
    ));
    // An uncertain admission notice
    notices.push(sample_notice(
        "thread-1",
        "02-uncertain",
        ThreadAttentionOriginKind::Monitor,
        None,
        ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::AdmissionUncertain,
        },
    ));
    // 25 newer monitor chatter batches arriving after the direct reply & held items
    for i in 0..25 {
        notices.push(sample_notice(
            "thread-1",
            &format!("yy-newer-{i:02}"),
            ThreadAttentionOriginKind::Monitor,
            None,
            ThreadAttentionResponse::Accepted {
                delivery: ThreadAttentionDelivery::Buffered,
                turn_id: Some(format!("newer-turn-{i}")),
            },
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
    assert!(
        selection.notices.len() <= RESUME_ATTENTION_RECENT_LIMIT + 4,
        "expected bounded startup replay, got {} notices: {ids:?}",
        selection.notices.len()
    );
    assert_eq!(
        selection.omitted_accepted_count,
        total - selection.notices.len()
    );
    assert!(ids.contains(&"active-turn-notice"));
    assert!(ids.contains(&"00-fresh-direct-reply"));
    assert!(ids.contains(&"01-unanswered-question"));
    assert!(ids.contains(&"02-uncertain"));
    assert!(ids.contains(&"yy-newer-24"));
    assert!(!ids.contains(&"zz-old-0000"));
    // Chronological order preserved: direct reply before newest chatter
    let reply_pos = ids
        .iter()
        .position(|id| *id == "00-fresh-direct-reply")
        .unwrap();
    let newest_pos = ids.iter().position(|id| *id == "yy-newer-24").unwrap();
    assert!(reply_pos < newest_pos);
}
