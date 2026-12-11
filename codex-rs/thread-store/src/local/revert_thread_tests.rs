use codex_protocol::ThreadId;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnStartedEvent;
use codex_rollout::RolloutItem;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use tempfile::TempDir;

use super::super::LocalThreadStore;
use super::super::test_support::test_config;
use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::CreateThreadParams;
use crate::DeleteThreadParams;
use crate::ListTurnsParams;
use crate::LocalHistoryAccount;
use crate::RevertThreadParams;
use crate::SortDirection;
use crate::StoredTurnItemsView;
use crate::ThreadPersistenceMetadata;
use crate::ThreadStore;

#[tokio::test]
async fn revert_keeps_thread_id_and_hides_suffix_across_repeated_reverts() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let state_db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state database");
    let store = LocalThreadStore::new(config, Some(state_db.clone()));
    let thread_id = ThreadId::new();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                turn_completed("turn-1"),
                turn_started("turn-2"),
                turn_completed("turn-2"),
            ],
        })
        .await
        .expect("append turns");
    let original_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("source rollout path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("close source writer");
    codex_rollout::state_db::reconcile_rollout(
        Some(state_db.as_ref()),
        original_path.as_path(),
        "test-provider",
        /*builder*/ None,
        &[],
        /*archived_only*/ Some(false),
        /*new_thread_memory_mode*/ None,
    )
    .await;
    compress_rollout(original_path.as_path());

    store
        .revert_thread(RevertThreadParams {
            thread_id,
            before_turn_id: "turn-2".to_string(),
            multi_agent_version: None,
        })
        .await
        .expect("revert before second turn");
    let first_replacement_path = state_db
        .get_thread(thread_id)
        .await
        .expect("read metadata")
        .expect("thread metadata")
        .rollout_path;
    assert_ne!(first_replacement_path, original_path);
    assert_ne!(
        codex_rollout::rollout_id_from_path(first_replacement_path.as_path()),
        Some(thread_id)
    );
    let replacement_meta = codex_rollout::read_session_meta_line(first_replacement_path.as_path())
        .await
        .expect("read replacement metadata")
        .meta;
    assert_eq!(replacement_meta.id, thread_id);
    assert_eq!(
        (
            replacement_meta.account_scoped,
            replacement_meta.creator_user_id.as_deref(),
            replacement_meta.creator_account_id.as_deref()
        ),
        (true, Some("creator-user"), Some("creator-account")),
    );
    assert_eq!(replacement_meta.memory_mode, None);
    assert_eq!(
        replacement_meta.runtime_workspace_roots,
        Some(vec![home.path().join("workspace")])
    );
    assert_eq!(turn_ids(&store, thread_id).await, vec!["turn-1"]);

    // Simulate an older binary replacing the rollout without the creator fields it does not know.
    let rollout = tokio::fs::read_to_string(&first_replacement_path)
        .await
        .expect("read replacement rollout");
    let (meta_line, remaining_lines) = rollout.split_once('\n').expect("session metadata line");
    let mut meta_line: serde_json::Value = serde_json::from_str(meta_line).expect("parse metadata");
    let payload = meta_line["payload"]
        .as_object_mut()
        .expect("metadata payload");
    payload.remove("account_scoped");
    payload.remove("creator_user_id");
    payload.remove("creator_account_id");
    tokio::fs::write(
        &first_replacement_path,
        format!("{meta_line}\n{remaining_lines}"),
    )
    .await
    .expect("write legacy replacement rollout");

    for (user, expected) in [("creator-user", true), ("other-user", false)] {
        let account = LocalHistoryAccount {
            user_id: Some(user.to_string()),
            account_id: Some("creator-account".to_string()),
        };
        assert_eq!(
            account
                .includes(
                    home.path(),
                    thread_id,
                    Some(&first_replacement_path),
                    &[thread_id],
                    /*original_paths*/ &mut None,
                )
                .await,
            expected
        );
    }

    store
        .revert_thread(RevertThreadParams {
            thread_id,
            before_turn_id: "turn-1".to_string(),
            multi_agent_version: None,
        })
        .await
        .expect("revert before first turn");
    assert_eq!(turn_ids(&store, thread_id).await, Vec::<String>::new());
    let stored = state_db
        .get_thread(thread_id)
        .await
        .expect("read metadata")
        .expect("thread metadata");
    let recovered = codex_rollout::read_session_meta_line(&stored.rollout_path)
        .await
        .expect("read recovered creator metadata")
        .meta;
    assert_eq!(
        (recovered.creator_user_id, recovered.creator_account_id),
        (
            Some("creator-user".to_string()),
            Some("creator-account".to_string())
        ),
    );

    store
        .archive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("archive reverted thread");
    assert!(
        rollout_paths_for_thread(home.path(), thread_id)
            .await
            .iter()
            .all(|path| path.starts_with(home.path().join("archived_sessions")))
    );
    store
        .unarchive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("unarchive reverted thread");
    let owned_rollout_paths = rollout_paths_for_thread(home.path(), thread_id).await;
    assert_eq!(owned_rollout_paths.len(), 3);
    assert!(
        owned_rollout_paths
            .iter()
            .all(|path| path.starts_with(home.path().join("sessions")))
    );

    store
        .delete_thread(DeleteThreadParams { thread_id })
        .await
        .expect("delete reverted thread");
    for rollout_path in owned_rollout_paths {
        assert!(!rollout_path.exists());
    }
}

#[tokio::test]
async fn revert_preserves_legacy_scope_and_resolved_multi_agent_version() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let state_db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state database");
    let store = LocalThreadStore::new(config, Some(state_db.clone()));
    let other_account = LocalHistoryAccount {
        user_id: Some("other-user".to_string()),
        account_id: Some("other-account".to_string()),
    };
    let mut archived_threads = Vec::new();

    for version in [
        MultiAgentVersion::V1,
        MultiAgentVersion::V2,
        MultiAgentVersion::Disabled,
    ] {
        let thread_id = ThreadId::new();
        create_paginated_thread(&store, thread_id).await;
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started("turn-1"),
                    turn_completed("turn-1"),
                    turn_started("turn-2"),
                    turn_completed("turn-2"),
                ],
            })
            .await
            .expect("append turns");
        let path = store
            .live_rollout_path(thread_id)
            .await
            .expect("source rollout path");
        store
            .shutdown_thread(thread_id)
            .await
            .expect("close source writer");
        let contents = tokio::fs::read_to_string(&path)
            .await
            .expect("read rollout");
        // Preserve indexed offsets while turning the fixture into pre-enforcement history.
        let marker = "\"account_scoped\":true,";
        tokio::fs::write(
            &path,
            contents.replacen(marker, &" ".repeat(marker.len()), 1),
        )
        .await
        .expect("write legacy rollout");
        codex_rollout::state_db::reconcile_rollout(
            Some(state_db.as_ref()),
            path.as_path(),
            "test-provider",
            /*builder*/ None,
            &[],
            /*archived_only*/ Some(false),
            /*new_thread_memory_mode*/ None,
        )
        .await;

        // The second revert has no live version to supply and must keep the persisted one.
        for (before_turn_id, multi_agent_version) in [("turn-2", Some(version)), ("turn-1", None)] {
            store
                .revert_thread(RevertThreadParams {
                    thread_id,
                    before_turn_id: before_turn_id.to_string(),
                    multi_agent_version,
                })
                .await
                .expect("revert thread");
            let path = state_db
                .get_thread(thread_id)
                .await
                .expect("read metadata")
                .expect("thread metadata")
                .rollout_path;
            let meta = codex_rollout::read_session_meta_line(&path)
                .await
                .expect("read replacement metadata");
            assert_eq!(
                (meta.meta.multi_agent_version, meta.meta.account_scoped),
                (Some(version), false)
            );
            assert!(
                other_account
                    .includes(
                        home.path(),
                        thread_id,
                        Some(&path),
                        &[thread_id],
                        /*original_paths*/ &mut None,
                    )
                    .await
            );
        }
        store
            .archive_thread(ArchiveThreadParams { thread_id })
            .await
            .expect("archive reverted legacy thread");
        let path = state_db
            .get_thread(thread_id)
            .await
            .expect("read archived metadata")
            .expect("archived thread")
            .rollout_path;
        archived_threads.push((thread_id, path));
    }
    let page_thread_ids: Vec<_> = archived_threads.iter().map(|(id, _)| *id).collect();
    let mut original_paths = None;
    for (thread_id, path) in archived_threads {
        assert!(
            other_account
                .includes(
                    home.path(),
                    thread_id,
                    Some(&path),
                    &page_thread_ids,
                    &mut original_paths,
                )
                .await
        );
    }
}

async fn rollout_paths_for_thread(
    home: &std::path::Path,
    thread_id: ThreadId,
) -> Vec<std::path::PathBuf> {
    codex_rollout::RolloutReferenceIndex::scan(home)
        .await
        .expect("scan rollout references")
        .rollouts_for_thread(thread_id)
        .map(|(_, path)| path.to_path_buf())
        .collect()
}

fn paginated_params(store: &LocalThreadStore, thread_id: ThreadId) -> CreateThreadParams {
    CreateThreadParams {
        attached_thread: false,
        creator_user_id: Some("creator-user".to_string()),
        creator_account_id: Some("creator-account".to_string()),
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        last_inherited_turn_id: None,
        parent_thread_id: None,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "test_originator".to_string(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode: ThreadHistoryMode::Paginated,
        history_base: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: Some(vec![store.config.codex_home.join("workspace").abs()]),
        metadata: ThreadPersistenceMetadata {
            cwd: Some(std::env::current_dir().expect("cwd")),
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
        },
    }
}

async fn create_paginated_thread(store: &LocalThreadStore, thread_id: ThreadId) {
    store
        .create_thread(paginated_params(store, thread_id))
        .await
        .expect("create paginated thread");
}

async fn turn_ids(store: &LocalThreadStore, thread_id: ThreadId) -> Vec<String> {
    store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("list turns")
        .turns
        .into_iter()
        .map(|turn| turn.turn_id)
        .collect()
}

fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        root_turn_id: None,
        trace_id: None,
        started_at: Some(10),
        model_context_window: None,
        collaboration_mode_kind: Default::default(),
    }))
}

fn turn_completed(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        root_turn_id: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        last_agent_message: None,
        error: None,
        started_at: Some(10),
        completed_at: Some(20),
        duration_ms: Some(10_000),
        time_to_first_token_ms: None,
    }))
}

fn compress_rollout(path: &std::path::Path) {
    let contents = std::fs::read(path).expect("read rollout");
    let compressed = zstd::stream::encode_all(contents.as_slice(), 3).expect("compress rollout");
    std::fs::write(path.with_extension("jsonl.zst"), compressed).expect("write compressed rollout");
    std::fs::remove_file(path).expect("remove plain rollout");
}

#[tokio::test]
async fn canonical_attention_revert_cold_resume_refuses_receipts_and_keeps_foreground() {
    let home = TempDir::new().unwrap();
    let config = test_config(home.path());
    let db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .unwrap();
    let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
    let id = ThreadId::new();
    create_paginated_thread(&store, id).await;
    let receipt = RolloutItem::EventMsg(EventMsg::ThreadAttention(
        codex_protocol::attention::ThreadAttentionNotification {
            thread_id: id.to_string(),
            batch_id: "receipt".into(),
            origins: vec![codex_protocol::attention::ThreadAttentionOrigin {
                kind: codex_protocol::attention::ThreadAttentionOriginKind::Peer,
                source_ref: "fixture:reverted".into(),
                sender: None,
            }],
            admission: codex_protocol::attention::ThreadAttentionResponse::Held {
                reason: codex_protocol::attention::ThreadAttentionHeldReason::AdmissionUncertain,
            },
            presentation_hint: None,
        },
    ));
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: vec![
                turn_started("one"),
                turn_completed("one"),
                turn_started("two"),
                receipt,
                turn_completed("two"),
            ],
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .load_canonical_attention_receipts(id)
            .await
            .unwrap()
            .notices
            .len(),
        1
    );
    let path = store.live_rollout_path(id).await.unwrap();
    store.shutdown_thread(id).await.unwrap();
    codex_rollout::state_db::reconcile_rollout(
        Some(db.as_ref()),
        &path,
        "test-provider",
        None,
        &[],
        Some(false),
        None,
    )
    .await;
    let contents = std::fs::read_to_string(&path).unwrap();
    let (head, rest) = contents.split_once('\n').unwrap();
    let mut head: serde_json::Value = serde_json::from_str(head).unwrap();
    head["payload"]["attention_receipt_lifetime_version"] = 2.into();
    // An explicit unsupported version is not an unmarked old standalone session.
    // Preserve model projection byte coordinates.
    let rewritten_head = head.to_string();
    assert!(rewritten_head.len() <= contents.split_once('\n').unwrap().0.len());
    let padding = " ".repeat(contents.split_once('\n').unwrap().0.len() - rewritten_head.len());
    std::fs::write(&path, format!("{rewritten_head}{padding}\n{rest}")).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        contents.len() as u64
    );
    store
        .revert_thread(RevertThreadParams {
            thread_id: id,
            before_turn_id: "two".into(),
            multi_agent_version: None,
        })
        .await
        .unwrap();
    assert_eq!(turn_ids(&store, id).await, vec!["one"]);
    let path = db.get_thread(id).await.unwrap().unwrap().rollout_path;
    assert_eq!(
        codex_rollout::read_session_meta_line(&path)
            .await
            .unwrap()
            .meta
            .attention_receipt_lifetime_version,
        Some(0)
    );
    let cold = LocalThreadStore::new(config, Some(db));
    cold.resume_thread(crate::ResumeThreadParams {
        thread_id: id,
        rollout_path: Some(path),
        history: None,
        history_revision: None,
        include_archived: false,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(std::env::current_dir().unwrap()),
            model_provider: "test-provider".into(),
            memory_mode: ThreadMemoryMode::Enabled,
        },
    })
    .await
    .unwrap();
    let err = cold
        .load_canonical_attention_receipts(id)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("receipt lifetime version"));
    assert_eq!(turn_ids(&cold, id).await, vec!["one"]);
    let foreground = cold
        .load_latest_model_context(crate::LoadThreadHistoryParams {
            thread_id: id,
            include_archived: false,
        })
        .await
        .expect("reverted foreground model context remains readable");
    assert_eq!(foreground.thread_id, id);
    assert!(foreground.items.iter().any(
        |item| matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(turn), .. } if turn.turn_id == "one")
    ));
    assert!(!foreground.items.iter().any(
        |item| matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(turn), .. } if turn.turn_id == "two")
    ));
    cold.shutdown_thread(id).await.unwrap();
}

fn preservation_notices(
    id: ThreadId,
    uncertain: bool,
) -> Vec<codex_protocol::attention::ThreadAttentionNotification> {
    use codex_protocol::attention::*;
    let held = ThreadAttentionNotification {
        thread_id: id.to_string(),
        batch_id: "z-held".into(),
        origins: vec![ThreadAttentionOrigin {
            kind: ThreadAttentionOriginKind::Peer,
            source_ref: "fixture:shared".into(),
            sender: None,
        }],
        admission: ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::BlockingRequest,
        },
        presentation_hint: None,
    };
    let mut admitted = held.clone();
    admitted.batch_id = "a-admitted".into();
    admitted.admission = if uncertain {
        ThreadAttentionResponse::Held {
            reason: ThreadAttentionHeldReason::AdmissionUncertain,
        }
    } else {
        ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Started,
            turn_id: Some("two".into()),
        }
    };
    vec![held, admitted]
}

async fn cold_preserved(
    config: super::super::LocalThreadStoreConfig,
    db: std::sync::Arc<codex_state::StateRuntime>,
    id: ThreadId,
    expected: &[codex_protocol::attention::ThreadAttentionNotification],
) -> LocalThreadStore {
    let path = db.get_thread(id).await.unwrap().unwrap().rollout_path;
    assert_eq!(
        codex_rollout::read_session_meta_line(&path)
            .await
            .unwrap()
            .meta
            .attention_receipt_lifetime_version,
        Some(1)
    );
    let cold = LocalThreadStore::new(config, Some(db));
    cold.resume_thread(crate::ResumeThreadParams {
        thread_id: id,
        rollout_path: Some(path),
        history: None,
        history_revision: None,
        include_archived: false,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(std::env::current_dir().unwrap()),
            model_provider: "test-provider".into(),
            memory_mode: ThreadMemoryMode::Enabled,
        },
    })
    .await
    .unwrap();
    let captured = cold.load_canonical_attention_receipts(id).await.unwrap();
    let reduced = crate::reduce_attention_receipts(id, captured.notices).unwrap();
    assert_eq!(
        crate::attention_receipts_for_preservation(reduced),
        expected
    );
    cold.shutdown_thread(id).await.unwrap();
    cold
}

#[tokio::test]
async fn canonical_attention_revert_preserves_lifetime_across_retained_and_excluded_prefixes() {
    for uncertain in [false, true] {
        for first_boundary in ["two", "three"] {
            let home = TempDir::new().unwrap();
            let config = test_config(home.path());
            let db = codex_state::StateRuntime::init(
                config.sqlite.clone(),
                config.default_model_provider_id.clone(),
            )
            .await
            .unwrap();
            let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
            let id = ThreadId::new();
            create_paginated_thread(&store, id).await;
            let expected = preservation_notices(id, uncertain);
            let mut items = vec![
                turn_started("one"),
                turn_completed("one"),
                turn_started("two"),
            ];
            items.extend(
                expected
                    .iter()
                    .cloned()
                    .map(|n| RolloutItem::EventMsg(EventMsg::ThreadAttention(n))),
            );
            items.extend([
                turn_completed("two"),
                turn_started("three"),
                turn_completed("three"),
            ]);
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: id,
                    items,
                })
                .await
                .unwrap();
            let path = store.live_rollout_path(id).await.unwrap();
            store.shutdown_thread(id).await.unwrap();
            codex_rollout::state_db::reconcile_rollout(
                Some(db.as_ref()),
                &path,
                "test-provider",
                None,
                &[],
                Some(false),
                None,
            )
            .await;
            compress_rollout(&path);
            store
                .revert_thread(RevertThreadParams {
                    thread_id: id,
                    before_turn_id: first_boundary.into(),
                    multi_agent_version: None,
                })
                .await
                .unwrap();
            let cold = cold_preserved(config.clone(), db.clone(), id, &expected).await;
            let expected_turns = if first_boundary == "two" {
                vec!["one"]
            } else {
                vec!["one", "two"]
            };
            assert_eq!(turn_ids(&cold, id).await, expected_turns);
            cold.revert_thread(RevertThreadParams {
                thread_id: id,
                before_turn_id: "one".into(),
                multi_agent_version: None,
            })
            .await
            .unwrap();
            let cold = cold_preserved(config, db, id, &expected).await;
            assert!(turn_ids(&cold, id).await.is_empty());
        }
    }
}

#[tokio::test]
async fn canonical_attention_revert_into_parent_prefix_keeps_only_child_receipt_lifetime() {
    let home = TempDir::new().unwrap();
    let config = test_config(home.path());
    let db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .unwrap();
    let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
    let parent = ThreadId::new();
    let child = ThreadId::new();
    create_paginated_thread(&store, parent).await;
    let mut items = vec![
        turn_started("parent-one"),
        turn_completed("parent-one"),
        turn_started("parent-two"),
    ];
    items.extend(
        preservation_notices(parent, false)
            .into_iter()
            .map(|n| RolloutItem::EventMsg(EventMsg::ThreadAttention(n))),
    );
    items.push(turn_completed("parent-two"));
    store
        .append_items(AppendThreadItemsParams {
            thread_id: parent,
            items,
        })
        .await
        .unwrap();
    let prepared = store
        .prepare_fork(crate::PrepareForkParams {
            thread_id: parent,
            boundary: crate::ForkBoundary::Latest,
        })
        .await
        .unwrap();
    let mut params = paginated_params(&store, child);
    params.forked_from_id = Some(parent);
    params.history_base = prepared.history_base;
    store.create_thread(params).await.unwrap();
    drop(prepared);
    let expected = preservation_notices(child, true);
    let mut items = vec![turn_started("child")];
    items.extend(
        expected
            .iter()
            .cloned()
            .map(|n| RolloutItem::EventMsg(EventMsg::ThreadAttention(n))),
    );
    items.push(turn_completed("child"));
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child,
            items,
        })
        .await
        .unwrap();
    let path = store.live_rollout_path(child).await.unwrap();
    store.shutdown_thread(child).await.unwrap();
    codex_rollout::state_db::reconcile_rollout(
        Some(db.as_ref()),
        &path,
        "test-provider",
        None,
        &[],
        Some(false),
        None,
    )
    .await;
    store
        .revert_thread(RevertThreadParams {
            thread_id: child,
            before_turn_id: "parent-two".into(),
            multi_agent_version: None,
        })
        .await
        .unwrap();
    let cold = cold_preserved(config.clone(), db.clone(), child, &expected).await;
    assert_eq!(turn_ids(&cold, child).await, vec!["parent-one"]);
    cold.revert_thread(RevertThreadParams {
        thread_id: child,
        before_turn_id: "parent-one".into(),
        multi_agent_version: None,
    })
    .await
    .unwrap();
    let cold = cold_preserved(config, db, child, &expected).await;
    assert!(turn_ids(&cold, child).await.is_empty());
    // The child's shared source reference did not mutate the parent's quarantine.
    let parent_reduced = crate::reduce_attention_receipts(
        parent,
        store
            .load_canonical_attention_receipts(parent)
            .await
            .unwrap()
            .notices,
    )
    .unwrap();
    assert_eq!(parent_reduced.len(), 2);
}

#[tokio::test]
async fn canonical_attention_failed_staged_receipt_write_and_cas_keep_original_authoritative() {
    let home = TempDir::new().unwrap();
    let config = test_config(home.path());
    let db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .unwrap();
    let store = LocalThreadStore::new(config, Some(db.clone()));
    let id = ThreadId::new();
    create_paginated_thread(&store, id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: vec![turn_started("one"), turn_completed("one")],
        })
        .await
        .unwrap();
    let original = store.live_rollout_path(id).await.unwrap();
    store.shutdown_thread(id).await.unwrap();
    codex_rollout::state_db::reconcile_rollout(
        Some(db.as_ref()),
        &original,
        "test-provider",
        None,
        &[],
        Some(false),
        None,
    )
    .await;
    let meta = codex_rollout::read_session_meta_line(&original)
        .await
        .unwrap()
        .meta;
    let (_guards, _) = super::super::attention::lock_replacement(&store, id, original.clone())
        .await
        .unwrap();
    let fence = store.acquire_writer_lock(id).unwrap();
    let (staged, _replacement) =
        super::create_replacement_recorder(&store, meta, ThreadId::new(), None, None, fence, true)
            .await
            .unwrap();
    staged.persist().await.unwrap();
    staged.shutdown().await.unwrap();
    // A closed staged writer cannot accept the receipt append. This error is
    // returned before publication and cannot change the existing pointer.
    assert!(
        super::stage_replacement_receipts(&staged, Some(preservation_notices(id, true)))
            .await
            .is_err()
    );
    assert_eq!(
        db.get_thread(id).await.unwrap().unwrap().rollout_path,
        original
    );
    assert!(original.exists());
    // Prepare a complete canonical file for the real losing-CAS control.
    let abandoned_stage = staged.rollout_path().to_path_buf();
    drop(staged);
    tokio::fs::remove_file(abandoned_stage).await.unwrap();
    let fence = store.acquire_writer_lock(id).unwrap();
    let meta = codex_rollout::read_session_meta_line(&original)
        .await
        .unwrap()
        .meta;
    let (staged, replacement) =
        super::create_replacement_recorder(&store, meta, ThreadId::new(), None, None, fence, true)
            .await
            .unwrap();
    let _staged =
        super::prepare_replacement(staged, &replacement, Some(preservation_notices(id, true)))
            .await
            .unwrap();
    assert!(replacement.exists());
    // A losing pointer CAS removes precisely its complete canonical replacement.
    assert!(matches!(
        super::publish_replacement(
            &db,
            id,
            home.path().join("wrong-generation.jsonl").as_path(),
            &replacement
        )
        .await,
        Err(crate::ThreadStoreError::Conflict { .. })
    ));
    assert!(!replacement.exists());
    assert!(original.exists());
    assert_eq!(
        db.get_thread(id).await.unwrap().unwrap().rollout_path,
        original
    );
}

#[tokio::test]
async fn canonical_attention_closed_capture_blocks_archive_until_replacement_guards_release() {
    let home = TempDir::new().unwrap();
    let config = test_config(home.path());
    let db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .unwrap();
    let store = LocalThreadStore::new(config, Some(db.clone()));
    let id = ThreadId::new();
    create_paginated_thread(&store, id).await;
    let expected = preservation_notices(id, true);
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: expected
                .iter()
                .cloned()
                .map(|n| RolloutItem::EventMsg(EventMsg::ThreadAttention(n)))
                .collect(),
        })
        .await
        .unwrap();
    let path = store.live_rollout_path(id).await.unwrap();
    store.shutdown_thread(id).await.unwrap();
    codex_rollout::state_db::reconcile_rollout(
        Some(db.as_ref()),
        &path,
        "test-provider",
        None,
        &[],
        Some(false),
        None,
    )
    .await;
    let (guards, lineage) = super::super::attention::lock_replacement(&store, id, path.clone())
        .await
        .unwrap();
    let archive_store = store.clone();
    let mut archive = tokio::spawn(async move {
        archive_store
            .archive_thread(ArchiveThreadParams { thread_id: id })
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut archive)
            .await
            .is_err()
    );
    assert_eq!(
        super::super::attention::preservation_under_guards(
            id,
            lineage,
            false,
            std::sync::Arc::clone(&guards)
        )
        .await
        .unwrap(),
        expected
    );
    drop(guards);
    tokio::time::timeout(std::time::Duration::from_secs(2), archive)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!path.exists());
    let archived = db.get_thread(id).await.unwrap().unwrap().rollout_path;
    assert!(archived.starts_with(home.path().join("archived_sessions")));
    // The same owner set can follow the original path after archive wins.
    let (_guards, lineage) = super::super::attention::lock_replacement(&store, id, path)
        .await
        .unwrap();
    assert_eq!(
        super::super::attention::preservation_under_guards(
            id,
            lineage,
            false,
            std::sync::Arc::clone(&_guards)
        )
        .await
        .unwrap(),
        expected
    );
}

async fn historical_replacement_without_lifetime_proof(
    store: &LocalThreadStore,
    db: &codex_state::StateRuntime,
    id: ThreadId,
    before: &str,
) -> std::path::PathBuf {
    let source = db.get_thread(id).await.unwrap().unwrap().rollout_path;
    let prepared = store
        .prepare_fork(crate::PrepareForkParams {
            thread_id: id,
            boundary: crate::ForkBoundary::BeforeTurn(before.into()),
        })
        .await
        .unwrap();
    let base = prepared.history_base;
    drop(prepared);
    let meta = codex_rollout::read_session_meta_line(&source)
        .await
        .unwrap()
        .meta;
    let (_guards, _) = super::super::attention::lock_replacement(store, id, source.clone())
        .await
        .unwrap();
    let fence = store.acquire_writer_lock(id).unwrap();
    // Reproduce the old writer: valid model base, same logical ID, no receipt copy
    // or lifetime promise. Use the real recorder and publication CAS.
    let (staged, replacement) =
        super::create_replacement_recorder(store, meta, ThreadId::new(), base, None, fence, false)
            .await
            .unwrap();
    let _staged = super::prepare_replacement(staged, &replacement, None)
        .await
        .unwrap();
    super::publish_replacement(db, id, &source, &replacement)
        .await
        .unwrap();
    replacement
}

async fn resume_historic_fixture(store: &LocalThreadStore, id: ThreadId, path: std::path::PathBuf) {
    store
        .resume_thread(crate::ResumeThreadParams {
            thread_id: id,
            rollout_path: Some(path),
            history: None,
            history_revision: None,
            include_archived: false,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(std::env::current_dir().unwrap()),
                model_provider: "test-provider".into(),
                memory_mode: ThreadMemoryMode::Enabled,
            },
        })
        .await
        .unwrap();
}

async fn assert_historic_refusal(
    config: super::super::LocalThreadStoreConfig,
    db: std::sync::Arc<codex_state::StateRuntime>,
    id: ThreadId,
) {
    let path = db.get_thread(id).await.unwrap().unwrap().rollout_path;
    let cold = LocalThreadStore::new(config, Some(db));
    resume_historic_fixture(&cold, id, path).await;
    let error = cold
        .load_canonical_attention_receipts(id)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("receipt lifetime version"));
    let foreground = cold
        .load_latest_model_context(crate::LoadThreadHistoryParams {
            thread_id: id,
            include_archived: false,
        })
        .await
        .unwrap();
    assert_eq!(foreground.thread_id, id);
    assert_eq!(turn_ids(&cold, id).await, vec!["one"]);
    assert!(!foreground.items.iter().any(|item| matches!(
        item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(turn), .. }
            if turn.turn_id == "two" || turn.turn_id == "middle"
    )));
    cold.shutdown_thread(id).await.unwrap();
}

#[tokio::test]
async fn canonical_attention_historic_v1_ancestor_and_empty_journal_do_not_prove_target() {
    for uncertain in [false, true] {
        let home = TempDir::new().unwrap();
        let config = test_config(home.path());
        let db = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .unwrap();
        let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
        let id = ThreadId::new();
        create_paginated_thread(&store, id).await;
        let expected = preservation_notices(id, uncertain);
        let mut items = vec![
            turn_started("one"),
            turn_completed("one"),
            turn_started("two"),
        ];
        items.extend(
            expected
                .iter()
                .cloned()
                .map(|notice| RolloutItem::EventMsg(EventMsg::ThreadAttention(notice))),
        );
        items.push(turn_completed("two"));
        store
            .append_items(AppendThreadItemsParams {
                thread_id: id,
                items,
            })
            .await
            .unwrap();
        let source = store.live_rollout_path(id).await.unwrap();
        assert_eq!(
            crate::attention_receipts_for_preservation(
                crate::reduce_attention_receipts(
                    id,
                    store
                        .load_canonical_attention_receipts(id)
                        .await
                        .unwrap()
                        .notices,
                )
                .unwrap()
            ),
            expected
        );
        store.shutdown_thread(id).await.unwrap();
        codex_rollout::state_db::reconcile_rollout(
            Some(db.as_ref()),
            &source,
            "test-provider",
            None,
            &[],
            Some(false),
            None,
        )
        .await;
        let replacement =
            historical_replacement_without_lifetime_proof(&store, db.as_ref(), id, "two").await;
        let index = codex_rollout::RolloutReferenceIndex::scan(home.path())
            .await
            .unwrap();
        assert_eq!(index.rollouts_for_thread(id).count(), 2);
        let replacement_id = codex_rollout::rollout_id_from_path(&replacement).unwrap();
        let source_id = codex_rollout::rollout_id_from_path(&source).unwrap();
        assert_eq!(
            index.history_base(replacement_id).unwrap().thread_id,
            source_id
        );
        assert_eq!(
            codex_rollout::read_session_meta_line(&source)
                .await
                .unwrap()
                .meta
                .attention_receipt_lifetime_version,
            Some(1)
        );
        assert_eq!(
            codex_rollout::read_session_meta_line(&replacement)
                .await
                .unwrap()
                .meta
                .attention_receipt_lifetime_version,
            Some(0)
        );
        // Model-format classification cannot promote receipt readiness.
        let report = store
            .migrate_rollouts(crate::RolloutMigrationOptions {
                thread_ids: vec![id],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(report.outcomes.len(), 2);
        assert!(
            report
                .outcomes
                .iter()
                .all(|outcome| outcome.status == crate::RolloutMigrationStatus::AlreadyPaginated)
        );
        assert_historic_refusal(config.clone(), db.clone(), id).await;
        let journal = home
            .path()
            .join("rollout-migrations")
            .join(format!("{id}.pending"));
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        std::fs::write(&journal, b"").unwrap();
        assert_eq!(std::fs::metadata(&journal).unwrap().len(), 0);
        assert_historic_refusal(config, db, id).await;
    }
}

#[tokio::test]
async fn canonical_attention_historic_skipped_generation_refuses_with_or_without_retained_file() {
    for uncertain in [false, true] {
        for remove_middle in [false, true] {
            let home = TempDir::new().unwrap();
            let config = test_config(home.path());
            let db = codex_state::StateRuntime::init(
                config.sqlite.clone(),
                config.default_model_provider_id.clone(),
            )
            .await
            .unwrap();
            let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
            let id = ThreadId::new();
            create_paginated_thread(&store, id).await;
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: id,
                    items: vec![
                        turn_started("one"),
                        turn_completed("one"),
                        turn_started("two"),
                        turn_completed("two"),
                        turn_started("three"),
                        turn_completed("three"),
                    ],
                })
                .await
                .unwrap();
            let root = store.live_rollout_path(id).await.unwrap();
            store.shutdown_thread(id).await.unwrap();
            codex_rollout::state_db::reconcile_rollout(
                Some(db.as_ref()),
                &root,
                "test-provider",
                None,
                &[],
                Some(false),
                None,
            )
            .await;
            store
                .revert_thread(RevertThreadParams {
                    thread_id: id,
                    before_turn_id: "three".into(),
                    multi_agent_version: None,
                })
                .await
                .unwrap();
            let middle_path = db.get_thread(id).await.unwrap().unwrap().rollout_path;
            let middle = LocalThreadStore::new(config.clone(), Some(db.clone()));
            resume_historic_fixture(&middle, id, middle_path.clone()).await;
            let expected = preservation_notices(id, uncertain);
            let mut items = vec![turn_started("middle")];
            items.extend(
                expected
                    .iter()
                    .cloned()
                    .map(|notice| RolloutItem::EventMsg(EventMsg::ThreadAttention(notice))),
            );
            items.push(turn_completed("middle"));
            middle
                .append_items(AppendThreadItemsParams {
                    thread_id: id,
                    items,
                })
                .await
                .unwrap();
            assert_eq!(
                crate::attention_receipts_for_preservation(
                    crate::reduce_attention_receipts(
                        id,
                        middle
                            .load_canonical_attention_receipts(id)
                            .await
                            .unwrap()
                            .notices,
                    )
                    .unwrap()
                ),
                expected
            );
            middle.shutdown_thread(id).await.unwrap();
            codex_rollout::state_db::reconcile_rollout(
                Some(db.as_ref()),
                &middle_path,
                "test-provider",
                None,
                &[],
                Some(false),
                None,
            )
            .await;
            let latest =
                historical_replacement_without_lifetime_proof(&middle, db.as_ref(), id, "two")
                    .await;
            let meta = codex_rollout::read_session_meta_line(&latest)
                .await
                .unwrap()
                .meta;
            assert_eq!(
                meta.history_base.unwrap().thread_id,
                codex_rollout::rollout_id_from_path(&root).unwrap()
            );
            assert_ne!(
                meta.history_base.unwrap().thread_id,
                codex_rollout::rollout_id_from_path(&middle_path).unwrap()
            );
            if remove_middle {
                std::fs::remove_file(&middle_path).unwrap();
            }
            let index = codex_rollout::RolloutReferenceIndex::scan(home.path())
                .await
                .unwrap();
            assert_eq!(
                index.rollouts_for_thread(id).count(),
                if remove_middle { 2 } else { 3 }
            );
            assert_historic_refusal(config, db, id).await;
        }
    }
}

#[tokio::test]
async fn canonical_attention_unpublished_failed_replacement_never_claims_empty() {
    // Returned persistence failure, cancellation/drop, and unwind all retire staging.
    for failure_mode in 0..3 {
        let home = TempDir::new().unwrap();
        let config = test_config(home.path());
        let db = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .unwrap();
        let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
        let id = ThreadId::new();
        create_paginated_thread(&store, id).await;
        let expected = preservation_notices(id, true);
        store
            .append_items(AppendThreadItemsParams {
                thread_id: id,
                items: expected
                    .iter()
                    .cloned()
                    .map(|notice| RolloutItem::EventMsg(EventMsg::ThreadAttention(notice)))
                    .collect(),
            })
            .await
            .unwrap();
        let source = store.live_rollout_path(id).await.unwrap();
        store.shutdown_thread(id).await.unwrap();
        codex_rollout::state_db::reconcile_rollout(
            Some(db.as_ref()),
            &source,
            "test-provider",
            None,
            &[],
            Some(false),
            None,
        )
        .await;
        let meta = codex_rollout::read_session_meta_line(&source)
            .await
            .unwrap()
            .meta;
        let (guards, _) = super::super::attention::lock_replacement(&store, id, source.clone())
            .await
            .unwrap();
        let fence = store.acquire_writer_lock(id).unwrap();
        let (staged, canonical_path) = super::create_replacement_recorder(
            &store,
            meta,
            ThreadId::new(),
            None,
            None,
            fence,
            true,
        )
        .await
        .unwrap();
        let orphan = staged.rollout_path().to_path_buf();
        staged.persist().await.unwrap();
        if failure_mode == 0 {
            staged.shutdown().await.unwrap();
            // The real preparation owner must clean up even when persist cannot run.
            assert!(
                super::prepare_replacement(staged, &canonical_path, Some(expected.clone()))
                    .await
                    .is_err()
            );
        } else {
            // Queue actual receipt IO, then cancel/unwind the unpublished owner.
            staged
                .record_canonical_items(
                    &expected
                        .iter()
                        .cloned()
                        .map(|notice| RolloutItem::EventMsg(EventMsg::ThreadAttention(notice)))
                        .collect::<Vec<_>>(),
                )
                .await
                .unwrap();
            let unpublished = super::UnpublishedReplacement::new(staged);
            if failure_mode == 1 {
                drop(unpublished);
            } else {
                assert!(
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                        let _unpublished = unpublished;
                        panic!("cancel unpublished replacement by unwinding");
                    }))
                    .is_err()
                );
            }
        }
        // Fence release occurs only after queued IO drains and cleanup removes the file.
        let released_fence = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Ok(fence) = store.acquire_writer_lock(id) {
                    break fence;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(!orphan.exists());
        assert_eq!(
            db.get_thread(id).await.unwrap().unwrap().rollout_path,
            source
        );
        assert!(source.exists());
        drop(released_fence);
        drop(guards);
        let unsupported = LocalThreadStore::new(config.clone(), None);
        assert!(
            unsupported
                .resume_thread(crate::ResumeThreadParams {
                    thread_id: id,
                    rollout_path: Some(orphan),
                    history: None,
                    history_revision: None,
                    include_archived: false,
                    metadata: ThreadPersistenceMetadata {
                        cwd: Some(std::env::current_dir().unwrap()),
                        model_provider: "test-provider".into(),
                        memory_mode: ThreadMemoryMode::Enabled,
                    },
                })
                .await
                .is_err()
        );
        let cold = LocalThreadStore::new(config, None);
        resume_historic_fixture(&cold, id, source).await;
        assert_eq!(
            cold.load_canonical_attention_receipts(id)
                .await
                .unwrap()
                .notices,
            expected
        );
        cold.shutdown_thread(id).await.unwrap();
    }
}

#[tokio::test]
async fn canonical_attention_crash_orphan_ordinary_resume_never_claims_empty() {
    for published in [false, true] {
        for missing_row in [false, true] {
            let home = TempDir::new().unwrap();
            let config = test_config(home.path());
            let db = codex_state::StateRuntime::init(
                config.sqlite.clone(),
                config.default_model_provider_id.clone(),
            )
            .await
            .unwrap();
            let store = LocalThreadStore::new(config.clone(), Some(db.clone()));
            let id = ThreadId::new();
            create_paginated_thread(&store, id).await;
            let expected = preservation_notices(id, true);
            let mut items = vec![
                turn_started("one"),
                turn_completed("one"),
                turn_started("two"),
            ];
            items.extend(
                expected
                    .iter()
                    .cloned()
                    .map(|notice| RolloutItem::EventMsg(EventMsg::ThreadAttention(notice))),
            );
            items.push(turn_completed("two"));
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: id,
                    items,
                })
                .await
                .unwrap();
            let source = store.live_rollout_path(id).await.unwrap();
            store.shutdown_thread(id).await.unwrap();
            codex_rollout::state_db::reconcile_rollout(
                Some(db.as_ref()),
                &source,
                "test-provider",
                None,
                &[],
                Some(false),
                None,
            )
            .await;
            let prepared = store
                .prepare_fork(crate::PrepareForkParams {
                    thread_id: id,
                    boundary: crate::ForkBoundary::BeforeTurn("two".into()),
                })
                .await
                .unwrap();
            let base = prepared.history_base;
            drop(prepared);
            let meta = codex_rollout::read_session_meta_line(&source)
                .await
                .unwrap()
                .meta;
            let (guards, _) = super::super::attention::lock_replacement(&store, id, source.clone())
                .await
                .unwrap();
            let fence = store.acquire_writer_lock(id).unwrap();
            let (staged, canonical_path) = super::create_replacement_recorder(
                &store,
                meta,
                ThreadId::new(),
                base,
                None,
                fence,
                true,
            )
            .await
            .unwrap();
            let staged_path = staged.rollout_path().to_path_buf();
            assert!(
                staged_path
                    .file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .ends_with(".replacement.tmp")
            );
            if published {
                let recorder =
                    super::prepare_replacement(staged, &canonical_path, Some(expected.clone()))
                        .await
                        .unwrap();
                assert!(!staged_path.exists());
                assert!(canonical_path.exists());
                // Simulate death after complete publication but before submitting pointer CAS.
                drop(recorder);
            } else {
                staged.persist().await.unwrap();
                staged.shutdown().await.unwrap();
                assert!(
                    super::stage_replacement_receipts(&staged, Some(expected.clone()))
                        .await
                        .is_err()
                );
                // Simulate process death: bypass the async Drop cleanup owner altogether.
                drop(staged);
                assert!(staged_path.exists());
                assert!(!canonical_path.exists());
            }
            assert_eq!(
                db.get_thread(id).await.unwrap().unwrap().rollout_path,
                source
            );
            drop(guards);
            if missing_row {
                db.delete_thread(id).await.unwrap();
                assert!(db.get_thread(id).await.unwrap().is_none());
            }
            let cold = LocalThreadStore::new(config, missing_row.then(|| db.clone()));
            cold.resume_thread(crate::ResumeThreadParams {
                thread_id: id,
                rollout_path: None,
                history: None,
                history_revision: None,
                include_archived: false,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(std::env::current_dir().unwrap()),
                    model_provider: "test-provider".into(),
                    memory_mode: ThreadMemoryMode::Enabled,
                },
            })
            .await
            .unwrap();
            assert_eq!(
                cold.live_rollout_path(id).await.unwrap(),
                if published { canonical_path } else { source }
            );
            assert_eq!(
                crate::attention_receipts_for_preservation(
                    crate::reduce_attention_receipts(
                        id,
                        cold.load_canonical_attention_receipts(id)
                            .await
                            .unwrap()
                            .notices,
                    )
                    .unwrap()
                ),
                expected
            );
            let foreground = cold
                .load_latest_model_context(crate::LoadThreadHistoryParams {
                    thread_id: id,
                    include_archived: false,
                })
                .await
                .unwrap();
            let turns = foreground
                .items
                .iter()
                .filter_map(|item| match item {
                    RolloutItem::EventMsg { event: EventMsg::TurnStarted(turn), .. } => {
                        Some(turn.turn_id.as_str())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                turns,
                if published {
                    vec!["one"]
                } else {
                    vec!["one", "two"]
                }
            );
            cold.shutdown_thread(id).await.unwrap();
        }
    }
}
