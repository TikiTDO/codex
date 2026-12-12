//! Runtime attention is a source coordinate, not foreground user authorization.

use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use ts_rs::TS;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub enum ThreadAttentionOriginKind {
    Peer,
    Desk,
    DeskComment,
    Monitor,
    Periodic,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(export_to = "v2/")]
pub struct ThreadAttentionOrigin {
    pub kind: ThreadAttentionOriginKind,
    pub source_ref: String,
    /// A routing label, never authentication or operator authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub sender: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub enum ThreadAttentionDelivery {
    Started,
    Buffered,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub enum ThreadAttentionHeldReason {
    BlockingRequest,
    Busy,
    PlanMode,
    PendingTriggerTurn,
    ServerDraining,
    /// A durable intent exists but no final receipt survived. Never retry it blindly.
    AdmissionUncertain,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(tag = "status", rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub enum ThreadAttentionResponse {
    /// Context admission only, not model consumption or operator authorization.
    #[serde(rename_all = "camelCase")]
    Accepted {
        delivery: ThreadAttentionDelivery,
        turn_id: Option<String>,
    },
    Held {
        reason: ThreadAttentionHeldReason,
    },
}

/// Optional, receipt-neutral presentation hint supplied by the caller's routing policy.
/// Absence means unknown/unclassified, never chatter. Never alters source binding or quarantine.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub enum ThreadAttentionPresentationHint {
    DirectReply,
    Chatter,
}

/// A thread-scoped notice persists independently of model-visible messages.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct ThreadAttentionNotification {
    pub thread_id: String,
    pub batch_id: String,
    pub origins: Vec<ThreadAttentionOrigin>,
    pub admission: ThreadAttentionResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub presentation_hint: Option<ThreadAttentionPresentationHint>,
}

impl ThreadAttentionNotification {
    /// Canonical receipt binding and settled outcome, ignoring the optional
    /// presentation hint so mixed-version retries/replays never break binding.
    pub fn same_canonical_receipt(&self, other: &Self) -> bool {
        self.thread_id == other.thread_id
            && self.batch_id == other.batch_id
            && self.origins == other.origins
            && self.admission == other.admission
    }
}

/// Core emits this before spawning an idle attention task. It is provenance,
/// not an admission receipt, and cannot be supplied through a turn-trigger label.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct AttentionTurnStartedNotification {
    pub thread_id: String,
    pub turn_id: String,
}

/// Internal receipt operation errors; unavailable history is never an empty success.
#[derive(Debug, thiserror::Error)]
pub enum AttentionError {
    #[error("attention receipt binding rejected: {0}")]
    InvalidBinding(String),
    #[error("attention receipts unavailable: {0}")]
    Unavailable(String),
    #[error("attention session stopped before admission")]
    Stopped,
}

/// The single metadata contract shared by transport, Core and strict recovery.
pub fn validate_attention_metadata(
    batch_id: &str,
    origins: &[ThreadAttentionOrigin],
) -> Result<(), &'static str> {
    fn valid_reference(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
            })
    }
    if !valid_reference(batch_id) {
        return Err("attention batchId must be a bounded source reference");
    }
    if origins.is_empty() || origins.len() > 64 {
        return Err("attention requires between 1 and 64 origins");
    }
    let mut seen = std::collections::HashSet::new();
    let mut bytes = batch_id.len();
    for origin in origins {
        if !valid_reference(&origin.source_ref)
            || origin
                .sender
                .as_deref()
                .is_some_and(|value| !valid_reference(value))
        {
            return Err("attention origins accept bounded references, not text payloads");
        }
        if !seen.insert(origin.source_ref.as_str()) {
            return Err("attention origin references must be unique");
        }
        bytes += origin.source_ref.len() + origin.sender.as_ref().map_or(0, String::len);
    }
    if bytes > 8192 {
        return Err("attention source metadata exceeds its byte bound");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attention_emitted_fields_match_typescript_declarations() {
        use serde_json::json;

        let accepted = |turn_id| ThreadAttentionResponse::Accepted {
            delivery: ThreadAttentionDelivery::Buffered,
            turn_id,
        };
        assert_eq!(
            serde_json::to_value(accepted(None)).unwrap(),
            json!({"status": "accepted", "delivery": "buffered", "turnId": null})
        );
        assert_eq!(
            serde_json::to_value(accepted(Some("turn-fixture".into()))).unwrap(),
            json!({"status": "accepted", "delivery": "buffered", "turnId": "turn-fixture"})
        );
        assert_eq!(
            serde_json::to_value(ThreadAttentionResponse::Held {
                reason: ThreadAttentionHeldReason::Busy,
            })
            .unwrap(),
            json!({"status": "held", "reason": "busy"})
        );
        let origin = |sender| ThreadAttentionOrigin {
            kind: ThreadAttentionOriginKind::Peer,
            source_ref: "source-fixture".into(),
            sender,
        };
        let omitted = json!({"kind": "peer", "sourceRef": "source-fixture"});
        assert_eq!(serde_json::to_value(origin(None)).unwrap(), omitted);
        assert_eq!(
            serde_json::to_value(origin(Some("sender-fixture".into()))).unwrap(),
            json!({"kind": "peer", "sourceRef": "source-fixture", "sender": "sender-fixture"})
        );
        for input in [
            omitted.clone(),
            json!({"kind": "peer", "sourceRef": "source-fixture", "sender": null}),
        ] {
            let decoded: ThreadAttentionOrigin = serde_json::from_value(input).unwrap();
            assert_eq!(decoded.sender, None);
            assert_eq!(serde_json::to_value(decoded).unwrap(), omitted);
        }
        let response_ts = ThreadAttentionResponse::decl();
        assert!(
            response_ts.contains("turnId: string | null"),
            "{response_ts}"
        );
        assert!(!response_ts.contains("turnId?"), "{response_ts}");
        let origin_ts = ThreadAttentionOrigin::decl();
        assert!(origin_ts.contains("sender?: string,"), "{origin_ts}");
        assert!(!origin_ts.contains("sender?: string | null"), "{origin_ts}");
        let notice_ts = ThreadAttentionNotification::decl();
        assert!(
            notice_ts.contains("presentationHint?: ThreadAttentionPresentationHint,"),
            "{notice_ts}"
        );
        assert!(
            !notice_ts.contains("presentationHint?: ThreadAttentionPresentationHint | null"),
            "{notice_ts}"
        );
        let hinted = ThreadAttentionNotification {
            thread_id: "t".into(),
            batch_id: "b".into(),
            origins: vec![origin(None)],
            admission: accepted(None),
            presentation_hint: Some(ThreadAttentionPresentationHint::DirectReply),
        };
        assert_eq!(
            serde_json::to_value(&hinted).unwrap()["presentationHint"],
            json!("directReply")
        );
        let mut unhinted = hinted.clone();
        unhinted.presentation_hint = None;
        assert!(serde_json::to_value(&unhinted).unwrap().get("presentationHint").is_none());
        assert!(hinted.same_canonical_receipt(&unhinted));
    }

    #[test]
    fn attention_debug_omits_context_and_notice_payloads() {
        use crate::protocol::Op;
        use crate::turn_input::TurnInputRequest;
        let (reply, _receiver) = tokio::sync::oneshot::channel();
        let op = Op::Attention {
            notice: ThreadAttentionNotification {
                thread_id: "private-thread-fixture".into(),
                batch_id: "private-batch-fixture".into(),
                origins: vec![ThreadAttentionOrigin {
                    kind: ThreadAttentionOriginKind::Peer,
                    source_ref: "private-source-fixture".into(),
                    sender: Some("private-routing-fixture".into()),
                }],
                admission: ThreadAttentionResponse::Held {
                    reason: ThreadAttentionHeldReason::Busy,
                },
                presentation_hint: None,
            },
            request: Box::new(TurnInputRequest::user_input(vec![
                crate::user_input::UserInput::Text {
                    text: "private-context-fixture".into(),
                    text_elements: Vec::new(),
                },
            ])),
            blocking_request: true,
            reply,
        };
        let debug = format!("{op:?}");
        assert_eq!(debug, "Attention { blocking_request: true }");
        assert!(!debug.contains("private-"));
        let (reply, _receiver) = tokio::sync::oneshot::channel();
        let raw = Op::InjectAttention {
            item: Box::new(crate::models::ResponseItem::Message {
                encrypted_content: None,
                status: None,
                id: None,
                role: "user".into(),
                content: vec![crate::models::ContentItem::InputText {
                    text: "private-raw-context".into(),
                }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }),
            reply,
        };
        assert_eq!(format!("{raw:?}"), "InjectAttention");
    }
}
