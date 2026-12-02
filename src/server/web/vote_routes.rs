//! Like / dislike voting on folders that have a summary document.
//!
//! Votes are stored inside the folder's `summary.json` (when the summary is a
//! JSON object) so the record travels with the data rather than living in a
//! separate side table. Each click appends a timestamped entry:
//!
//! ```json
//! "votes": {
//!   "like":    { "count": 3, "events": ["2026-12-02T07:10:00Z", ...] },
//!   "dislike": { "count": 1, "events": ["2026-12-02T07:11:00Z", ...] }
//! }
//! ```
//!
//! Unknown keys in the summary are preserved: the document is parsed into a
//! generic `serde_json::Value`, the `votes` object is updated, and the whole
//! document is written back through the normal engine put path.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

use super::delete_routes::server_error;
use super::{json_error, json_response, WebJson, WebState};

/// Which way a vote points.
#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum VoteKind {
    Like,
    Dislike,
}

impl VoteKind {
    fn as_str(self) -> &'static str {
        match self {
            VoteKind::Like => "like",
            VoteKind::Dislike => "dislike",
        }
    }
}

#[derive(Deserialize)]
pub(super) struct VoteBody {
    pub(super) bucket: String,
    /// Folder prefix (a trailing slash is added if missing).
    pub(super) prefix: String,
    /// `"like"` or `"dislike"`.
    pub(super) vote: VoteKind,
}

/// Normalise a folder prefix to canonical `dir/sub/` form.
fn normalize_prefix(prefix: &str) -> Option<String> {
    let t = prefix.trim().trim_matches('/');
    if t.is_empty() {
        None
    } else {
        Some(format!("{}/", t))
    }
}

/// Record one vote for a folder and return the resulting tallies.
///
/// Errors are deliberately explicit rather than silent:
/// - 404 when the folder has no summary document
/// - 400 when the summary is not a JSON object (nothing sensible to append to)
/// - 500 on backend failures
pub(super) async fn record_vote(
    state: &WebState,
    bucket: &str,
    prefix: &str,
    vote: VoteKind,
) -> Response {
    let folder = match normalize_prefix(prefix) {
        Some(p) => p,
        None => return json_error(StatusCode::BAD_REQUEST, "refusing to vote on the bucket root"),
    };

    // Locate the summary document for this folder.
    let meta = match state.engine.folder_meta_batch(bucket, std::slice::from_ref(&folder)) {
        Ok(m) => m.get(&folder).cloned(),
        Err(e) => return server_error(e),
    };
    let summary_key = match meta.and_then(|m| m.summary_key) {
        Some(k) => k,
        None => {
            return json_error(
                StatusCode::NOT_FOUND,
                "this folder has no summary document to record votes in",
            )
        }
    };

    // Read it back. Only JSON object summaries can carry votes.
    let raw = match state.engine.get_object(bucket, &summary_key).await {
        Ok(bytes) => bytes,
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("not found") || msg.contains("Not found") {
                return json_error(
                    StatusCode::NOT_FOUND,
                    "the recorded summary document is missing from the pool",
                );
            }
            return server_error(e);
        }
    };

    let mut doc: Value = match serde_json::from_slice(&raw) {
        Ok(v @ Value::Object(_)) => v,
        Ok(_) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "the summary document is JSON but not an object; votes cannot be attached",
            )
        }
        Err(_) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "the summary document is not JSON; votes cannot be attached",
            )
        }
    };

    let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let votes = doc
        .as_object_mut()
        .expect("checked above")
        .entry("votes")
        .or_insert_with(|| json!({}));

    if !votes.is_object() {
        return json_error(
            StatusCode::CONFLICT,
            "the summary's existing 'votes' field is not an object; fix it before voting",
        );
    }

    let slot = votes
        .as_object_mut()
        .unwrap()
        .entry(vote.as_str().to_string())
        .or_insert_with(|| json!({ "count": 0, "events": [] }));
    if !slot.is_object() {
        *slot = json!({ "count": 0, "events": [] });
    }
    let events = slot
        .as_object_mut()
        .unwrap()
        .entry("events")
        .or_insert_with(|| json!([]));
    if let Some(arr) = events.as_array_mut() {
        arr.push(Value::String(now.clone()));
    } else {
        *events = json!([now.clone()]);
    }
    let count = events.as_array().map(|a| a.len()).unwrap_or(0);
    slot.as_object_mut()
        .unwrap()
        .insert("count".to_string(), json!(count));

    let like_count = vote_count(&votes, "like");
    let dislike_count = vote_count(&votes, "dislike");

    // Persist the whole document back through the normal put path so the blob
    // is written to a backend and the version chain advances like any upload.
    let body = match serde_json::to_vec_pretty(&doc) {
        Ok(b) => b,
        Err(e) => return server_error(e),
    };
    if let Err(e) = state
        .engine
        .put_object_with_content_type(bucket, &summary_key, &body, Some("application/json"))
        .await
    {
        return server_error(e);
    }

    json_response(json!({
        "ok": true,
        "bucket": bucket,
        "prefix": folder,
        "summary_key": summary_key,
        "vote": vote.as_str(),
        "likes": like_count,
        "dislikes": dislike_count,
        "at": now,
    }))
}

fn vote_count(votes: &Value, kind: &str) -> u64 {
    votes
        .get(kind)
        .and_then(|v| v.get("events"))
        .and_then(|v| v.as_array())
        .map(|a| a.len() as u64)
        .unwrap_or(0)
}

/// POST /api/vote — record a like or dislike against a folder's summary.json.
pub(super) async fn vote_handler(
    State(state): State<WebState>,
    WebJson(body): WebJson<VoteBody>,
) -> Response {
    if body.bucket.is_empty() || body.prefix.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "missing 'bucket' or 'prefix'");
    }
    record_vote(&state, &body.bucket, &body.prefix, body.vote).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_prefix_adds_trailing_slash() {
        assert_eq!(normalize_prefix("a/b"), Some("a/b/".into()));
        assert_eq!(normalize_prefix("/a/b/"), Some("a/b/".into()));
    }

    #[test]
    fn normalize_prefix_rejects_root() {
        assert_eq!(normalize_prefix(""), None);
        assert_eq!(normalize_prefix("/"), None);
    }

    #[test]
    fn vote_count_reads_events_length() {
        let v = json!({
            "like": { "count": 99, "events": ["a", "b"] },
            "dislike": { "count": 1, "events": ["c"] }
        });
        assert_eq!(vote_count(&v, "like"), 2);
        assert_eq!(vote_count(&v, "dislike"), 1);
        assert_eq!(vote_count(&v, "missing"), 0);
    }
}
