//! Like / dislike voting, stored per folder in a `_votes.json` sidecar.
//!
//! Votes deliberately do **not** live in `summary.json`: most folders have no
//! summary at all, and writing into a summary would change its ranking in
//! `folder backfill` and make the folder render a structured card it never had.
//! A sidecar at the folder root works for every folder, including the bucket
//! root, and is trivially readable by humans.
//!
//! Shape written to `<prefix>_votes.json`:
//!
//! ```json
//! {
//!   "like":    { "count": 3, "events": ["2026-12-02T07:10:00Z", ...] },
//!   "dislike": { "count": 1, "events": ["2026-12-02T07:11:00Z", ...] }
//! }
//! ```
//!
//! The events array is the source of truth; `count` is always recomputed from
//! its length so the two can never drift.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

use super::delete_routes::server_error;
use super::{json_error, json_response, WebJson, WebState};

/// The file name used for the per-folder vote record.
const VOTES_FILE: &str = "_votes.json";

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
    /// Folder prefix; a trailing slash is added when missing. Empty means the
    /// bucket root, which is a valid folder to vote on.
    #[serde(default)]
    pub(super) prefix: String,
    pub(super) vote: VoteKind,
}

/// Normalise a folder prefix to canonical `dir/sub/` form. The bucket root is
/// the empty string, which is legitimate here.
fn normalize_prefix(prefix: &str) -> String {
    let t = prefix.trim().trim_matches('/');
    if t.is_empty() {
        String::new()
    } else {
        format!("{}/", t)
    }
}

/// Key of the sidecar file for a folder.
fn votes_key(folder: &str) -> String {
    format!("{}{}", folder, VOTES_FILE)
}

/// Count the events recorded for a kind.
fn vote_count(doc: &Value, kind: &str) -> u64 {
    doc.get(kind)
        .and_then(|v| v.get("events"))
        .and_then(|v| v.as_array())
        .map(|a| a.len() as u64)
        .unwrap_or(0)
}

/// Record one vote and return the resulting tallies.
pub(super) async fn record_vote(
    state: &WebState,
    bucket: &str,
    prefix: &str,
    vote: VoteKind,
) -> Response {
    let folder = normalize_prefix(prefix);
    let key = votes_key(&folder);

    // Read the existing sidecar; a missing file simply means "no votes yet".
    let mut doc: Value = match state.engine.get_object(bucket, &key).await {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({})),
        Err(_) => json!({}),
    };
    if !doc.is_object() {
        doc = json!({});
    }

    let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let slot = doc
        .as_object_mut()
        .expect("checked above")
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
    match events.as_array_mut() {
        Some(arr) => arr.push(Value::String(now.clone())),
        None => *events = json!([now.clone()]),
    }
    let this_count = events.as_array().map(|a| a.len()).unwrap_or(0);
    slot.as_object_mut()
        .unwrap()
        .insert("count".to_string(), json!(this_count));

    let likes = vote_count(&doc, "like");
    let dislikes = vote_count(&doc, "dislike");

    let body = match serde_json::to_vec_pretty(&doc) {
        Ok(b) => b,
        Err(e) => return server_error(e),
    };
    if let Err(e) = state
        .engine
        .put_object_with_content_type(bucket, &key, &body, Some("application/json"))
        .await
    {
        return server_error(e);
    }

    json_response(json!({
        "ok": true,
        "bucket": bucket,
        "prefix": folder,
        "votes_key": key,
        "vote": vote.as_str(),
        "likes": likes,
        "dislikes": dislikes,
        "at": now,
    }))
}

/// Read the vote tallies for a folder (used to render the UI).
pub(super) async fn read_votes(
    state: &WebState,
    bucket: &str,
    folder: &str,
) -> Value {
    let key = votes_key(folder);
    match state.engine.get_object(bucket, &key).await {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes).unwrap_or_else(|_| json!({})),
        Err(_) => json!({}),
    }
}

/// POST /api/vote — record a like or dislike against a folder's `_votes.json`.
pub(super) async fn vote_handler(
    State(state): State<WebState>,
    WebJson(body): WebJson<VoteBody>,
) -> Response {
    if body.bucket.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "missing 'bucket'");
    }
    record_vote(&state, &body.bucket, &body.prefix, body.vote).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_normalisation_handles_root_and_nested() {
        assert_eq!(normalize_prefix(""), "");
        assert_eq!(normalize_prefix("/"), "");
        assert_eq!(normalize_prefix("a"), "a/");
        assert_eq!(normalize_prefix("/a/b/"), "a/b/");
    }

    #[test]
    fn votes_key_sits_at_folder_root() {
        assert_eq!(votes_key(""), "_votes.json");
        assert_eq!(votes_key("a/b/"), "a/b/_votes.json");
    }

    #[test]
    fn count_comes_from_events_not_the_stored_field() {
        let v = json!({ "like": { "count": 99, "events": ["a", "b"] } });
        assert_eq!(vote_count(&v, "like"), 2);
        assert_eq!(vote_count(&v, "dislike"), 0);
    }
}
