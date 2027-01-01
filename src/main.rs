use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use futures_util::StreamExt;
use serde_json::Value;
use uuid::Uuid;

const DEFAULT_UPSTREAM: &str = "https://api.commandcode.ai/provider";
const DEFAULT_PORT: u16 = 8787;
const MAX_BODY_BYTES: usize = 40 * 1024 * 1024;
const MAX_CONVERSATIONS: usize = 256;
const MAX_RESPONSE_LINKS: usize = 20_000;
const SESSION_HEADER: &str = "commandcode-session-id";

const HOP_HEADERS: [&str; 10] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
];

const ACCEPTED_SESSION_HEADERS: [&str; 9] = [
    "commandcode-session-id",
    "x-claude-code-session-id",
    "session-id",
    "session_id",
    "x-session-affinity",
    "x-deepseek-harness-session-id",
    "agent-session-id",
    "x-client-session-id",
    "x-session-id",
];

const BODY_SESSION_KEYS: [&str; 8] = [
    "session_id",
    "sessionId",
    "session-id",
    "prompt_cache_key",
    "promptCacheKey",
    "conversation_id",
    "conversationId",
    "x_session_id",
];

const METADATA_SESSION_KEYS: [&str; 4] = ["session_id", "sessionId", "conversation_id", "conversationId"];

#[derive(Clone, Copy, PartialEq)]
enum Endpoint {
    Chat,
    Responses,
    Messages,
    Other,
}

struct AppState {
    store: Arc<Mutex<Store>>,
    client: reqwest::Client,
    upstream: String,
}

struct Conversation {
    session: String,
    history: Vec<u64>,
    non_system: HashSet<u64>,
    last_seen: Instant,
}

struct Store {
    conversations: VecDeque<Conversation>,
    response_sessions: HashMap<String, String>,
    response_order: VecDeque<String>,
}

struct ReqInfo {
    history: Vec<(u64, bool)>,
    stateful: bool,
    previous_response_id: Option<String>,
    body_session: Option<String>,
}

fn main() {
    let port: u16 = std::env::var("PORT").ok().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_PORT);
    let upstream = std::env::var("CMD_PROXY_UPSTREAM")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_UPSTREAM.to_string());
    let upstream = upstream.trim_end_matches('/').to_string();

    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .build()
        .expect("failed to build HTTP client");

    let state = Arc::new(AppState {
        store: Arc::new(Mutex::new(Store::new())),
        client,
        upstream: upstream.clone(),
    });

    let runtime = tokio::runtime::Runtime::new().expect("failed to start tokio runtime");
    runtime.block_on(async move {
        let app = Router::new().fallback(handle).with_state(state);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.expect("failed to bind port");
        println!("cmd-proxy listening on http://127.0.0.1:{port}");
        println!("  harness base URL: http://127.0.0.1:{port}/v1");
        println!("  harness API key:  your Command Code API key");
        println!("  upstream:         {upstream}");
        axum::serve(listener, app).await.expect("server error");
    });
}

async fn handle(State(state): State<Arc<AppState>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let path = normalize_path(parts.uri.path());
    let query = parts.uri.query().map(|q| format!("?{q}")).unwrap_or_default();
    let method = parts.method.clone();
    let endpoint = classify(&path);

    let body_bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => return text_response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large"),
    };

    let mut out_headers = HeaderMap::new();
    for (name, value) in parts.headers.iter() {
        if HOP_HEADERS.contains(&name.as_str()) || name == "content-length" {
            continue;
        }
        out_headers.append(name.clone(), value.clone());
    }
    if !body_bytes.is_empty() && !out_headers.contains_key("content-type") {
        out_headers.insert("content-type", HeaderValue::from_static("application/json"));
    }

    let mut session: Option<String> = None;
    if endpoint != Endpoint::Other && !has_session_header(&parts.headers) {
        let chosen = match serde_json::from_slice::<Value>(&body_bytes) {
            Ok(json) => {
                let info = extract_info(endpoint, &json);
                state.store.lock().unwrap().session_for(&info)
            }
            Err(_) => Uuid::new_v4().to_string(),
        };
        if let Ok(header_value) = HeaderValue::from_str(&chosen) {
            out_headers.insert(SESSION_HEADER, header_value);
            session = Some(chosen);
        }
    }

    let url = format!("{}{}{}", state.upstream, path, query);
    let mut upstream_req = state.client.request(method.clone(), &url).headers(out_headers);
    if !body_bytes.is_empty() {
        upstream_req = upstream_req.body(body_bytes.to_vec());
    }

    let upstream_resp = match upstream_req.send().await {
        Ok(resp) => resp,
        Err(err) => return text_response(StatusCode::BAD_GATEWAY, &format!("upstream request failed: {err}")),
    };

    let status = upstream_resp.status();
    let response_headers = upstream_resp.headers().clone();
    let stream = upstream_resp.bytes_stream();

    let capture_response_id =
        endpoint == Endpoint::Responses && path == "/v1/responses" && session.is_some() && status.is_success();

    let response_body = if capture_response_id {
        let store = state.store.clone();
        let session_id = session.clone().unwrap();
        let mut accumulator: Vec<u8> = Vec::new();
        let mut linked = false;
        let mapped = stream.map(move |chunk| {
            if !linked {
                if let Ok(ref bytes) = chunk {
                    accumulator.extend_from_slice(bytes);
                    if let Some(response_id) = find_response_id(&accumulator) {
                        store.lock().unwrap().link_response(&response_id, &session_id);
                        linked = true;
                        accumulator = Vec::new();
                    } else if accumulator.len() > 1024 * 1024 {
                        linked = true;
                        accumulator = Vec::new();
                    }
                }
            }
            chunk
        });
        Body::from_stream(mapped)
    } else {
        Body::from_stream(stream)
    };

    let mut resp = Response::new(response_body);
    *resp.status_mut() = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    for (name, value) in response_headers.iter() {
        if HOP_HEADERS.contains(&name.as_str()) || name == "content-length" {
            continue;
        }
        resp.headers_mut().append(name.clone(), value.clone());
    }

    let shown_session = session.as_deref().unwrap_or("-");
    println!("{method} {path} -> {} (session {shown_session})", status.as_u16());
    resp
}

fn text_response(status: StatusCode, message: &str) -> Response {
    let mut resp = Response::new(Body::from(message.to_string()));
    *resp.status_mut() = status;
    resp.headers_mut().insert("content-type", HeaderValue::from_static("text/plain; charset=utf-8"));
    resp
}

fn normalize_path(path: &str) -> String {
    let mut p = path.trim_end_matches('/').to_string();
    if p.is_empty() {
        p = "/".to_string();
    }
    if p == "/provider" {
        p = "/".to_string();
    } else if let Some(rest) = p.strip_prefix("/provider/") {
        p = format!("/{rest}");
    }
    while p.contains("//") {
        p = p.replace("//", "/");
    }
    const KNOWN: [&str; 5] = ["/chat/completions", "/responses", "/messages", "/models", "/systemone"];
    if KNOWN.iter().any(|k| p == *k) {
        p = format!("/v1{p}");
    }
    p
}

fn classify(path: &str) -> Endpoint {
    if path == "/v1/chat/completions" || path.starts_with("/v1/chat/completions/") {
        Endpoint::Chat
    } else if path == "/v1/responses" || path.starts_with("/v1/responses/") {
        Endpoint::Responses
    } else if path == "/v1/messages" || path.starts_with("/v1/messages/") {
        Endpoint::Messages
    } else {
        Endpoint::Other
    }
}

fn clean_session_value(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed == "null"
        || trimmed == "undefined"
        || !trimmed.chars().all(|c| (' '..='~').contains(&c))
    {
        return None;
    }
    Some(trimmed.to_string())
}

fn has_session_header(headers: &HeaderMap) -> bool {
    ACCEPTED_SESSION_HEADERS.iter().any(|name| {
        headers
            .get_all(*name)
            .iter()
            .any(|value| value.to_str().ok().and_then(clean_session_value).is_some())
    })
}

fn canonical_hash(value: &Value) -> u64 {
    let text = serde_json::to_string(value).unwrap_or_default();
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

fn text_hash(prefix: &str, text: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    prefix.hash(&mut hasher);
    text.hash(&mut hasher);
    hasher.finish()
}

fn extract_info(endpoint: Endpoint, body: &Value) -> ReqInfo {
    let mut body_session = None;
    for key in BODY_SESSION_KEYS {
        if let Some(value) = body.get(key).and_then(|v| v.as_str()) {
            if let Some(valid) = clean_session_value(value) {
                body_session = Some(valid);
                break;
            }
        }
    }
    if body_session.is_none() {
        if let Some(meta) = body.get("metadata").and_then(|v| v.as_object()) {
            for key in METADATA_SESSION_KEYS {
                if let Some(value) = meta.get(key).and_then(|v| v.as_str()) {
                    if let Some(valid) = clean_session_value(value) {
                        body_session = Some(valid);
                        break;
                    }
                }
            }
        }
    }

    let mut history = Vec::new();
    match endpoint {
        Endpoint::Chat | Endpoint::Messages => {
            if let Some(messages) = body.get("messages").and_then(|v| v.as_array()) {
                for message in messages {
                    let role = message.get("role").and_then(|v| v.as_str()).unwrap_or("");
                    let is_system = role == "system" || role == "developer";
                    history.push((canonical_hash(message), is_system));
                }
            }
        }
        Endpoint::Responses => match body.get("input") {
            Some(Value::String(text)) => history.push((text_hash("user:", text), false)),
            Some(Value::Array(items)) => {
                for item in items {
                    let role = item.get("role").and_then(|v| v.as_str()).unwrap_or("");
                    let is_system = role == "system" || role == "developer";
                    history.push((canonical_hash(item), is_system));
                }
            }
            _ => {}
        },
        Endpoint::Other => {}
    }

    let previous_response_id = body
        .get("previous_response_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    ReqInfo {
        history,
        stateful: previous_response_id.is_some(),
        previous_response_id,
        body_session,
    }
}

impl Store {
    fn new() -> Self {
        Self {
            conversations: VecDeque::new(),
            response_sessions: HashMap::new(),
            response_order: VecDeque::new(),
        }
    }

    fn link_response(&mut self, response_id: &str, session: &str) {
        if self.response_sessions.insert(response_id.to_string(), session.to_string()).is_none() {
            self.response_order.push_back(response_id.to_string());
        }
        while self.response_order.len() > MAX_RESPONSE_LINKS {
            if let Some(old) = self.response_order.pop_front() {
                self.response_sessions.remove(&old);
            }
        }
    }

    fn touch(&mut self, session: &str) {
        if let Some(index) = self.conversations.iter().position(|c| c.session == session) {
            if let Some(mut conv) = self.conversations.remove(index) {
                conv.last_seen = Instant::now();
                self.conversations.push_front(conv);
            }
        }
    }

    fn session_for(&mut self, info: &ReqInfo) -> String {
        if let Some(body_session) = &info.body_session {
            self.touch(body_session);
            return body_session.clone();
        }

        if let Some(previous_id) = &info.previous_response_id {
            if let Some(session) = self.response_sessions.get(previous_id).cloned() {
                self.touch(&session);
                return session;
            }
        }

        let request_hashes: Vec<u64> = info.history.iter().map(|(hash, _)| *hash).collect();
        let request_non_system: HashSet<u64> =
            info.history.iter().filter(|(_, is_system)| !is_system).map(|(hash, _)| *hash).collect();

        let mut prefix_choice: Option<(usize, usize)> = None;
        for (index, conv) in self.conversations.iter().enumerate() {
            let common = request_hashes
                .iter()
                .zip(conv.history.iter())
                .take_while(|(a, b)| a == b)
                .count();
            let min_len = request_hashes.len().min(conv.history.len());
            let is_prefix = common > 0 && common == min_len;
            let shared_non_system = info.history.iter().take(common).any(|(_, is_system)| !is_system);
            let is_branch = min_len >= 2 && common + 1 >= min_len && shared_non_system;
            if (is_prefix || is_branch) && prefix_choice.map_or(true, |(_, best)| common > best) {
                prefix_choice = Some((index, common));
            }
        }

        let matched_index = match prefix_choice {
            Some((index, _)) => Some(index),
            None => {
                let mut best: Option<(usize, usize)> = None;
                for (index, conv) in self.conversations.iter().enumerate() {
                    let overlap = request_non_system.intersection(&conv.non_system).count();
                    if overlap > 0 && best.map_or(true, |(_, best_overlap)| overlap > best_overlap) {
                        best = Some((index, overlap));
                    }
                }
                best.map(|(index, _)| index)
            }
        };

        if let Some(index) = matched_index {
            if let Some(mut conv) = self.conversations.remove(index) {
                conv.last_seen = Instant::now();
                if !info.stateful {
                    conv.history = request_hashes;
                    conv.non_system.extend(request_non_system);
                }
                let session = conv.session.clone();
                self.conversations.push_front(conv);
                return session;
            }
        }

        if info.stateful {
            if let Some(conv) = self.conversations.front_mut() {
                conv.last_seen = Instant::now();
                return conv.session.clone();
            }
        }

        let session = Uuid::new_v4().to_string();
        self.conversations.push_front(Conversation {
            session: session.clone(),
            history: if info.stateful { Vec::new() } else { request_hashes },
            non_system: request_non_system,
            last_seen: Instant::now(),
        });
        self.conversations.truncate(MAX_CONVERSATIONS);
        session
    }
}

fn find_response_id(buffer: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(buffer);
    for needle in ["\"id\":\"resp_", "\"id\": \"resp_"] {
        if let Some(position) = text.find(needle) {
            let start = position + needle.len() - "resp_".len();
            let rest = &text[start..];
            let end = rest
                .char_indices()
                .find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '-'))
                .map(|(i, _)| i);
            if let Some(end) = end {
                if end > "resp_".len() {
                    return Some(rest[..end].to_string());
                }
            }
        }
    }
    None
}
