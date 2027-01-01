# cmd-proxy

Local proxy for the [Command Code Provider API](https://commandcode.ai/docs/provider).

The Provider API requires a `CommandCode-Session-Id` header on `/v1/chat/completions`, `/v1/responses`,
and `/v1/messages` — one stable value per conversation, a new value for the next conversation.
Harnesses that only let you set a base URL and API key can't send that header, so this proxy adds it
for you.

## Run

```
cargo build --release
target\release\cmd-proxy.exe
```

Then configure your harness:

- Base URL: `http://127.0.0.1:8787/v1`
- API key: your Command Code API key (forwarded as the `Authorization` / `x-api-key` header)

Requests are forwarded to `https://api.commandcode.ai/provider`.

### Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | `8787` | Local port to listen on (bound to `127.0.0.1`) |
| `CMD_PROXY_UPSTREAM` | `https://api.commandcode.ai/provider` | Upstream base URL |

## How the session ID is chosen

1. If the request already carries one of the session headers the API accepts
   (`CommandCode-Session-Id`, `session-id`, `x-session-id`, `x-claude-code-session-id`,
   `x-session-affinity`, `agent-session-id`, `x-client-session-id`, ...), it is left untouched.
2. If the request body carries a session id (`session_id`, `sessionId`, `prompt_cache_key`,
   `conversation_id`, or `metadata.session_id`), it is used as `CommandCode-Session-Id`.
3. Otherwise the proxy fingerprints the request's message history against in-memory conversations:
   follow-up turns (extended history, retries, branches, edited messages, compacted/sliding-window
   histories) reuse the conversation's UUID; anything unknown gets a fresh UUID.
4. `/v1/responses` stateful clients using `previous_response_id` are mapped back to the session of
   the response they continue.

Streaming (SSE) responses pass through chunk-by-chunk.
