# gemini-router-proxy

[Русская версия](README.ru.md)

One Gemini endpoint in front of many models and Google Cloud projects. You ask for `gemini-routed`; the proxy picks a model and a project that can answer now and moves on when one is out of quota, overloaded, or silent.

It is a single Go binary that speaks the native Gemini API, so it works with Gemini SDKs directly and as a Gemini provider in [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI), which adds the OpenAI and Claude formats.

## Why

Trying keys one after another is slow when the problem is the model:

- An overloaded model often does not return an error. It stays silent for 20 seconds or more, on every project.
- Some models have a quota of zero on the free tier. Asking them again on every request wastes time.
- Cooldowns kept only in memory are lost on every restart.

So the proxy starts the next model in parallel after a few silent seconds, remembers which projects have no quota, and keeps that knowledge on disk.

## How it works

```mermaid
flowchart LR
  A[OpenAI or Claude client] --> C[CLIProxyAPI]
  C --> P[gemini-router-proxy]
  G[Gemini SDK] --> P
  L[Live API client] -- WebSocket --> P
  P --> M1[model 1 on projects 1..N]
  P -. silent for 4 s .-> M2[model 2 on projects 1..N]
  P -. everything else failed .-> M3[last resort model]
```

| Virtual model | Use | API |
| --- | --- | --- |
| `gemini-routed` | text, tools, images | `generateContent`, `streamGenerateContent`, `countTokens` |
| `gemini-routed-tts` | text to speech | `generateContent`, `streamGenerateContent` |
| `gemini-routed-stt` | speech to text | `generateContent`, `streamGenerateContent` |
| `gemini-routed-live` | realtime voice | `bidiGenerateContent` over WebSocket |

Names and chains are plain configuration.

## Quick start

You need Go 1.26 or newer, or the Linux amd64 binary attached to a [CI run](../../actions).

```sh
git clone https://github.com/1-01-dev/gemini-router-proxy
cd gemini-router-proxy
go build ./cmd/gemini-router-proxy
cp config.example.yaml config.yaml

export PROXY_API_KEY=$(openssl rand -hex 32)
export PROXY_ADMIN_KEY=$(openssl rand -hex 32)
export GEMINI_KEY_1=your-google-ai-studio-key
export STATE_DIRECTORY=$PWD

./gemini-router-proxy -config config.yaml -check   # show the chains
./gemini-router-proxy -config config.yaml
```

```sh
curl "http://127.0.0.1:8787/v1beta/models/gemini-routed:generateContent" \
  -H "x-goog-api-key: $PROXY_API_KEY" -H "Content-Type: application/json" \
  -d '{"contents":[{"role":"user","parts":[{"text":"Hello"}]}]}'
```

The response headers `X-Router-Model` and `X-Router-Project` tell who answered.

### As a systemd service

```sh
sudo install -m 755 gemini-router-proxy /usr/local/bin/
sudo install -d /etc/gemini-router-proxy
sudo install -m 644 config.example.yaml /etc/gemini-router-proxy/config.yaml
sudo install -m 600 /dev/null /etc/gemini-router-proxy/env    # then add PROXY_API_KEY=..., GEMINI_KEY_1=...
sudo install -m 644 deploy/gemini-router-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gemini-router-proxy
```

## Configuration

[config.example.yaml](config.example.yaml) lists every option with its default. The main parts:

```yaml
projects:
  project-1: { api_key: "${GEMINI_KEY_1}" }
  project-2: { api_key: "${GEMINI_KEY_2}" }

routes:
  - name: gemini-routed
    models:                        # tried from top to bottom
      - id: gemini-3.5-flash
        enabled: false
      - id: gemini-3.5-flash-lite
      - id: gemma-4-31b-it
        last_resort: true          # only after everything else failed
        skip_features: [tools, media, json_schema, cached_content]
        drop_thinking_config: true
```

Model options that make different models interchangeable:

- `skip_features` skips the model for requests that need something it lacks.
- `drop_thinking_config` removes `thinkingConfig`, which Gemma rejects.
- `audio_only` removes text parts and the system instruction, which the dedicated transcription models reject.
- `default_prompt` is added when a request has no text. It turns a general model into a transcription fallback.

### Status page

Open `http://127.0.0.1:8787/` and enter the admin key. The page shows which model and project answered, errors, cooldowns, and latency. It also switches each model on or off. Changes apply to new requests at once, survive restarts in `state_file`, and win over `enabled` in the config until you press "Use config file values". A virtual model with everything switched off disappears from the model list.

## Connecting CLIProxyAPI

Checked with CLIProxyAPI 8.1.33. Add a Gemini provider to its `config.yaml` (v8 layout):

```yaml
api-keys:
  gemini:
    - name: gemini-router-proxy
      base-url: http://127.0.0.1:8787
      disable-cooling: true   # the proxy has its own cooldowns
      request-retry: 0        # and its own retries
      models:
        - { name: gemini-routed, alias: gemini-routed }
        - { name: gemini-routed-tts, alias: gemini-routed-tts }
        - { name: gemini-routed-stt, alias: gemini-routed-stt }
      keys:
        - api-key: the-value-of-PROXY_API_KEY
```

| Through CLIProxyAPI | Works |
| --- | --- |
| Chat Completions, Responses, Claude Messages, streaming, tool calls | yes |
| Transcription: `input_audio` in Chat Completions, or `inlineData` in `/v1beta` | yes |
| Speech: `/v1beta/models/gemini-routed-tts:generateContent` | yes |
| Live | no, it has no `bidiGenerateContent` endpoint |

Live clients connect to the proxy itself:

```
ws://127.0.0.1:8787/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key=PROXY_API_KEY
```

The first message names the model: `{"setup": {"model": "models/gemini-routed-live"}}`. Fallback happens until Google confirms the setup. After that the session stays on one model and project. Resumption handles return to the project that issued them, until the proxy restarts.

## Routing and cooldowns

1. Models are tried in order. Within a model, the project with the fewest requests in flight goes first, then round-robin.
2. If a stream has no first chunk after `hedge_after_seconds` (4 s), the next model starts in parallel. The first answer wins and the other attempt is cancelled. Non-streaming calls wait `unary_hedge_after_seconds` (12 s), because they only answer when finished.
3. Two overload signals in a row (5xx, timeout, or losing to a parallel attempt) move the model behind the rest of its chain for 1 minute, then 2, 4, up to 15. One good answer resets this.
4. After the first chunk the route never changes.

A parallel attempt uses quota of its own, and a cancelled one may still count at Google. Set `hedge_after_seconds: 0` to trade speed for quota.

Cooldowns are kept per model and project:

| Google's answer | What happens |
| --- | --- |
| 429 with a retry hint | wait as long as Google asks |
| 429 without a hint | 1 minute, doubling up to 30 |
| 429, daily quota used up | wait until the quota resets at midnight Pacific time |
| 429 with limit 0, 401, 403, 404 | blocked; a background probe checks it later, client requests never do |
| 5xx, timeout, network error | 30 seconds, doubling up to 30 minutes |
| 400 | returned to the client, no fallback |

Live models have no background probe. A blocked one is tried again after its cooldown.

## Security

- The proxy listens on `127.0.0.1` by default and does not start without client keys. For remote access put it behind a TLS reverse proxy.
- Google keys come from the environment or from a config file with mode `0600`. With literal keys and wider permissions the service refuses to start.
- Google keys are sent only in the `x-goog-api-key` header. They never appear in logs, errors, the status page, or the state file, which stores a short hash to notice a replaced key.
- Prompts and answers are neither logged nor stored.
- Statistics and settings need the admin key. Without one, any client key opens them.
- `?key=` is accepted because Live clients in browsers cannot send headers. Such URLs can end up in the logs of a reverse proxy.

## Limitations

- `streamGenerateContent` always answers with server-sent events, as with `alt=sse`.
- Files uploaded through the Files API and cached content belong to one Google project, so they do not work across projects.
- Statistics start from zero after a restart. Settings and cooldowns stay.

## Development

```sh
go vet ./... && go test -race ./...
```

Tests use local mock servers and need no keys.

## License

[MIT](LICENSE). Not affiliated with Google.
