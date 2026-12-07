# RabbitMQ Visualizer for JetBrains IDEs — design

Date: 2026-12-07 · Status: approved (chat, 2026-12-07)

## Goal

Ship the Orca RabbitMQ Visualizer (v1.2.0, https://github.com/slg1119/orca-rabbitmq-visualizer) as a
JetBrains IDE plugin with full feature parity: monitoring, message tools, admin, topology, live flow,
live tap, watchlist, trend history, notifications, broker profiles, workspace `.env` detection and the
MCP tools server.

## Decisions (made with the user)

- **Kotlin backend + JCEF UI.** The broker logic is rewritten in Kotlin. The UI is the Orca plugin's
  html panel, unchanged, shown in a JCEF tool window.
- **Separate repo**: `git@github.com:slg1119/jetbrains-rabbitmq-visualizer.git`.
- **Scope: everything** in v1.2.0 of the Orca plugin.
- Implementation runs as parallel Codex workers (see the plan).

## Architecture

```
ui/            Vendored TS from the Orca plugin tag v1.2.0 (whole src/), bundled by esbuild.
               Only addition: ui/bridge/ (window.orca over the JCEF or DevServer transport).
src/main/kotlin/io/github/slg1119/rabbitmq/
  core/        Host interface, RPC registry and errors, JSON config, Config/settings model.
  client/      Management HTTP API client (port of client.ts) over an HttpTransport.
  domain/      Pure ports of the TS models: model, console-model, topology-model, flow-model,
               actions, message-tools, tap, watch, history, notify, profiles, env-detect.
  handlers/    One file per request group; each registers its rmq.* requests on the registry.
  service/     RabbitService: poll loop, connection resolution, mutate(), event emission.
  bridge/      BridgeRouter: the method set the UI's window.orca calls (shared by JCEF and DevServer).
  ide/         ToolWindow + JCEF, Settings configurable, PersistentState storage, PasswordSafe
               secrets, StatusBarWidget, notifications, actions, LAF → theme.
  mcp/         MCP tools server (port of src/mcp) on the JDK HttpServer.
  dev/         DevServer main: serves ui/dist and POST /rpc + GET /events for browser testing.
```

### Mapping from Orca to the IDE

| Orca worker / frame API      | JetBrains                                                          |
|------------------------------|--------------------------------------------------------------------|
| html panel `dashboard`       | Tool window "RabbitMQ" (rabbit icon), JCEF browser                 |
| `plugin.request` / `panels.handle` | `BridgeRouter` → `RequestRegistry` (same `rmq.*` names, same JSON) |
| `panels.post('rmq.updated')` | `Host.emit` → JS `window.__rmqEvent`                               |
| `settings` (18 keys)         | `RabbitSettings` PersistentStateComponent + Settings → Tools → RabbitMQ Visualizer |
| `storage`                    | app-level PersistentStateComponent (JSON strings by key)           |
| `secrets`                    | PasswordSafe (`RabbitMQ Visualizer` service, key per secret)       |
| `statusBar.update`           | StatusBarWidget (text, tone colour, tooltip; click opens the tool window) |
| `notifications.show`         | Notification group "RabbitMQ Visualizer" (balloon)                |
| `commands` refresh/toggle    | Actions "RabbitMQ: Refresh now", "RabbitMQ: Toggle panel"          |
| workspace + `workspace.changed` | the last focused project's base path; project focus changes re-detect |
| MCP server 127.0.0.1:15690   | same tools and port, JDK `HttpServer`                              |
| theme (`html.light`, `theme` event) | IDE LAF dark/light → class + event; `--orca-*` CSS vars from LAF colours |

### Wire contract

- Every `rmq.*` request and the `rmq.updated` event keep the exact names, input and output JSON
  shapes of the TS protocol files (`ui/src/protocol*.ts`). The UI is not edited.
- Errors cross the bridge as `{ code, message }` with the TS codes: `invalid_params`,
  `not_permitted`, `action_failed`, `not_found`, `unsupported`, `limit`, `timeout`.
- Storage keys (history, watchlist, profiles) are the TS keys, so behaviour matches.

### Runtime model

One application-level `RabbitService` owns the poll loop, taps, MCP server and stores. Each project
window has its own tool window and JCEF browser; all browsers get the same events. The service starts
on first tool-window open or IDE startup (postStartupActivity) and stops on application dispose.

## Error handling

- API failures map exactly as `mapError` in `worker.ts` (400/404 → invalid_params, 401/403 →
  not_permitted, else action_failed, unreachable → action_failed with the same hints).
- `readOnly` refuses every mutation with `not_permitted`.
- Poll errors produce the TS `errorSnapshot`; status bar and UI show them, the loop continues.
- Passwords never leave the backend (UI answers carry `hasPassword` only), never logged.

## Testing

- Each ported TS module gets a JUnit 5 test class porting every case of its `.test.ts`, with the
  same fictional fixtures (`fixtures*.ts` → JSON test resources).
- HTTP is faked through `HttpTransport` in unit tests.
- `DevServer` + Playwright exercises every tab against the fixtures (fake transport) and the local
  broker.
- Final smoke test in a sandbox IDE (`runIde`). Committed images use fictional data only.

## Compatibility and packaging

- Kotlin 2.x, JDK 21, IntelliJ Platform Gradle Plugin 2.x, `sinceBuild = 252` (2025.2), no
  `untilBuild`. Depends only on `com.intellij.modules.platform` → every IntelliJ-based IDE.
- Plugin id `io.github.slg1119.rabbitmq-visualizer`, name "RabbitMQ Visualizer", MIT, version 1.0.0.
- No RabbitMQ or JetBrains logos in icons or media.

## Out of scope

- AMQP protocol client (everything goes through the Management HTTP API, as in the Orca plugin).
- Editing the vendored UI beyond `ui/bridge/`.
