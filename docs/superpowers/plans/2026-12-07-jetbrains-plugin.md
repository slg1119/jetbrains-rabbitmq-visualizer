# RabbitMQ Visualizer for JetBrains — Implementation Plan

> **For agentic workers:** this plan runs as Orca Codex workers in waves. Each worker gets ONE task
> below as its spec, works in its own worktree/branch, commits there, and never pushes. Steps use
> checkbox (`- [ ]`) syntax. Read the spec first.

**Goal:** A JetBrains IDE plugin with full feature parity with the Orca RabbitMQ Visualizer v1.2.0.

**Architecture:** The vendored Orca UI (`ui/src`, unchanged) runs in a JCEF tool window; a small
`ui/bridge/` provides `window.orca` over a JSON message bridge. A Kotlin backend ports the Orca
worker: the same `rmq.*` requests with the same JSON shapes, a poll loop, taps, stores, notifications,
status bar and the MCP server.

**Tech Stack:** Kotlin 2.x, JDK 21, IntelliJ Platform Gradle Plugin 2.x, kotlinx.serialization-json,
kotlinx.coroutines, JUnit 5, esbuild (ui bundle), Playwright (browser checks via DevServer).

**Spec:** `docs/superpowers/specs/2026-12-07-jetbrains-plugin-design.md`

## Global Constraints

- Reference behaviour = the TS sources vendored in `ui/src/` (Orca plugin tag v1.2.0). When this plan
  says "port X", port `ui/src/X` line by line, keeping names, messages, limits and edge cases.
  Do not redesign.
- Every TS test case in the referenced `*.test.ts` becomes a JUnit 5 test with the same description
  (`@Test fun \`<same description>\`()`). A task is not done while a case is unported.
- JSON wire shapes are exactly the TS types: same field names; optional TS fields → nullable Kotlin
  properties defaulting to `null`, omitted on encode. Use the shared `RmqJson` everywhere.
- Never edit `ui/src/**`. UI changes go only in `ui/bridge/**`, `ui/index.html`, `ui/build.mjs`,
  `ui/package.json`, `ui/e2e/**`.
- Package root `io.github.slg1119.rabbitmq`. Plugin id `io.github.slg1119.rabbitmq-visualizer`.
- `sinceBuild = "252"`, no `untilBuild`, depend only on `com.intellij.modules.platform`.
- Error codes: `invalid_params`, `not_permitted`, `action_failed`, `not_found`, `unsupported`,
  `limit`, `timeout`.
- Passwords never in logs, events, request answers or test snapshots.
- Committed images use only fictional fixture data. No RabbitMQ/JetBrains logos.
- No network calls in unit tests (use `FakeTransport`). The local broker (http://localhost:15672,
  guest/guest) is used only by manual, DevServer or runIde checks.
- Conventional Commits. Do not push. Do not edit files another task of the same wave owns.
- Before reporting done: `./gradlew test buildPlugin` passes, plus the task's own evidence.

## Waves

| Wave | Tasks (parallel inside a wave) | Starts after |
|------|--------------------------------|--------------|
| 0 | Task 0 Foundation | — |
| 1 | Task 1 Console/Admin/Topology · Task 2 Message tools · Task 3 Flow + Tap · Task 4 Watch/History/Notify/Profiles/Env | Task 0 merged to `main` |
| 2 | Task 5 MCP server · Task 6 End-to-end, IDE polish, README | Wave 1 merged |
| 3 | Release (coordinator) | Wave 2 merged |

## File structure (owner task in brackets)

```
build.gradle.kts, settings.gradle.kts, gradle.properties, gradlew*  [0]
src/main/resources/META-INF/plugin.xml                               [0; Task 6 may edit]
src/main/resources/icons/rabbit.svg, rabbit_dark.svg                 [0]
ui/package.json, ui/build.mjs, ui/index.html, ui/bridge/*.ts          [0; Task 6 may edit]
src/main/kotlin/io/github/slg1119/rabbitmq/
  core/Json.kt  core/RpcError.kt  core/RequestRegistry.kt  core/Host.kt  core/Config.kt   [0]
  client/HttpTransport.kt  client/ManagementClient.kt                                     [0]
  domain/Model.kt                                                                          [0]
  domain/ConsoleModel.kt  domain/TopologyModel.kt                                          [1]
  domain/Actions.kt  domain/MessageTools.kt                                                [2]
  domain/FlowModel.kt  domain/Tap.kt                                                       [3]
  domain/Watch.kt  domain/History.kt  domain/Notify.kt  domain/Profiles.kt  domain/EnvDetect.kt [4]
  handlers/HandlerGroup.kt  handlers/CoreHandlers.kt                                       [0]
  handlers/ConsoleHandlers.kt [1]  handlers/MessageHandlers.kt [2]
  handlers/FlowHandlers.kt [3]  handlers/TapHandlers.kt [3]
  handlers/WatchHandlers.kt [4]  handlers/ProfileHandlers.kt [4]
  service/RabbitService.kt  service/TapEngine.kt                                           [0]
  service/Poller.kt  service/Connections.kt                         [0; in Wave 1 only Task 4 edits]
  bridge/BridgeRouter.kt                                                                   [0]
  ide/*  (ToolWindow, JcefPanel, RabbitSettings, SettingsConfigurable, IdeStorage, IdeSecrets,
          IdeHost, StatusBar widget + factory, Actions, ThemeSync, StartupActivity) [0; Task 6 polishes]
  mcp/*                                                                                    [5]
src/dev/kotlin/io/github/slg1119/rabbitmq/dev/   DevServer, DevHost, FixtureTransport      [0; Task 6 extends]
src/dev/resources/devfixtures/core.json [0] console.json [1] messages.json [2] flow.json [3] profiles.json [4]
src/test/kotlin/...   one test class per ported module (owner = module owner); TestHost, FakeTransport [0]
src/test/resources/fixtures/fixtures.json [0]  fixtures-topology.json [1]  fixtures-tap.json [3]
```

Wave 0 creates each Wave 1 handler file as an empty `HandlerGroup` object, so Wave 1 workers only fill
in their own files and the `ALL_HANDLER_GROUPS` list never conflicts. `FixtureTransport` merges every
`devfixtures/*.json` on the dev classpath, so each task adds its own JSON file.

`devfixtures/*.json` format: `{ "<METHOD> <path-with-query>": { "status": 200, "body": <json> } }`;
a key ending in `*` matches by prefix. Fictional data only (reuse the fixture names from `ui/src/fixtures*.ts`).

---

### Task 0: Foundation — build, bridge, core, client, model, poller, IDE shell

**Owner of:** everything marked `[0]` above.

**Interfaces produced (later tasks rely on these exact names):**

```kotlin
// core/Json.kt
package io.github.slg1119.rabbitmq.core
val RmqJson: Json = Json { ignoreUnknownKeys = true; explicitNulls = false; encodeDefaults = true }

// core/RpcError.kt
class RpcError(val code: String, message: String) : Exception(message)
fun failure(code: String, message: String): RpcError = RpcError(code, message)
/** worker.ts `text()`: a string, non-empty unless allowEmpty. */
fun text(value: JsonElement?, field: String, allowEmpty: Boolean = false): String
/** worker.ts `record()`: null/absent → null; an object whose values pass `valid`, else invalid_params. */
fun record(value: JsonElement?, field: String, valid: (JsonElement) -> Boolean): JsonObject?
/** worker.ts `mapError()`. */
fun mapError(action: String, error: Throwable): RpcError

// core/RequestRegistry.kt
typealias Handler = suspend (input: JsonElement?) -> JsonElement
class RequestRegistry {
  fun handle(name: String, handler: Handler)          // throws IllegalStateException if registered twice
  suspend fun dispatch(name: String, input: JsonElement?): JsonElement  // unknown → RpcError("not_found", "Unknown request <name>")
  fun names(): Set<String>
}

// core/Host.kt — what the backend needs from its environment (IDE, DevServer or tests)
interface KeyValueStore {
  suspend fun get(key: String): JsonElement?
  suspend fun set(key: String, value: JsonElement)
  suspend fun delete(key: String)
  suspend fun keys(): List<String>
  fun onDidChange(listener: (key: String) -> Unit): AutoCloseable
}
interface SettingsStore {
  fun all(): JsonObject                        // every key with its current value (defaults filled)
  fun get(key: String): JsonElement?
  fun set(key: String, value: JsonElement)
  fun onDidChange(listener: (key: String) -> Unit): AutoCloseable
}
interface SecretStore {
  suspend fun get(key: String): String?
  suspend fun set(key: String, value: String)
  suspend fun delete(key: String)
}
data class StatusBarState(val text: String, val tone: String, val tooltip: String)
interface Host {
  val storage: KeyValueStore
  val settings: SettingsStore
  val secrets: SecretStore
  fun emit(event: String, payload: JsonElement)  // panel event to every open UI, e.g. "rmq.updated"
  fun statusBar(state: StatusBarState)
  fun notify(title: String, body: String)
  fun log(message: String)
  fun workspaceRoot(): java.nio.file.Path?       // focused project's base dir, null if none
  fun onWorkspaceChanged(listener: () -> Unit): AutoCloseable
  suspend fun saveFile(suggestedName: String, mimeType: String, data: ByteArray): String  // "saved" | "cancelled"
  fun openExternal(url: String): Boolean
}

// core/Config.kt — port of Config/DEFAULT_CONFIG (model.ts) + the settings parsing in worker.ts loadProfileConnection()
@Serializable data class Config(/* every field of TS Config, same names and defaults */)
val DEFAULT_CONFIG: Config
fun parseSettings(settings: JsonObject): Config   // type checks, metric enum, integer rules, pollSeconds clamp 2..300

// client/HttpTransport.kt
data class HttpRequestSpec(val method: String, val url: String, val headers: Map<String, String>, val body: String?, val timeoutMs: Long)
data class HttpResponseSpec(val status: Int, val body: String)
fun interface HttpTransport { suspend fun send(request: HttpRequestSpec): HttpResponseSpec }  // throws java.io.IOException when unreachable
class JdkHttpTransport : HttpTransport                     // java.net.http.HttpClient
// test sources: class FakeTransport(routes: Map<String, HttpResponseSpec>) : HttpTransport — key "METHOD /api/path?query", records requests

// client/ManagementClient.kt — port of client.ts; every exported function becomes a member, same parameters
class ApiError(message: String, val status: Int?) : Exception(message)
class ManagementClient(private val transport: HttpTransport) {
  suspend fun api(config: Config, password: String, method: String, path: String, body: JsonElement? = null): JsonElement?
  // fetchRaw, listConnections, listChannels, listExchanges, listVhosts, getQueue, getExchange,
  // listQueueBindings, listExchangeBindings, publish, getMessages, purgeQueue, deleteQueue,
  // declareQueue, closeConnection, and every other export of client.ts.
}

// domain/Model.kt — port of model.ts: Snapshot and all nested types, Raw* types, summarize,
// emptySnapshot, errorSnapshot, statusBarState and every other export.

// service/Connections.kt
data class Connection(val config: Config, val password: String, val readOnly: Boolean)
interface ConnectionSource { suspend fun connection(): Connection }
class SettingsConnectionSource(host: Host) : ConnectionSource
   // settings → parseSettings; password = secret passwordKey("default") from ui/src/profiles.ts
   //   ?: ("guest" if username == "guest" else ""); readOnly = settings readOnly

// service/TapEngine.kt
interface TapEngine { suspend fun stopAll() }
object NoopTapEngine : TapEngine { override suspend fun stopAll() {} }

// service/RabbitService.kt
class RabbitService(val host: Host, transport: HttpTransport, val scope: CoroutineScope) {
  val registry: RequestRegistry
  val client: ManagementClient
  var connections: ConnectionSource             // SettingsConnectionSource by default
  var taps: TapEngine                           // NoopTapEngine until Task 3
  val snapshot: Snapshot                        // latest
  suspend fun connection(): Connection = connections.connection()
  /** worker.ts mutate(): refuse when readOnly (not_permitted "<action> is disabled: …"), map errors, then pollSoon(). */
  suspend fun <T> mutate(action: String, block: suspend (Connection) -> T): T
  suspend fun poll(): Snapshot                  // joins an in-flight poll
  fun pollSoon()
  fun start()                                   // registers ALL_HANDLER_GROUPS, starts the loop, settings change → pollSoon
  fun stop()                                    // stops loop, taps.stopAll(), closes subscriptions
}

// handlers/HandlerGroup.kt
interface HandlerGroup { fun register(service: RabbitService) }
val ALL_HANDLER_GROUPS: List<HandlerGroup> = listOf(CoreHandlers, ConsoleHandlers, MessageHandlers,
  FlowHandlers, TapHandlers, WatchHandlers, ProfileHandlers)
// ConsoleHandlers … ProfileHandlers are created empty: `object X : HandlerGroup { override fun register(service: RabbitService) {} }`
```

**Bridge protocol (ui/bridge ↔ BridgeRouter), exact:**

- JS → Kotlin message: `{"id": <int>, "method": <string>, "params": <object|null>}`.
- Kotlin → JS reply: `window.__rmqReply(id, true, value)` or `window.__rmqReply(id, false, {"code","message"})`.
- Kotlin → JS event: `window.__rmqEvent(channel, payload)`; channels: `plugin` `{event, payload}`,
  `storage` `{key}`, `settings` `{key}`, `theme` `{colorScheme: "light"|"dark"}`.
- Methods: `plugin.request {name, input}` → `registry.dispatch`; `storage.get {key}`, `storage.set {key,value}`,
  `storage.delete {key}`, `storage.keys {}`; `settings.get {key?}` (no key → whole object), `settings.set {key,value}`;
  `secrets.get {key}`, `secrets.set {key,value}`, `secrets.delete {key}` (same store and keys the
  backend reads: the panel writes `password:*` directly);
  `files.saveAs {suggestedName, mimeType, data?: string, dataBase64?: string}` → `{status}`;
  `shell.openExternal {url}` → `{opened}` (http/https only); `env.get {}` → `{locale, colorScheme}`.
- Transports: JCEF — `window.__rmqSend(jsonString)` injected with `JBCefJSQuery`; DevServer —
  `POST /rpc` (body = message, answer `{"ok":true,"value":…}` or `{"ok":false,"error":{code,message}}`)
  and `GET /events` (SSE, `data: {"channel":…, "payload":…}`).
- `ui/bridge/frame-api.ts` builds `window.orca` with every member `ui/src/frame/orca.ts` calls:
  `plugin.request(name,input,options)`, `plugin.on(event,handler)`, `storage.{get,set,delete,keys,onDidChange}`,
  `settings.{get,set,onDidChange}`, `secrets.{get,set,delete}`, `files.saveAs`, `shell.openExternal`,
  `on(event,handler)` (`theme`), `host.{call,has}` (`has` → false, `call` rejects `not_permitted`),
  `api {major:1, minor:0}`, `locale`. `options.timeoutMs` → reject with code `timeout`;
  `options.signal` abort → reject.
- `ui/bridge/entry.ts`: picks the transport (`window.__rmqSend` present → JCEF, else DevServer),
  installs `window.orca`, sets `html.light` from `env.get`, then `await import('../src/frame/main.ts')`.

**Steps:**

- [ ] **0.1 Gradle project.** Generate the wrapper with the installed `gradle` (version supported by
  the latest IntelliJ Platform Gradle Plugin 2.x). `build.gradle.kts`: plugins
  `org.jetbrains.kotlin.jvm`, `org.jetbrains.kotlin.plugin.serialization`,
  `org.jetbrains.intellij.platform`; kotlinx-serialization-json; coroutines from the platform
  (follow the IntelliJ Platform Gradle Plugin docs: do not bundle kotlinx-coroutines into the plugin;
  tests and the dev source set get it explicitly); JUnit 5 + kotlinx-coroutines-test; target
  IntelliJ IDEA 2025.2 (`sinceBuild 252`); `pluginVerification { ides { recommended() } }`.
  Gradle property `localIde` (optional path) makes `runIde` use a local IDE
  (e.g. `/Applications/PyCharm.app`). A `dev` source set (depends on main output) for the DevServer,
  not packaged in the plugin. Tasks: `buildUi` (Exec `npm ci` then `node build.mjs` in `ui/`;
  inputs `ui/src`, `ui/bridge`, `ui/index.html`, `ui/build.mjs`; output `ui/dist`),
  `processResources` copies `ui/dist` → `webview/`, `runDevServer` (JavaExec of the dev source set's
  `io.github.slg1119.rabbitmq.dev.DevServerKt`, `--args` pass-through). `.gitignore`:
  `.gradle/ build/ ui/node_modules/ ui/dist/ .intellijPlatform/ .idea/ *.iml .kotlin/`.
  Commit `ui/package-lock.json`. Evidence: `./gradlew build` succeeds.
- [ ] **0.2 UI bundle.** `ui/package.json` (private, devDependency `esbuild`), `ui/build.mjs`:
  entry `bridge/entry.ts`, `bundle`, `format: 'esm'`, `splitting: true`, `outdir: 'dist'`,
  `jsx: 'automatic'`, `jsxImportSource: 'orca'`, alias `orca` → `./src/frame/orca.ts`,
  `orca/jsx-runtime` and `orca/jsx-dev-runtime` → `./src/frame/jsx-runtime.ts` (`orca/frame`,
  `orca/worker` are `import type` only and get erased), copy `index.html`, `src/frame/frame.css`,
  `src/flow/flow.css` into `dist/`. `ui/index.html`: links both CSS files, `<main id="root"></main>`,
  `<script type="module" src="entry.js"></script>`. Write `ui/bridge/frame-api.ts`,
  `ui/bridge/transport-jcef.ts`, `ui/bridge/transport-http.ts`, `ui/bridge/entry.ts` per the protocol.
  Evidence: `node build.mjs` produces `dist/entry.js` + chunks with no errors.
- [ ] **0.3 Core (TDD).** `core/*` as specified. Tests: `RpcErrorTest` (text/record/mapError: one test
  per branch of the TS functions, e.g. 404 → invalid_params with "not found (it may have been
  deleted, or the vhost is wrong)"), `RequestRegistryTest` (dispatch, unknown name, duplicate),
  `ConfigTest` (parseSettings: wrong types ignored, bad metric ignored, negative ints ignored except
  pollSeconds, pollSeconds clamped 2..300, non-integers ignored).
- [ ] **0.4 Client (TDD).** Port `client.ts` fully onto `HttpTransport` (4000 ms timeout, Basic auth,
  `accept: application/json, */*;q=0.5`, URL validation, 401 message, error detail parsing, the
  column lists, vhost/name encoding). There is no client.test.ts: write one test per branch
  (invalid URL, bad path, unreachable, 401, non-2xx with JSON `reason`, empty body → null,
  vhost `/` → `%2F`, publish body shape, getMessages body shape).
- [ ] **0.5 Model (TDD).** Port `model.ts` (+ `fixtures.ts` → `src/test/resources/fixtures/fixtures.json`)
  and every case of `model.test.ts`.
- [ ] **0.6 Service (TDD).** `Connections.kt`, `TapEngine.kt`, `RabbitService.kt`, `Poller.kt` (port of
  worker.ts `run()`/`poll()` WITHOUT watchlist/history/notify/profiles, which Task 4 adds: fetchRaw →
  summarize → emit `rmq.updated` → status bar when changed; errors → errorSnapshot; settings change →
  poll, rerun if in flight; interval = pollSeconds), `CoreHandlers` (`rmq.snapshot`: idle → poll,
  else current; `rmq.refresh`: poll). Test sources: `TestHost` (in-memory Host recording emits,
  status bar states, notifications) and `FakeTransport`, both reused by every task. Tests: first poll
  emits `rmq.updated` with status ok; unreachable → status error and the next poll still runs;
  readOnly mutate → not_permitted; mutate maps ApiError 404 → invalid_params; a mutate triggers a poll.
- [ ] **0.7 BridgeRouter (TDD).** Every method above against `TestHost`; unknown method → `not_found`;
  handler `RpcError` → `{ok:false, error:{code,message}}`; other exceptions → `action_failed`.
- [ ] **0.8 IDE shell.** `plugin.xml`: tool window `RabbitMQ` (anchor right, icon `/icons/rabbit.svg`,
  factory `ide.RabbitToolWindowFactory`), application service `ide.RabbitApp` (creates `IdeHost` +
  `RabbitService` with `JdkHttpTransport`, starts on first use, stops on dispose),
  `applicationConfigurable` parent `tools` "RabbitMQ Visualizer", `statusBarWidgetFactory`,
  `notificationGroup` id "RabbitMQ Visualizer" displayType BALLOON, actions `RabbitMQ.Refresh`
  "RabbitMQ: Refresh now" and `RabbitMQ.Toggle` "RabbitMQ: Toggle panel" (Tools menu),
  `postStartupActivity` that starts the service. `RabbitSettings` (`PersistentStateComponent`,
  storage file `rabbitmq-visualizer.xml`) holds the 18 settings of the Orca manifest with the same
  keys, defaults and limits: url `http://localhost:15672`, username `guest`, vhost ``, queueFilter ``,
  dlqPattern `(\.dlq|\.dead|[-_.]dlx|[-_]dlq)$`, pollSeconds 5 [2..300], flowSeconds 2 [1..60],
  metric `messages`|`ready`|`unacked`, warnAt 1000 [≥0], dangerAt 10000 [≥0], warnOnDlq true,
  warnOnStalled false, readOnly false, autoDetectEnv true, notifyLevel true, notifyDlq true,
  notifyWatch true, mcpAllowWrites false. `SettingsConfigurable` (Kotlin UI DSL): a field per
  setting plus a password field writing the default password secret. `IdeStorage` (app-level
  PersistentStateComponent, map key → JSON string, change listeners). `IdeSecrets` (PasswordSafe,
  `CredentialAttributes(generateServiceName("RabbitMQ Visualizer", key))`, never on the EDT).
  `JcefPanel`: `JBCefBrowser`; serve classpath `/webview/**` at `http://rmq-visualizer/` through a
  CEF request/scheme handler with correct MIME types (`.js` → `text/javascript`, `.css`, `.html`);
  `JBCefJSQuery` → `BridgeRouter` → reply with `executeJavaScript`; events from `Host.emit` fan out
  to every open panel; a plain label when `JBCefApp.isSupported()` is false. `ThemeSync`: LAF change
  → `theme` event (light when `JBColor.isBright()`). Status bar widget: text + tooltip from
  `StatusBarState`, click opens the tool window. `IdeHost.workspaceRoot()`: base path of the last
  focused project (track project frame activation); `onWorkspaceChanged` fires on focus change.
  Icons: `rabbit.svg` (fill `#6E6E6E`) and `rabbit_dark.svg` (fill `#AFB1B3`), 16×16,
  `viewBox="0 0 24 24"`, path copied verbatim from the Orca manifest:
  `M14.9 10.38C13.82 7.26 13.46 3.9 14.42 1.98c0.6 -1.2 1.8 -1.08 2.16 0.24c0.72 2.4 0.36 5.52 -0.48 8.16ZM16.58 10.62c-0.24 -3.24 0.6 -6.6 2.04 -7.92c0.96 -0.84 2.04 -0.36 2.04 0.96c0 2.4 -1.44 5.04 -2.88 6.96ZM13.82 12.78A3.48 3.48 0 1 1 20.78 12.78A3.48 3.48 0 1 1 13.82 12.78ZM5.78 22.86c-1.92 -1.68 -2.16 -4.8 -0.72 -7.44c1.68 -3.12 5.28 -4.8 8.88 -4.56c4.08 0.24 6.96 3.12 6.48 6.96c-0.36 2.88 -2.4 5.04 -5.52 5.04ZM3.26 18.78A1.56 1.56 0 1 1 6.38 18.78A1.56 1.56 0 1 1 3.26 18.78ZM17.54 12.06A1.08 1.08 0 1 0 19.7 12.06A1.08 1.08 0 1 0 17.54 12.06Z`
  (default nonzero fill: the eye subpath winds the other way and cuts out of the head).
- [ ] **0.9 DevServer.** `src/dev/.../DevServer.kt` `main(args)`: JDK `HttpServer` on
  `127.0.0.1:<--port, default 47700>` serving `ui/dist`, `POST /rpc` → `BridgeRouter`, `GET /events`
  SSE; `DevHost` = file-backed storage/settings/secrets in `build/devserver/*.json`; `--fixtures`
  uses `FixtureTransport` (merges every `devfixtures/*.json`) instead of the real broker. Create
  `devfixtures/core.json` with the overview/queues/nodes routes `fetchRaw` calls, from `fixtures.ts`.
  Evidence: `./gradlew runDevServer --args=--fixtures`, open `http://127.0.0.1:47700/` with
  Playwright, the Overview tab shows the fixture broker, no console errors; screenshot stays out of
  the repo.
- [ ] **0.10 Verify + commit.** `./gradlew test buildPlugin` green. `./gradlew runIde` (with
  `-PlocalIde=/Applications/PyCharm.app` if downloading the IDE is slow) opens the tool window and
  shows Overview against the local broker. Report the commands and results.

---

### Task 1: Console, Admin and Topology

**Owner of:** `domain/ConsoleModel.kt`, `domain/TopologyModel.kt`, `handlers/ConsoleHandlers.kt`,
`devfixtures/console.json`, `fixtures/fixtures-topology.json`, their tests.

**Consumes:** `RabbitService.connection()`, `ManagementClient`, `RpcError`, `mapError`, `RmqJson`, `TestHost`, `FakeTransport`.

**Produces:** `rmq.list`, `rmq.queue`, `rmq.exchange`, `rmq.topology`, `rmq.admin` with the TS shapes
(`ListResult`, `QueueDetail`, `ExchangeDetail`, `Topology`, `AdminResult`).

- [ ] Port `console-model.ts` + every case of `console-model.test.ts`.
- [ ] Port `topology-model.ts` (+ `fixtures-topology.ts` → JSON) + every case of `topology-model.test.ts`.
- [ ] Port `handlers/topology.ts`, `handlers/admin.ts` (+ `handlers/admin.test.ts`: 401/403 → `denied`,
  users without password hashes, node info) and the `rmq.list`/`rmq.queue`/`rmq.exchange` handlers of
  `worker.ts` into `ConsoleHandlers.register`.
- [ ] Handler tests with `FakeTransport` + `TestHost`: one success and one API error per request.
- [ ] `devfixtures/console.json` routes; DevServer check: Queues, Exchanges, Connections, Channels,
  VHosts, Topology and Admin tabs render against `--fixtures`.
- [ ] `./gradlew test buildPlugin` green, commit.

### Task 2: Message tools

**Owner of:** `domain/Actions.kt`, `domain/MessageTools.kt`, `handlers/MessageHandlers.kt`,
`devfixtures/messages.json`, their tests.

**Consumes:** `RabbitService.mutate`, `RabbitService.connection()`, `ManagementClient`, `text()`, `record()`, `mapError()`.

**Produces:** `rmq.publish`, `rmq.peek`, `rmq.purge`, `rmq.deleteQueue`, `rmq.declareQueue`,
`rmq.closeConnection`, `rmq.redrive`, `rmq.redriveTargets`, `rmq.searchFetch`; and, for Task 5, these
public top-level functions in `handlers/MessageHandlers.kt`:
`fun peekAnswer(messages: JsonArray, requeue: Boolean): JsonObject`,
`suspend fun redrive(service: RabbitService, request: JsonObject): JsonObject`,
`suspend fun publishMessages(service: RabbitService, input: JsonObject): JsonObject`.

- [ ] Port `actions.ts` + `actions.test.ts`; `message-tools.ts` + `message-tools.test.ts`.
- [ ] Port the publish/peek/purge/deleteQueue/declareQueue/closeConnection handlers of `worker.ts`
  (identical validation messages), `handlers/index.ts` (`peekAnswer`, 1 MiB fitting) and
  `handlers/redrive.ts` + `handlers/redrive.test.ts`.
- [ ] Handler tests: readOnly refusal for each mutation; publish repeat partial failure
  ("Sent N of M messages, then: …"); default exchange without routing key → invalid_params;
  payload over the limit → invalid_params.
- [ ] `devfixtures/messages.json`; DevServer check of Publish, Get messages, Search and Redrive.
- [ ] `./gradlew test buildPlugin` green, commit.

### Task 3: Live flow and live tap

**Owner of:** `domain/FlowModel.kt`, `domain/Tap.kt`, `handlers/FlowHandlers.kt`,
`handlers/TapHandlers.kt`, `devfixtures/flow.json`, `fixtures/fixtures-tap.json`, their tests.

**Consumes:** `RabbitService.connection()`, `RabbitService.scope`, `ManagementClient`.

**Produces:** `rmq.flow`, `rmq.tap.start`, `rmq.tap.poll`, `rmq.tap.stop`, `rmq.tap.list`; and, for
Task 5, `class DefaultTapEngine : TapEngine` mirroring `tap.ts` (`start`, `poll`, `stop`, `list`,
`stopAll`), installed as `service.taps` in `TapHandlers.register`.

- [ ] Port `flow-model.ts` + `flow-model.test.ts`; `handlers/flow.ts` + `handlers/flow.test.ts`.
- [ ] Port `tap.ts` (+ `fixtures-tap.ts` → JSON) + `tap.test.ts`; `handlers/tap.ts` + `handlers/tap.test.ts`.
  Timers and idle expiry run as coroutines on `service.scope` with an injectable clock for tests.
- [ ] `stopAll()` deletes every `orca.tap.*` queue it created (`RabbitService.stop()` calls it).
- [ ] `devfixtures/flow.json`; DevServer check: the Flow tab animates with fixture rates. Manual
  check against the local broker: start a tap, publish a test message, see it, stop the tap, the
  temporary queue is gone. Report it.
- [ ] `./gradlew test buildPlugin` green, commit.

### Task 4: Watchlist, history, notifications, profiles, workspace detection

**Owner of:** `domain/Watch.kt`, `domain/History.kt`, `domain/Notify.kt`, `domain/Profiles.kt`,
`domain/EnvDetect.kt`, `handlers/WatchHandlers.kt`, `handlers/ProfileHandlers.kt`,
`devfixtures/profiles.json`, and in Wave 1 the only editor of `service/Poller.kt` and
`service/Connections.kt`; their tests.

**Consumes:** `Host` (storage, secrets, notify, statusBar, workspaceRoot, onWorkspaceChanged),
`RabbitService`, `Model.kt`, `service.taps.stopAll()`.

**Produces:** `rmq.watchlist`, `rmq.profiles.list|save|saveDetected|delete|activate`, `rmq.testProfile`;
`class ProfileConnectionSource : ConnectionSource`, installed as `service.connections` in
`ProfileHandlers.register`.

- [ ] Port `watch.ts`, `history.ts`, `notify.ts`, `profiles.ts`, `env-detect.ts` + their tests.
- [ ] Port `handlers/profiles.ts` (+ `worker-profiles.test.ts`) and the `rmq.watchlist` handler.
  Workspace = `host.workspaceRoot()`, reading `.env`, `.env.local`, `.env.development` (skip files
  over 256 KiB); re-detect on `host.onWorkspaceChanged`; `autoDetectEnv` off → no detection.
- [ ] Extend `Poller.kt` to the full `worker.ts run()`: profile switch (save old history, stop taps,
  reset stores), watchlist, history record + trends + save every 60 s, notification decisions →
  `host.notify`, `withProfileStatus` on the status bar, storage changes of the watchlist/profile keys
  → poll after 400 ms. Port the `worker-watch.test.ts` and `worker.test.ts` cases covering these.
- [ ] `devfixtures/profiles.json` if needed; DevServer check: profile save/activate, watchlist edit
  persists across reload, trends card appears after a few polls.
- [ ] `./gradlew test buildPlugin` green, commit.

### Task 5: MCP tools server

**Owner of:** `mcp/*` and its tests. **Consumes:** `peekAnswer`, `redrive`, `publishMessages`
(Task 2), `DefaultTapEngine` (Task 3), `RabbitService.poll()`, `RabbitService.connection()`.

- [ ] Port `mcp/router.ts` (+ test), `mcp/tools.ts` (+ `tools.test.ts`, `tap-tool.test.ts`) and
  `mcp/server.ts` (+ test) onto JDK `HttpServer` at `127.0.0.1:15690/mcp`; port in use → log and
  continue; `mcpAllowWrites` off refuses publish/redrive; `RabbitService.start/stop` starts/stops it
  (add the two calls in `RabbitService.kt`; Task 6 does not touch that file).
- [ ] Manual check: `curl` `initialize` + `tools/list` against DevServer or the sandbox IDE.
- [ ] `./gradlew test buildPlugin` green, commit.

### Task 6: End-to-end, IDE polish, README

**Owner of:** `ide/*` polish, `plugin.xml` description/change notes, `README.md`, `README.ko.md`,
`docs/media/*` (fictional only), `ui/e2e/*`, dev source set extensions.

- [ ] Playwright e2e against `runDevServer --args=--fixtures`: every tab renders, Overview numbers
  match fixtures, profile form saves, watchlist edit persists, Flow animates, no console errors.
  Script `ui/e2e/smoke.mjs`, runnable with `node` (uses the `playwright` devDependency).
- [ ] Theme: `--orca-*` CSS variables from LAF colours (background, foreground, borders, accent,
  error/warning) injected on load and on LAF change.
- [ ] `runIde` smoke on the local broker (screens viewed locally, never committed).
- [ ] README (EN + KO): features, install (zip from GitHub Releases; Marketplace later), settings,
  MCP, development (`./gradlew runIde`, `./gradlew runDevServer --args=--fixtures`,
  `scripts/sync-ui.sh`).
- [ ] `./gradlew test buildPlugin verifyPlugin` green, commit.

### Wave 3: Release (coordinator)

- [ ] Merge, version `1.0.0`, `./gradlew buildPlugin verifyPlugin`, tag `v1.0.0`, push `main` + tag to
  `origin` and create the GitHub release with the plugin zip — only after the user says so.
