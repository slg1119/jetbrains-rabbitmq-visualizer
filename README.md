<a id="top"></a>

<div align="center">

**English** | [한국어](README.ko.md)

<img src="assets/cover.png" alt="Queue Visualizer: the live flow in a JetBrains IDE tool window, with the status bar widget of a demo broker" width="100%">

<h1><img src="assets/icon.png" alt="" width="40" align="center">&nbsp;Queue Visualizer: RabbitMQ &amp; SQS</h1>

<p><b>RabbitMQ and Amazon SQS, right inside the IDE.</b><br>
A live status bar widget, a management console in a tool window, an animated message flow, DLQ redrive and an MCP server for your agents.</p>

<p>
<a href="https://plugins.jetbrains.com/plugin/37126"><img alt="JetBrains Marketplace" src="https://img.shields.io/jetbrains/plugin/v/37126?style=flat-square&color=ff6a5a&label=marketplace&logo=jetbrains&logoColor=white"></a>
<a href="https://github.com/slg1119/jetbrains-rabbitmq-visualizer/releases/latest"><img alt="latest release" src="https://img.shields.io/github/v/release/slg1119/jetbrains-rabbitmq-visualizer?style=flat-square&color=ff6a5a&label=version"></a>
<img alt="IntelliJ Platform 2025.2 or newer" src="https://img.shields.io/badge/IntelliJ%20Platform-%E2%89%A5%202025.2-9b6bff?style=flat-square">
<img alt="Kotlin 2.2" src="https://img.shields.io/badge/Kotlin-2.2-b07cf6?style=flat-square">
<img alt="MCP ready" src="https://img.shields.io/badge/MCP-ready-ff4f7b?style=flat-square">
<img alt="326 tests passing" src="https://img.shields.io/badge/tests-326%20passing-5fad65?style=flat-square">
<img alt="license MIT" src="https://img.shields.io/badge/license-MIT-3574f0?style=flat-square">
</p>

<p>
<a href="#-quick-start">Quick start</a> ·
<a href="#-features">Features</a> ·
<a href="#-screenshots">Screenshots</a> ·
<a href="#%EF%B8%8F-configuration">Configuration</a> ·
<a href="#-mcp-for-agents">MCP</a> ·
<a href="#-troubleshooting">FAQ</a>
</p>

</div>

---

## Why

Queues back up while you are deep in code, and the RabbitMQ Management UI sits in a browser tab you forgot about.
Queue Visualizer puts the broker next to your code: a status bar widget that turns yellow when a dead-letter queue fills,
and a tool window to inspect queues, watch messages flow, publish test messages, read dead letters and send them back.
Your coding agents get the same view through a local MCP server, with writes off until you allow them.

It runs in **IntelliJ IDEA, PyCharm, WebStorm, GoLand, Rider, PhpStorm, RubyMine, CLion, DataGrip, Android Studio** and every other IDE on the IntelliJ Platform 2025.2 or newer.

## ✨ Features

<table>
<tr>
<td width="33%" valign="top"><b>📟 Status bar widget</b><br>Messages, in/out rates and dead letters in every project window, with a detailed tooltip. Click it to open the tool window.</td>
<td width="33%" valign="top"><b>🧭 Management console</b><br>Overview, Flow, Connections, Channels, Exchanges, Queues, Topology and Admin tabs, with sortable tables and detail views. Add or delete exchanges and bindings without leaving the IDE.</td>
<td width="33%" valign="top"><b>🌊 Live flow</b><br>An animated map of producers → exchanges → queues → consumers, with message rates, dead-letter paths and queue depth at a glance.</td>
</tr>
<tr>
<td valign="top"><b>✉️ Publish, get, purge</b><br>Publish with headers, properties and saved templates; peek with pretty-printed JSON; open a message in an editor tab or compare two in the diff viewer; purge or delete with a two-step confirm.</td>
<td valign="top"><b>♻️ DLQ redrive</b><br>Finds a DLQ's source queue and moves messages back, optionally stripping <code>x-death</code> headers.</td>
<td valign="top"><b>📡 Live tap</b><br>Watch the messages passing through a queue, exchange or flow edge as they arrive, without consuming them.</td>
</tr>
<tr>
<td valign="top"><b>📌 Watchlist &amp; alerts</b><br>Pin queues with their own thresholds; get IDE notifications for critical levels, new dead letters and watched queues.</td>
<td valign="top"><b>📈 Trends</b><br>Sparklines for backlog and rates over 5 minutes, 1 hour or 24 hours, kept across IDE restarts. Each queue's detail charts its in and out rates.</td>
<td valign="top"><b>🕸️ Topology &amp; DLX chains</b><br>A routing tree from exchanges to queues, and dead-letter chains that end in DLQs, with cycles and dropped letters flagged.</td>
</tr>
<tr>
<td valign="top"><b>🔀 Profiles &amp; .env detection</b><br>Switch between local, staging and production brokers, or pick up <code>RABBITMQ_URL</code> from the open project's <code>.env</code>.</td>
<td valign="top"><b>🤖 MCP server</b><br>Queue tools for RabbitMQ and SQS, served on <code>127.0.0.1</code> only.</td>
<td valign="top"><b>🎨 Feels native</b><br>Follows your IDE theme, lives in a right-hand tool window, finds queues and exchanges from Search Everywhere and keeps passwords in the IDE Password Safe.</td>
</tr>
<tr>
<td valign="top" colspan="3"><b>🛡️ Read-only safety</b>: one switch hides and refuses every change. Production-looking profiles start read-only, and the backend refuses writes even if a button is reached.</td>
</tr>
</table>

## 📸 Screenshots

<table>
<tr>
<td colspan="2"><img src="assets/screenshots/01-ide.png" alt="An IDE with the RabbitMQ tool window showing the summary card, what needs attention and the status bar widget"><p align="center"><sub><b>Tool window and status bar widget</b></sub></p></td>
</tr>
<tr>
<td width="50%"><img src="assets/screenshots/02-flow.png" alt="Live flow grouped by prefix, the throughput chart and the status bar tooltip"><p align="center"><sub><b>Live flow and trends</b></sub></p></td>
<td width="50%"><img src="assets/screenshots/03-dlq.png" alt="A DLQ with the redrive card, why messages died and the latest dead letters, next to peeked JSON messages"><p align="center"><sub><b>Read dead letters and redrive them</b></sub></p></td>
</tr>
<tr>
<td><img src="assets/screenshots/04-topology.png" alt="The routing tree and dead-letter chains"><p align="center"><sub><b>Topology and dead-letter chains</b></sub></p></td>
<td><img src="assets/screenshots/05-mcp.png" alt="MCP tools and an agent conversation about a backed-up queue"><p align="center"><sub><b>MCP tools for agents</b></sub></p></td>
</tr>
<tr>
<td colspan="2"><img src="assets/screenshots/06-sqs.png" alt="SQS queue overview and DLQ move task"><p align="center"><sub><b>Amazon SQS</b></sub></p></td>
</tr>
</table>

<sub>All screenshots show a fictional demo broker (<code>src/dev/resources/devfixtures</code>), rendered by <code>scripts/shoot-media.mjs</code>.</sub>

## 🚀 Quick start

1. **Install** from [JetBrains Marketplace](https://plugins.jetbrains.com/plugin/37126): **Settings → Plugins → Marketplace**, search **Queue Visualizer: RabbitMQ & SQS**.
   Or download `rabbitmq-visualizer-<version>.zip` from the [latest release](https://github.com/slg1119/jetbrains-rabbitmq-visualizer/releases/latest)
   and use **Settings → Plugins → ⚙ → Install Plugin from Disk…**.
2. Restart if the IDE asks.
3. **No broker yet?** Start one locally:
   ```sh
   docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:4-management
   ```
4. **Open the panel**: click the **Queue Visualizer** tool window on the right, click the status bar widget, or run **Tools → Queue Visualizer: Toggle panel** (**Queue Visualizer: Refresh now** polls at once).
   Out of the box it connects to `http://localhost:15672` as `guest`.
5. **Another broker?** Set `url`, `username` and **Password** in **Settings → Tools → Queue Visualizer**, add a profile in the panel's **Profiles** section, or put `RABBITMQ_URL` in the project's `.env`.

> [!TIP]
> Point it at the **management** port (`15672`), not AMQP's `5672`. The plugin talks to the Management HTTP API, so the `rabbitmq_management` plugin must be enabled on the broker.

## 🧭 Using the tool window

| Tab | What you get |
| --- | --- |
| **Overview** | A summary card for the last hour, what needs attention (with Redrive, Open and Peek), watched queues, queues by depth with sparklines, throughput and node memory and disk. |
| **Flow** | The animated broker graph, grouped by name prefix on large brokers. The **···** menu picks a vhost, hides idle nodes or pauses. Click a node or edge for details or a live tap. It polls only while the tab is open. |
| **Connections** · **Channels** (under **More**) | Clients, users, peers, prefetch and rates, with a close-connection action. |
| **Exchanges** · **Queues** | Sortable, filterable tables; open one for a depth and rate chart, consumers, bindings (add one or unbind), arguments, publish, get, redrive, purge and delete. **Add exchange** and **Add queue** sit under the lists. |
| **Topology** | **Routing tree** (exchange → binding → queue) or **Dead-letter chains** that end in DLQs; Enter opens any node. |
| **Admin** · **Cluster** (under **More**) | Panel settings (read-only mode, MCP server), vhosts, users, policies and node info; the cluster view shows nodes, alarms and queues per node. |

**Messages**: *Get messages* uses requeue mode by default, so nothing is removed (messages are marked redelivered). Filter the fetched messages by text or `/regex/` and export them as JSON. *Open in editor* shows a message in a read-only editor tab (kept in memory, never written to disk), and *Compare* opens two of them in the IDE diff viewer.
**Search Everywhere**: press Shift twice and type a queue or exchange name; choosing one opens it in the tool window.
**Redrive**: a DLQ's detail shows why messages died and the latest dead letters; its *Redrive* card detects the source queue (the queue whose `x-dead-letter-routing-key` names it, else the name without the DLQ suffix) and moves messages back in batches, stripping `x-death` if you like.

## 🔀 Broker profiles and .env detection

- **Profiles** (the profile pill in the header) save a URL, user, vhost and read-only flag per broker; passwords go to the IDE Password Safe. Switch from the **Broker profile** picker in the header, and **Pin profile** to stop automatic switching.
- **.env detection** (`autoDetectEnv`, on by default) reads `.env`, `.env.local` and `.env.development` in the open project's root:
  `RABBITMQ_MANAGEMENT_URL`, `RABBITMQ_URL`, `AMQP_URL`, `CLOUDAMQP_URL`, or `RABBITMQ_HOST` / `RABBITMQ_PORT` / `RABBITMQ_USER(NAME)` / `RABBITMQ_PASS(WORD)` / `RABBITMQ_VHOST`.
  AMQP URLs are mapped to the management port (`5672` → `15672`, `amqps`/`5671` → `https` on `15671`). A detected broker shows **Detected from .env** and can be kept with **Save as profile**.
- New profiles whose name or URL looks like production (`prod`, `production`, `prd`, `live`) start **read-only**.

## Amazon SQS

- In the IDE tool window, open **Profiles**, add a profile and choose **Amazon SQS**. Set a region such as `us-east-1` and enter access keys or select a profile from `~/.aws`. Shared profiles support AssumeRole, MFA, the SSO cache and `credential_process`. The IDE Password Safe stores keys entered in the plugin.
- For LocalStack or ElasticMQ, set a custom endpoint. A queue name prefix, such as `orders`, limits discovery.
- SQS supports Standard and FIFO queues, queue creation and deletion, publishing, peek and acknowledged receive, purge, DLQ redrive, watchlists, alerts and depth trends. Flow, Topology, Cluster, Connections, Channels, Admin, exchanges, bindings, live tap, streams and definitions diff are RabbitMQ-only.
- SQS polls every 30 seconds by default. Each poll uses one `ListQueues` call per page and one `GetQueueAttributes` call per queue. Four queues on one page use about 14,400 requests per day at the default interval.
- CloudWatch rates are off by default. Turn them on to see sent and deleted rates and the age of the oldest message. The plugin requests metrics every five minutes, which adds CloudWatch charges. The estimate for 100 queues is about $17 per month. With rates off, the panel shows depth and leaves rates as **—**.
- Peek makes messages visible again immediately and still increments the receive count. For a queue with a redrive policy, the panel shows the limit and requires confirmation before peeking. Acknowledged receive deletes the messages it fetches.
- FIFO publish has fields for `MessageGroupId` and `MessageDeduplicationId`. SQS allows one purge per queue every 60 seconds.
- Redrive starts an SQS move task. Send messages to the source queues or choose a destination, and optionally set a maximum rate. The panel shows progress and lets you cancel the task.

## ⚙️ Configuration

**Settings → Tools → Queue Visualizer** (application level):

| Setting | Default | Meaning |
| --- | --- | --- |
| `url` | `http://localhost:15672` | Management HTTP API of the default broker. |
| `username` · **Password** | `guest` · *(Password Safe)* | Credentials of the default broker. The password field is write-only. |
| `vhost` | *(all)* | Limit totals and lists to one vhost. |
| `queueFilter` | *(none)* | Regex: only queues whose name matches count. |
| `dlqPattern` | `(\.dlq\|\.dead\|[-_.]dlx\|[-_]dlq)$` | Names treated as dead-letter queues (besides queues targeted by a DLX). |
| `pollSeconds` · `flowSeconds` | `5` · `2` | Refresh intervals of the console and the Flow tab. |
| `metric` | `messages` | What the thresholds measure: `messages`, `ready` or `unacked`. |
| `warnAt` · `dangerAt` | `1000` · `10000` | Broker-wide warning and critical levels. |
| `warnOnDlq` · `warnOnStalled` | `true` · `false` | Warn when a DLQ holds messages / when a queue has messages but no consumers. |
| `notifyLevel` · `notifyDlq` · `notifyWatch` | `true` | IDE notifications for critical levels, new dead letters and watched queues. |
| `readOnly` | `false` | Hide and refuse every change (publish, get, purge, delete, redrive, tap). |
| `autoDetectEnv` | `true` | Use the broker from the project's `.env` when no profile is pinned. |
| `mcpAllowWrites` | `false` | Let MCP clients publish, redrive and tap. |
| `mcpPort` | `15691` | Port of the local MCP server (`0` picks a free one). Changes apply immediately. |

## 🤖 MCP for agents

The plugin serves an MCP server (Streamable HTTP, JSON responses) at **`http://127.0.0.1:15691/mcp`** while the IDE runs. Add it to any MCP client, for example:

```sh
claude mcp add --transport http rabbitmq http://127.0.0.1:15691/mcp
```

```json
{ "mcpServers": { "rabbitmq": { "type": "http", "url": "http://127.0.0.1:15691/mcp" } } }
```

| Tool | Access | What it does |
| --- | --- | --- |
| `queue_overview` | read | Status and queue summary for the active broker. |
| `queue_list` | read | Queues and message counts. |
| `queue_get` | read | Details for one queue. |
| `queue_peek` | read | Peek at messages. SQS queues with a redrive policy refuse this call. |
| `queue_publish` | **write** · opt-in | Publish a message to the active broker. |
| `queue_redrive` | **write** · opt-in | Redrive a DLQ. SQS accepts `maxPerSecond` in place of a message count. |
| `rabbitmq_tap` | **write** · opt-in | Temporarily copies messages from an exchange or a queue's bindings and returns what arrived. |

The existing `rabbitmq_*` names still work. `rabbitmq_tap` and `rabbitmq_cluster` work with RabbitMQ profiles.

- **Writes are opt-in**: publish, redrive and tap are refused until `mcpAllowWrites` is on, and always while `readOnly` is on. Refusals come back as readable `isError: true` results.
- **Security**: binds to `127.0.0.1` only. A `Host` other than `127.0.0.1:<port>` / `localhost:<port>`, or a foreign `Origin`, gets 403 (DNS-rebinding protection). Bodies are capped at 1 MiB. **There is no authentication**, so any local process can call it.
- **Port**: `15691` by default, so it can run next to the [Orca plugin](https://github.com/slg1119/orca-rabbitmq-visualizer)'s server on `15690`. If the port is busy the IDE logs it and the panel keeps working; pick another with `mcpPort`.

## 🛡️ Safety

- **Read-only mode** hides every change control, and the Kotlin backend refuses those requests too, so a hidden button is never the only guard.
- **Production-looking profiles** start read-only.
- **Passwords** live in the IDE **Password Safe** (Keychain, KeePass or your configured store). They are never shown in the panel, returned to it, logged or sent over MCP. Passwords found in `.env` stay in memory unless you save the profile.
- **Changes only happen when you act**: auto refresh never calls Get, and every destructive action needs a two-step confirm.

## 🧩 How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/architecture.en.dark.png">
  <img src="assets/diagrams/architecture.en.light.png" alt="The status bar widget and the JCEF tool window talk to the Kotlin backend, which reads RabbitMQ over HTTP and AMQP, keeps passwords in Password Safe and serves agents through the MCP server on 127.0.0.1:15691">
</picture>

The tool window runs the Orca plugin panel (vendored under `ui/src`) in JCEF. A small bridge (`ui/bridge`) gives it the `window.orca` API over `JBCefJSQuery`, and the Kotlin backend answers the same `rmq.*` requests with the same JSON shapes as the Orca worker.

## 🛠️ Development

Requires **JDK 21** and **Node.js 22**.

```sh
./gradlew test buildPlugin      # unit tests + build/distributions/rabbitmq-visualizer-<version>.zip
./gradlew verifyPlugin          # IntelliJ Plugin Verifier against IDEA 2025.2
./gradlew runIde                # sandbox IDE with the plugin (-PjcefDebugPort=9333 for DevTools)
./gradlew runDevServer --args=--fixtures   # the panel in a browser, fictional data
```

Add `--ide` to the fixture DevServer arguments to simulate IDE actions and inspect or clear them at `/ide-calls`.

Open http://127.0.0.1:47700/. Add `--workspace src/dev/resources/demo-workspace` to try `.env` detection; the DevServer keeps its state in `build/devserver`.

```sh
cd ui && npm ci && npx playwright install chromium
node e2e/smoke.mjs                 # end-to-end smoke against the fixture DevServer
node ../scripts/shoot-media.mjs    # re-render assets/ (cover, icon, screenshots) from fictional data
```

`scripts/sync-ui.sh` refreshes the vendored UI from the Orca plugin.

## 🩺 Troubleshooting

<details>
<summary><b>"Authentication failed (401)"</b></summary>

The username or password is wrong. Set the password in **Settings → Tools → Queue Visualizer** or in the panel's **Connection** section, and check the username. RabbitMQ's stock `guest` user can only log in from localhost.
</details>

<details>
<summary><b>403, or Admin shows "Not available for this user"</b></summary>

The user is missing a RabbitMQ tag. Monitoring needs `monitoring` (or `administrator`); the Admin sections need `administrator`, and Policies also accepts `policymaker`.
</details>

<details>
<summary><b>The status bar says "RabbitMQ down"</b></summary>

The Management API did not answer. Hover the widget for the error. Check that the URL points at the management port (`15672`), that `rabbitmq_management` is enabled and that the host is reachable from the IDE.
</details>

<details>
<summary><b>My MCP client sees no tools</b></summary>

Check that the IDE is running and that this answers:

```sh
curl -s http://127.0.0.1:15691/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

If another process holds the port, set `mcpPort` to a free one (the server moves at once) and update the client.
</details>

<details>
<summary><b>.env detection does nothing</b></summary>

Detection reads the root of the open project only, and only while `autoDetectEnv` is on and no profile is pinned. Check that the variable names match the list above, or save a profile by hand.
</details>

## 🗺️ Roadmap

- Native settings form with validation
- Shovel and federation status

Ideas and bug reports are welcome in [issues](https://github.com/slg1119/jetbrains-rabbitmq-visualizer/issues).
Using [Orca](https://github.com/slg1119/orca-rabbitmq-visualizer)? The same visualizer is available as an Orca plugin.

## License

[MIT](LICENSE). Not affiliated with or endorsed by Broadcom (RabbitMQ) or JetBrains.

<div align="right"><a href="#top">↑ back to top</a></div>
