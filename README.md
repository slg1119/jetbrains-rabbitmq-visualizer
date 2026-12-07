# RabbitMQ Visualizer for JetBrains

Monitor RabbitMQ without leaving your IDE. This is the Kotlin/JetBrains port of the MIT-licensed Orca RabbitMQ Visualizer (webview v1.2.0).

[한국어](README.ko.md)

## Features

- Overview with queue depth, rates, consumer counts, history, watched queues and warning thresholds.
- Status bar alerts, connections, channels, exchanges, queues, topology, and animated live message flow.
- Message inspection, filtering, publishing, templates, history and dead-letter redrive; live taps copy messages without consuming the original queue.
- Broker profiles, project environment detection, read-only mode, and IDE theme integration.

## Install and connect

Download the plugin ZIP from GitHub Releases. In a supported JetBrains IDE (2025.2 or later), open **Settings → Plugins → gear menu → Install Plugin from Disk**, select the ZIP and restart if prompted. Marketplace distribution is planned for later.

Enable RabbitMQ's management plugin and open **Settings → Tools → RabbitMQ Visualizer**. Enter the Management HTTP URL (for local development, `http://localhost:15672`), username, password and optional virtual host. Open the **RabbitMQ** tool window on the right. Configure polling, thresholds and read-only mode in settings. Profiles let you switch brokers; project `.env` detection supports RabbitMQ management URLs, AMQP URLs and host/user variables. Credentials in the installed IDE are stored through Password Safe.

Use read-only mode for brokers that should not be modified. Inspecting messages can affect delivery state; purge, delete, redrive and publish operations affect broker data. Use a development broker for experiments.

## MCP

The optional local MCP server exposes RabbitMQ tools to compatible clients at `127.0.0.1:15691`. Change the port with the `mcpPort` setting (15690 is left to the Orca plugin) and allow writes with `mcpAllowWrites`; writes are disabled by default. Keep the server local and only connect trusted clients.

## Development

Requires JDK 21 and Node.js 22.

```sh
./gradlew test buildPlugin
./gradlew verifyPlugin
./gradlew runIde
./gradlew runDevServer --args="--fixtures --port 47706"
```

Open http://127.0.0.1:47706/ for fictional broker data. To demonstrate workspace detection, append `--workspace src/dev/resources/demo-workspace` to the DevServer arguments. The fixture server persists its settings/storage under `build/devserver`. Use a fresh development directory for isolated tests.

```sh
cd ui
npm ci
npx playwright install chromium
node e2e/smoke.mjs
```

The smoke script expects the fixture server running on port 47706. To refresh vendored UI sources, use `scripts/sync-ui.sh` (see script for arguments).

License: MIT.
