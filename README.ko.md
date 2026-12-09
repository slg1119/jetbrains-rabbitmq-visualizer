<a id="top"></a>

<div align="center">

[English](README.md) | **한국어**

<img src="assets/cover.png" alt="Queue Visualizer: JetBrains IDE 툴 윈도우의 라이브 플로우와 데모 브로커의 상태 표시줄 위젯" width="100%">

<h1><img src="assets/icon.png" alt="" width="40" align="center">&nbsp;Queue Visualizer: RabbitMQ &amp; SQS</h1>

<p><b>IDE에서 RabbitMQ와 Amazon SQS를 바로 관리합니다.</b><br>
실시간 상태 표시줄 위젯, 툴 윈도우 관리 콘솔, 움직이는 메시지 플로우, DLQ 재처리, 그리고 에이전트를 위한 MCP 서버까지.</p>

<p>
<a href="https://plugins.jetbrains.com/plugin/37126"><img alt="JetBrains Marketplace" src="https://img.shields.io/jetbrains/plugin/v/37126?style=flat-square&color=ff6a5a&label=marketplace&logo=jetbrains&logoColor=white"></a>
<a href="https://github.com/slg1119/jetbrains-rabbitmq-visualizer/releases/latest"><img alt="latest release" src="https://img.shields.io/github/v/release/slg1119/jetbrains-rabbitmq-visualizer?style=flat-square&color=ff6a5a&label=version"></a>
<img alt="IntelliJ Platform 2025.2 이상" src="https://img.shields.io/badge/IntelliJ%20Platform-%E2%89%A5%202025.2-9b6bff?style=flat-square">
<img alt="Kotlin 2.2" src="https://img.shields.io/badge/Kotlin-2.2-b07cf6?style=flat-square">
<img alt="MCP ready" src="https://img.shields.io/badge/MCP-ready-ff4f7b?style=flat-square">
<img alt="테스트 326개 통과" src="https://img.shields.io/badge/tests-326%20passing-5fad65?style=flat-square">
<img alt="license MIT" src="https://img.shields.io/badge/license-MIT-3574f0?style=flat-square">
</p>

<p>
<a href="#-빠른-시작">빠른 시작</a> ·
<a href="#-기능">기능</a> ·
<a href="#-스크린샷">스크린샷</a> ·
<a href="#%EF%B8%8F-설정">설정</a> ·
<a href="#-에이전트용-mcp">MCP</a> ·
<a href="#-문제-해결">FAQ</a>
</p>

</div>

---

## 왜 만들었나

코드에 빠져 있는 사이 큐는 쌓이고, RabbitMQ Management UI는 잊힌 브라우저 탭 어딘가에 있습니다.
Queue Visualizer는 브로커를 코드 바로 옆으로 가져옵니다. DLQ가 차면 노랗게 바뀌는 상태 표시줄 위젯,
그리고 큐를 살피고, 메시지 흐름을 보고, 테스트 메시지를 발행하고, 데드 레터를 읽어 원래 큐로 돌려보내는 툴 윈도우.
코딩 에이전트도 로컬 MCP 서버로 같은 화면을 봅니다. 쓰기는 직접 허용하기 전까지 꺼져 있습니다.

**IntelliJ IDEA, PyCharm, WebStorm, GoLand, Rider, PhpStorm, RubyMine, CLion, DataGrip, Android Studio** 등 IntelliJ Platform 2025.2 이상의 모든 IDE에서 동작합니다.

## ✨ 기능

<table>
<tr>
<td width="33%" valign="top"><b>📟 상태 표시줄 위젯</b><br>모든 프로젝트 창에 메시지 수, 유입/유출 속도, 데드 레터를 상세 툴팁과 함께 보여 줍니다. 누르면 툴 윈도우가 열립니다.</td>
<td width="33%" valign="top"><b>🧭 관리 콘솔</b><br>Overview, Flow, Connections, Channels, Exchanges, Queues, Topology, Admin 탭. 정렬되는 표와 상세 화면. IDE를 떠나지 않고 익스체인지와 바인딩을 만들고 지웁니다.</td>
<td width="33%" valign="top"><b>🌊 라이브 플로우</b><br>프로듀서 → 익스체인지 → 큐 → 컨슈머를 잇는 움직이는 지도. 메시지 속도, 데드 레터 경로, 큐 적체를 한눈에.</td>
</tr>
<tr>
<td valign="top"><b>✉️ 발행 · 조회 · 비우기</b><br>헤더·속성·저장된 템플릿으로 발행하고, JSON을 보기 좋게 펼쳐 조회하고, 메시지를 에디터 탭으로 열거나 두 개를 diff로 비교하고, 2단계 확인으로 비우거나 삭제합니다.</td>
<td valign="top"><b>♻️ DLQ 재처리</b><br>DLQ의 원본 큐를 찾아 메시지를 되돌립니다. <code>x-death</code> 헤더 제거도 선택할 수 있습니다.</td>
<td valign="top"><b>📡 라이브 탭</b><br>큐, 익스체인지, 플로우 간선을 지나는 메시지를 소비하지 않고 도착하는 대로 지켜봅니다.</td>
</tr>
<tr>
<td valign="top"><b>📌 관심 큐 &amp; 알림</b><br>큐마다 임계값을 따로 두고 고정. 위험 수준, 새 데드 레터, 관심 큐 변화를 IDE 알림으로 받습니다.</td>
<td valign="top"><b>📈 추세</b><br>적체량과 속도를 5분·1시간·24시간 스파크라인으로. IDE를 재시작해도 유지됩니다. 큐 상세에는 in/out 속도 차트가 있습니다.</td>
<td valign="top"><b>🕸️ 토폴로지 &amp; DLX 체인</b><br>익스체인지에서 큐까지의 라우팅 트리와 DLQ로 끝나는 데드 레터 체인. 순환과 버려지는 레터도 표시합니다.</td>
</tr>
<tr>
<td valign="top"><b>🔀 프로필 &amp; .env 감지</b><br>로컬·스테이징·운영 브로커를 오가거나, 열린 프로젝트의 <code>.env</code>에서 <code>RABBITMQ_URL</code>을 가져옵니다.</td>
<td valign="top"><b>🤖 MCP 서버</b><br>RabbitMQ와 SQS의 큐 도구를 제공합니다. <code>127.0.0.1</code>에서만 열립니다.</td>
<td valign="top"><b>🎨 네이티브처럼</b><br>IDE 테마를 그대로 따르고, 오른쪽 툴 윈도우에 자리 잡고, Search Everywhere에서 큐와 익스체인지를 찾고, 비밀번호는 IDE Password Safe에 둡니다.</td>
</tr>
<tr>
<td valign="top" colspan="3"><b>🛡️ 읽기 전용 안전장치</b>: 스위치 하나로 모든 변경을 숨기고 거부합니다. 운영 환경처럼 보이는 프로필은 읽기 전용으로 시작하고, 버튼에 닿더라도 백엔드가 쓰기를 거부합니다.</td>
</tr>
</table>

## 📸 스크린샷

<table>
<tr>
<td colspan="2"><img src="assets/screenshots/01-ide.png" alt="요약 카드와 확인이 필요한 항목이 보이는 RabbitMQ 툴 윈도우와 상태 표시줄 위젯"><p align="center"><sub><b>툴 윈도우와 상태 표시줄 위젯</b></sub></p></td>
</tr>
<tr>
<td width="50%"><img src="assets/screenshots/02-flow.png" alt="접두사로 묶인 라이브 플로우, 처리량 차트, 상태 표시줄 툴팁"><p align="center"><sub><b>라이브 플로우와 추세</b></sub></p></td>
<td width="50%"><img src="assets/screenshots/03-dlq.png" alt="재처리 카드, 죽은 이유, 최근 데드 레터가 보이는 DLQ와 조회한 JSON 메시지"><p align="center"><sub><b>데드 레터 읽고 되돌리기</b></sub></p></td>
</tr>
<tr>
<td><img src="assets/screenshots/04-topology.png" alt="데드 레터 체인과 큐 목록"><p align="center"><sub><b>토폴로지와 데드 레터 체인</b></sub></p></td>
<td><img src="assets/screenshots/05-mcp.png" alt="MCP 도구 목록과 적체된 큐를 다루는 에이전트 대화"><p align="center"><sub><b>에이전트용 MCP 도구</b></sub></p></td>
</tr>
<tr>
<td colspan="2"><img src="assets/screenshots/06-sqs.png" alt="SQS 큐 개요와 DLQ 이동 작업"><p align="center"><sub><b>Amazon SQS</b></sub></p></td>
</tr>
</table>

<sub>모든 스크린샷은 가상의 데모 브로커(<code>src/dev/resources/devfixtures</code>)를 <code>scripts/shoot-media.mjs</code>로 렌더링한 것입니다.</sub>

## 🚀 빠른 시작

1. **설치**: **Settings → Plugins → Marketplace**에서 **Queue Visualizer: RabbitMQ & SQS**를 검색합니다. ([JetBrains Marketplace 페이지](https://plugins.jetbrains.com/plugin/37126))
   또는 [최신 릴리즈](https://github.com/slg1119/jetbrains-rabbitmq-visualizer/releases/latest)에서 `rabbitmq-visualizer-<version>.zip`을 받아
   **Settings → Plugins → ⚙ → Install Plugin from Disk…** 로 설치합니다.
2. IDE가 요청하면 재시작합니다.
3. **브로커가 없다면** 로컬에 띄웁니다:
   ```sh
   docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:4-management
   ```
4. **패널 열기**: 오른쪽의 **Queue Visualizer** 툴 윈도우를 누르거나, 상태 표시줄 위젯을 누르거나, **Tools → Queue Visualizer: Toggle panel**을 실행합니다(**Queue Visualizer: Refresh now**는 즉시 다시 가져옵니다).
   기본값으로 `http://localhost:15672`에 `guest`로 연결합니다.
5. **다른 브로커라면** **Settings → Tools → Queue Visualizer**에서 `url`, `username`, **Password**를 넣거나, 패널의 **Profiles**에 프로필을 추가하거나, 프로젝트 `.env`에 `RABBITMQ_URL`을 둡니다.

> [!TIP]
> AMQP 포트(`5672`)가 아니라 **관리** 포트(`15672`)를 가리키세요. 플러그인은 Management HTTP API로 통신하므로 브로커에 `rabbitmq_management` 플러그인이 켜져 있어야 합니다.

## 🧭 툴 윈도우 사용법

| 탭 | 내용 |
| --- | --- |
| **Overview** | 지난 1시간 요약 카드, 확인이 필요한 항목(Redrive·Open·Peek), 관심 큐, 깊이순 큐와 스파크라인, 처리량, 노드 메모리·디스크. |
| **Flow** | 움직이는 브로커 그래프. 큰 브로커에서는 이름 접두사로 묶습니다. **···** 메뉴에서 vhost 선택, 유휴 노드 숨기기, 일시정지. 노드나 간선을 눌러 상세 보기나 라이브 탭. 탭이 열려 있을 때만 가져옵니다. |
| **Connections** · **Channels** (**More** 안) | 클라이언트, 사용자, 피어, prefetch, 속도. 연결 끊기 동작 포함. |
| **Exchanges** · **Queues** | 정렬·필터 되는 표. 하나를 열면 깊이·속도 차트, 컨슈머, 바인딩(추가·해제), 인자, 발행, 조회, 재처리, 비우기, 삭제. 목록 아래에 **Add exchange**와 **Add queue**가 있습니다. |
| **Topology** | **Routing tree**(익스체인지 → 바인딩 → 큐) 또는 DLQ로 끝나는 **Dead-letter chains**. Enter로 어떤 노드든 엽니다. |
| **Admin** · **Cluster** (**More** 안) | 패널 설정(읽기 전용 모드, MCP 서버), vhost, 사용자, 정책, 노드 정보. 클러스터 화면은 노드, 알람, 노드별 큐. |

**메시지**: *Get messages*는 기본이 requeue 모드라 아무것도 지워지지 않습니다(재전달 표시는 붙습니다). 가져온 메시지를 텍스트나 `/정규식/`으로 거르고 JSON으로 내보낼 수 있습니다. *Open in editor*는 메시지를 읽기 전용 에디터 탭으로 열고(메모리에만 두고 디스크에 쓰지 않습니다), *Compare*는 두 메시지를 IDE diff 창으로 엽니다.
**Search Everywhere**: Shift를 두 번 누르고 큐나 익스체인지 이름을 입력합니다. 고르면 툴 윈도우에서 열립니다.
**재처리**: DLQ 상세는 메시지가 죽은 이유와 최근 dead letter를 보여 주고, *Redrive* 카드는 원본 큐(`x-dead-letter-routing-key`가 이 DLQ를 가리키는 큐, 없으면 DLQ 접미사를 뗀 이름)를 찾아 메시지를 묶음으로 되돌리고, 원하면 `x-death`를 지웁니다.

## 🔀 브로커 프로필과 .env 감지

- **프로필**(헤더의 프로필 버튼)은 브로커별 URL, 사용자, vhost, 읽기 전용 여부를 저장합니다. 비밀번호는 IDE Password Safe로 갑니다. 헤더의 **Broker profile**에서 전환하고, **Pin profile**로 자동 전환을 막습니다.
- **.env 감지**(`autoDetectEnv`, 기본 켜짐)는 열린 프로젝트 루트의 `.env`, `.env.local`, `.env.development`에서 다음을 읽습니다:
  `RABBITMQ_MANAGEMENT_URL`, `RABBITMQ_URL`, `AMQP_URL`, `CLOUDAMQP_URL`, 또는 `RABBITMQ_HOST` / `RABBITMQ_PORT` / `RABBITMQ_USER(NAME)` / `RABBITMQ_PASS(WORD)` / `RABBITMQ_VHOST`.
  AMQP URL은 관리 포트로 바꿉니다(`5672` → `15672`, `amqps`/`5671` → `https` `15671`). 감지된 브로커에는 **Detected from .env**가 붙고 **Save as profile**로 저장할 수 있습니다.
- 이름이나 URL이 운영 환경처럼 보이는(`prod`, `production`, `prd`, `live`) 새 프로필은 **읽기 전용**으로 시작합니다.

## Amazon SQS

- IDE 툴 윈도우의 **Profiles**에서 프로필을 추가하고 **Amazon SQS**를 선택합니다. `us-east-1` 같은 리전을 지정하고 액세스 키를 입력하거나 `~/.aws` 프로필을 선택합니다. 공유 프로필은 AssumeRole, MFA, SSO 캐시, `credential_process`를 지원합니다. 플러그인에 입력한 키는 IDE Password Safe에 저장합니다.
- LocalStack이나 ElasticMQ에 연결하려면 사용자 지정 엔드포인트를 설정합니다. `orders`처럼 큐 이름 접두사를 입력하면 조회 범위를 줄일 수 있습니다.
- SQS는 Standard와 FIFO 큐, 큐 생성과 삭제, 발행, 살펴보기, 수신 후 삭제, 비우기, DLQ 재처리, 관심 큐, 알림, 적체 추이를 지원합니다. 플로우, 토폴로지, 클러스터, 연결, 채널, 관리, 익스체인지, 바인딩, 라이브 탭, 스트림, 정의 비교는 RabbitMQ 전용입니다.
- SQS는 기본 30초마다 조회합니다. 한 번 조회할 때 페이지마다 `ListQueues`를 한 번, 큐마다 `GetQueueAttributes`를 한 번 호출합니다. 큐 4개가 한 페이지에 있으면 기본 주기에서 하루 약 14,400건입니다.
- CloudWatch 지표는 기본으로 꺼져 있습니다. 켜면 발행과 삭제 속도, 가장 오래된 메시지의 경과 시간을 볼 수 있습니다. 5분마다 지표를 조회하므로 CloudWatch 비용이 추가됩니다. 큐 100개 기준 월 약 17달러입니다. 꺼져 있으면 적체량을 표시하고 속도는 **—**로 표시합니다.
- 메시지를 살펴보면 바로 다시 받을 수 있고 수신 횟수도 올라갑니다. 재처리 정책이 있는 큐는 패널에서 제한 횟수를 보여 주고 확인을 받습니다. 수신 후 삭제 모드에서는 가져온 메시지를 삭제합니다.
- FIFO 발행 시 `MessageGroupId`와 `MessageDeduplicationId`를 입력할 수 있습니다. SQS는 큐마다 60초에 한 번 비울 수 있습니다.
- DLQ 재처리는 SQS 이동 작업을 시작합니다. 원본 큐나 지정한 큐로 보낼 수 있고 최대 전송 속도도 지정할 수 있습니다. 패널에서 진행 상황을 확인하거나 작업을 취소할 수 있습니다.

## ⚙️ 설정

**Settings → Tools → Queue Visualizer** (애플리케이션 단위):

| 설정 | 기본값 | 의미 |
| --- | --- | --- |
| `url` | `http://localhost:15672` | 기본 브로커의 Management HTTP API. |
| `username` · **Password** | `guest` · *(Password Safe)* | 기본 브로커 자격 증명. 비밀번호 칸은 쓰기 전용입니다. |
| `vhost` | *(전체)* | 합계와 목록을 한 vhost로 제한. |
| `queueFilter` | *(없음)* | 정규식. 이름이 맞는 큐만 집계. |
| `dlqPattern` | `(\.dlq\|\.dead\|[-_.]dlx\|[-_]dlq)$` | DLQ로 볼 이름(DLX가 가리키는 큐는 따로 포함). |
| `pollSeconds` · `flowSeconds` | `5` · `2` | 콘솔과 Flow 탭의 갱신 주기. |
| `metric` | `messages` | 임계값 기준: `messages`, `ready`, `unacked`. |
| `warnAt` · `dangerAt` | `1000` · `10000` | 브로커 전체 경고·위험 수준. |
| `warnOnDlq` · `warnOnStalled` | `true` · `false` | DLQ에 메시지가 있을 때 / 메시지는 있는데 컨슈머가 없을 때 경고. |
| `notifyLevel` · `notifyDlq` · `notifyWatch` | `true` | 위험 수준, 새 데드 레터, 관심 큐 IDE 알림. |
| `readOnly` | `false` | 모든 변경(발행, 조회, 비우기, 삭제, 재처리, 탭)을 숨기고 거부. |
| `autoDetectEnv` | `true` | 고정된 프로필이 없으면 프로젝트 `.env`의 브로커 사용. |
| `mcpAllowWrites` | `false` | MCP 클라이언트의 발행·재처리·탭 허용. |
| `mcpPort` | `15691` | 로컬 MCP 서버 포트(`0`이면 빈 포트). 바꾸면 바로 적용됩니다. |

## 🤖 에이전트용 MCP

IDE가 실행 중인 동안 플러그인이 **`http://127.0.0.1:15691/mcp`** 에서 MCP 서버(Streamable HTTP, JSON 응답)를 엽니다. 어떤 MCP 클라이언트든 추가하면 됩니다. 예:

```sh
claude mcp add --transport http rabbitmq http://127.0.0.1:15691/mcp
```

```json
{ "mcpServers": { "rabbitmq": { "type": "http", "url": "http://127.0.0.1:15691/mcp" } } }
```

| 도구 | 권한 | 하는 일 |
| --- | --- | --- |
| `queue_overview` | 읽기 | 활성 브로커 상태와 큐 요약. |
| `queue_list` | 읽기 | 큐와 메시지 개수. |
| `queue_get` | 읽기 | 큐 하나의 상세. |
| `queue_peek` | 읽기 | 메시지 살펴보기. 재처리 정책이 있는 SQS 큐에서는 거부됩니다. |
| `queue_publish` | **쓰기** · 허용 필요 | 활성 브로커에 메시지 발행. |
| `queue_redrive` | **쓰기** · 허용 필요 | DLQ 재처리. SQS는 메시지 개수 대신 `maxPerSecond`를 받습니다. |
| `rabbitmq_tap` | **쓰기** · 허용 필요 | 익스체인지나 큐 바인딩의 메시지를 잠시 복사해 도착한 것을 돌려줍니다. |

기존 `rabbitmq_*` 이름도 계속 사용할 수 있습니다. `rabbitmq_tap`과 `rabbitmq_cluster`는 RabbitMQ 프로필에서 동작합니다.

- **쓰기는 직접 허용**: `mcpAllowWrites`를 켜기 전까지 발행·재처리·탭은 거부되고, `readOnly`가 켜져 있으면 항상 거부됩니다. 거부는 읽을 수 있는 `isError: true` 결과로 돌아옵니다.
- **보안**: `127.0.0.1`에만 바인딩합니다. `Host`가 `127.0.0.1:<port>` / `localhost:<port>`가 아니거나 다른 `Origin`이면 403(DNS 리바인딩 방지). 요청 본문은 1 MiB까지. **인증은 없으므로** 이 컴퓨터의 다른 로컬 프로세스도 호출할 수 있습니다.
- **포트**: 기본 `15691`이라 `15690`을 쓰는 [Orca 플러그인](https://github.com/slg1119/orca-rabbitmq-visualizer) 서버와 함께 돌릴 수 있습니다. 포트가 사용 중이면 IDE 로그에 남기고 패널은 계속 동작합니다. `mcpPort`로 다른 포트를 고르세요.

## 🛡️ 안전

- **읽기 전용 모드**는 모든 변경 컨트롤을 숨기고, Kotlin 백엔드도 그 요청을 거부합니다. 숨긴 버튼만이 유일한 방어선이 되는 일은 없습니다.
- **운영 환경처럼 보이는 프로필**은 읽기 전용으로 시작합니다.
- **비밀번호**는 IDE **Password Safe**(Keychain, KeePass 또는 설정한 저장소)에 있습니다. 패널에 표시되거나, 패널로 돌려보내지거나, 로그에 남거나, MCP로 나가지 않습니다. `.env`에서 찾은 비밀번호는 프로필로 저장하기 전까지 메모리에만 있습니다.
- **직접 하기 전엔 바뀌지 않습니다**: 자동 갱신은 Get을 호출하지 않고, 파괴적인 동작은 모두 2단계 확인을 거칩니다.

## 🧩 동작 방식

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/architecture.ko.dark.png">
  <img src="assets/diagrams/architecture.ko.light.png" alt="상태 표시줄 위젯과 JCEF 툴 윈도우가 Kotlin 백엔드와 통신하고, 백엔드는 HTTP와 AMQP로 RabbitMQ를 읽으며 비밀번호를 Password Safe에 두고 127.0.0.1:15691 MCP 서버로 에이전트에 답합니다">
</picture>

툴 윈도우는 Orca 플러그인의 패널 UI(`ui/src`)를 JCEF로 띄웁니다. 작은 브리지(`ui/bridge`)가 `JBCefJSQuery` 위에 `window.orca` API를 제공하고, Kotlin 백엔드는 Orca 워커와 같은 `rmq.*` 요청에 같은 JSON 형태로 답합니다.

## 🛠️ 개발

**JDK 21**과 **Node.js 22**가 필요합니다.

```sh
./gradlew test buildPlugin      # 단위 테스트 + build/distributions/rabbitmq-visualizer-<version>.zip
./gradlew verifyPlugin          # IDEA 2025.2 대상 IntelliJ Plugin Verifier
./gradlew runIde                # 플러그인이 든 샌드박스 IDE (-PjcefDebugPort=9333 이면 DevTools)
./gradlew runDevServer --args=--fixtures   # 브라우저에서 패널 실행, 가상 데이터
```

fixture DevServer 인자에 `--ide`를 추가하면 IDE 동작을 모의 실행하고 `/ide-calls`에서 호출을 조회하거나 삭제할 수 있습니다.

http://127.0.0.1:47700/ 을 엽니다. `.env` 감지를 보려면 `--workspace src/dev/resources/demo-workspace`를 붙이세요. DevServer 상태는 `build/devserver`에 남습니다.

```sh
cd ui && npm ci && npx playwright install chromium
node e2e/smoke.mjs                 # fixture DevServer 대상 e2e 스모크
node ../scripts/shoot-media.mjs    # 가상 데이터로 assets/(표지, 아이콘, 스크린샷) 다시 렌더링
```

`scripts/sync-ui.sh`로 Orca 플러그인의 UI를 다시 가져옵니다.

## 🩺 문제 해결

<details>
<summary><b>"Authentication failed (401)"</b></summary>

사용자 이름이나 비밀번호가 틀렸습니다. **Settings → Tools → Queue Visualizer** 또는 패널의 **Connection**에서 비밀번호를 넣고 사용자 이름을 확인하세요. RabbitMQ 기본 `guest` 사용자는 localhost에서만 로그인됩니다.
</details>

<details>
<summary><b>403, 또는 Admin에 "Not available for this user"</b></summary>

사용자에게 RabbitMQ 태그가 없습니다. 모니터링에는 `monitoring`(또는 `administrator`), Admin 섹션에는 `administrator`가 필요하고, Policies는 `policymaker`도 됩니다.
</details>

<details>
<summary><b>상태 표시줄에 "RabbitMQ down"</b></summary>

Management API가 응답하지 않았습니다. 위젯에 마우스를 올리면 오류가 보입니다. URL이 관리 포트(`15672`)인지, `rabbitmq_management`가 켜져 있는지, IDE에서 호스트에 닿는지 확인하세요.
</details>

<details>
<summary><b>MCP 클라이언트에 도구가 안 보여요</b></summary>

IDE가 실행 중인지, 아래 명령이 응답하는지 확인하세요:

```sh
curl -s http://127.0.0.1:15691/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

다른 프로세스가 포트를 쓰고 있다면 `mcpPort`를 빈 포트로 바꾸고(서버가 바로 옮겨 갑니다) 클라이언트 설정도 고치세요.
</details>

<details>
<summary><b>.env 감지가 안 돼요</b></summary>

감지는 열린 프로젝트의 루트만 읽고, `autoDetectEnv`가 켜져 있고 고정된 프로필이 없을 때만 동작합니다. 변수 이름이 위 목록과 맞는지 확인하거나 프로필을 직접 저장하세요.
</details>

## 🗺️ 로드맵

- 검증이 붙은 네이티브 설정 화면
- Shovel·Federation 상태

아이디어와 버그 제보는 [issues](https://github.com/slg1119/jetbrains-rabbitmq-visualizer/issues)로 환영합니다.
[Orca](https://github.com/slg1119/orca-rabbitmq-visualizer)를 쓰신다면 같은 비주얼라이저를 Orca 플러그인으로도 쓸 수 있습니다.

## 라이선스

[MIT](LICENSE). Broadcom(RabbitMQ)이나 JetBrains와 제휴하거나 보증받은 프로젝트가 아닙니다.

<div align="right"><a href="#top">↑ 맨 위로</a></div>
