# JetBrains용 RabbitMQ Visualizer

IDE를 떠나지 않고 RabbitMQ 상태를 확인하고 관리할 수 있습니다. MIT 라이선스의 Orca RabbitMQ Visualizer(웹뷰 v1.2.0)를 Kotlin/JetBrains로 포팅한 플러그인입니다.

[English](README.md)

## 주요 기능

- 큐 메시지 수, 처리율, 컨슈머 수, 추세, 관심 큐 및 경고 임계값을 한눈에 확인합니다.
- 상태 표시줄 알림, 연결, 채널, 익스체인지, 큐, 토폴로지 및 실시간 메시지 흐름을 제공합니다.
- 메시지 조회, 검색, 발행, 템플릿, 이력, 데드레터 재전송 및 원본 큐를 소비하지 않는 라이브 탭을 지원합니다.
- 브로커 프로필, 프로젝트 환경 변수 자동 감지, 읽기 전용 모드, IDE 테마 연동을 지원합니다.

## 설치 및 연결

GitHub Releases에서 플러그인 ZIP을 다운로드합니다. JetBrains IDE(2025.2 이상)의 **Settings → Plugins → 톱니바퀴 → Install Plugin from Disk**에서 ZIP을 선택하고 필요한 경우 IDE를 재시작합니다. Marketplace 배포는 추후 예정입니다.

RabbitMQ Management 플러그인을 활성화하고 **Settings → Tools → RabbitMQ Visualizer**에서 Management HTTP URL(로컬 개발 환경은 `http://localhost:15672`), 사용자 이름, 비밀번호, 가상 호스트를 입력합니다. IDE 오른쪽의 **RabbitMQ** 도구 창을 열면 됩니다. 설정에서 갱신 주기, 임계값, 읽기 전용 모드를 변경할 수 있습니다. 브로커 프로필 전환과 프로젝트 `.env`의 Management URL, AMQP URL 및 호스트/사용자 변수 감지를 지원합니다. 설치된 IDE에서는 Password Safe에 자격 증명을 저장합니다.

변경하면 안 되는 브로커는 읽기 전용 모드를 사용하세요. 메시지 조회는 전달 상태에 영향을 줄 수 있으며 발행, 삭제, 비우기, 재전송은 브로커 데이터를 변경합니다. 실험은 개발용 브로커에서 진행하세요.

## MCP

선택적으로 활성화하는 로컬 MCP 서버는 호환 클라이언트에 `127.0.0.1:15691`의 RabbitMQ 도구를 제공합니다. 포트는 `mcpPort` 설정으로 바꿀 수 있고(15690은 Orca 플러그인용), 쓰기는 `mcpAllowWrites`로 허용하며 쓰기 권한은 기본적으로 비활성화되어 있습니다. 신뢰할 수 있는 로컬 클라이언트만 연결하세요.

## 개발

JDK 21 및 Node.js 22가 필요합니다.

```sh
./gradlew test buildPlugin
./gradlew verifyPlugin
./gradlew runIde
./gradlew runDevServer --args="--fixtures --port 47706"
```

http://127.0.0.1:47706/에서 가상의 브로커 데이터를 확인할 수 있습니다. 프로젝트 환경 감지를 확인하려면 DevServer 인자에 `--workspace src/dev/resources/demo-workspace`를 추가합니다. DevServer는 `build/devserver`에 설정과 저장 데이터를 보관합니다.

```sh
cd ui
npm ci
npx playwright install chromium
node e2e/smoke.mjs
```

스모크 테스트는 47706 포트에 실행 중인 가상 데이터 서버를 사용합니다. 웹뷰 소스를 갱신하려면 `scripts/sync-ui.sh`를 사용합니다(인자는 스크립트 참고).

라이선스: MIT.
