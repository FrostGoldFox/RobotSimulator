# RobotSimulator 작업 요약

## 프로젝트 구조

- `/home/janghyeon/RobotSimulator/` — 실제 프로젝트 위치
  - `RobotMotionGenerator.cs` — 하드코딩된 Pose 시퀀스를 선형 보간해 현재 관절 각도(J1~J6)/툴 상태/진행률을 계산. 1 사이클 = 10.5초.
  - `RobotProtocols.cs` — `/home/janghyeon/CsharpServer/CsharpNetWorkServer/Shared/Protocols.cs`를 복사·확장한 통신 프로토콜. `Shared/Protocols.cs`는 건드리지 않음.
  - `Network.cs` — 이미 연결된 `Socket` 하나를 감싸는 통신 계층. 서버/클라이언트 겸용(양방향).
  - `FactoryProcess.cs` — 공장 프로세스(라인) 하나. `PeriodicTimer`로 100ms 틱마다 `RobotMotionGenerator`를 굴려 ANGLES/PROGRESS를 송신, 지정 반복 횟수만큼 사이클 반복 후 DONE.
  - `Factory.cs` — 프로세스 5개를 동시에 굴리고, STOP(전체/특정)·Ping 타임아웃에 따라 취소를 건다.
  - `Program.cs` — TCP 5050 포트에서 클라이언트(모니터링/제어) 연결을 accept, `Network` + `Factory`를 생성해 가동.

## 통신 프로토콜 (RobotProtocols.cs)

프레임 구조: `[4B headerLength][headerBytes(JSON)][bodyBytes(JSON, header.TotalSize만큼)]`

```csharp
enum RobotMessageType { CmdStart, CmdStop, CmdPause, EvtAngles, EvtProgress, EvtDone, Ping }
```

- `StopPayload { string? ProcessName }` — null이면 전체 정지, 지정하면 해당 프로세스만 정지.
- `AnglesPayload { double[] Angles, bool Tool, double ElapsedSec }` — 매 틱 브로드캐스트.
- `ProgressPayload { double Percent }` — 10% 구간을 새로 넘어설 때만 송신.
- `DonePayload { double ElapsedSec }` — 사이클 종료 알림.
- `EmptyPayload` — Start/Pause/Ping처럼 바디가 필요 없는 메시지용.

`JsonFile`(byte[] Data)로 감싸는 원본 방식 대신, 타입별 DTO를 바디에 직접 직렬화하는 새 envelope로 설계.

## Network.cs 설계

- 송신: `Channel<(RobotMessageType, object)>` 기반 단일 소비자 큐(`SendLoopAsync`)로 직렬화 — 동시 쓰기로 인한 프레임 섞임 방지 (`QueueServer.cs`의 `JsonFileChannel`과 동일한 관례).
- 수신: `ReceiveLoopAsync`가 프레임을 읽어 타입별로 분기(`DispatchAsync`), `OnStart`/`OnStop(string?)`/`OnPause`/`OnPingTimeout`/`OnAngles`/`OnProgress`/`OnDone` 이벤트로 노출.
- **AnglesQueue**: 수신된 ANGLES는 이벤트 발행과 별도로 `Channel<AnglesPayload>`(Wait 모드, capacity 100)에도 쌓여서, 별도 소비자가 `network.AnglesQueue`로 드레인 가능.
- **Ping 하트비트**: 양쪽 모두 `PeriodicTimer(1초)`로 서로에게 Ping 송신(`PingSendLoopAsync`) + 워치독(`PingWatchdogAsync`)이 1초마다 확인, 5회 연속 미수신 시 `OnPingTimeout`만 발행 (실제 종료 처리는 호출자 책임).

## Factory 도메인

- 프로세스 5개, 이름으로 식별: `Process-1`(5회), `Process-2`(5회), `Process-3`(5회), `Process-4`(7회), `Process-5`(7회). 1회 = RobotMotionGenerator 풀 사이클(10.5초).
- STOP = 즉시 중단(진행 중 사이클 미완료 폐기), 전체 정지/특정 프로세스 정지 모두 지원.
- `OnPingTimeout` 발생 시 연결 상대를 로봇 이탈로 간주하고 전체 정지.

## 발견하고 고친 버그

**증상**: Ping 워치독이 5초 만에 타임아웃을 정확히 감지하고 `Factory`가 전체 정지까지는 잘 됐지만, 이후 `Network.DisposeAsync()`가 끝나지 않고 무한정 멈춰 있었음 (상대가 소켓을 닫을 때까지 서버 전체가 종료되지 않음).

**원인**: `RobotProtocols.SendAll`/`RecvExact`가 `Socket.SendAsync`/`ReceiveAsync`에 `CancellationToken`을 전달하지 않음 — `DisposeAsync`의 `cts.Cancel()`을 호출해도 이미 블로킹된 `ReceiveAsync` 호출이 취소되지 않고, 상대가 뭔가 보내거나 연결을 끊을 때까지 무기한 대기.

**수정**: `SendAll`/`RecvExact`/`SendMessageAsync`/`RecvMessageAsync`가 전부 `CancellationToken ct = default`를 받아 실제 소켓 I/O에 전달하도록 변경. `Network.cs`의 송수신 루프가 자기 `ct`를 그대로 넘기게 함.

**재검증**: 조용히 아무것도 안 보내는 테스트 클라이언트로 재현 → 수정 전엔 클라이언트가 소켓을 닫는 15초 시점까지 서버가 안 끝남 → 수정 후엔 워치독이 걸리는 ~5초 시점에 서버가 스스로 소켓을 닫고 정상 종료(클라이언트 로그에 `t=5.1s 드레인 루프 종료 (서버가 연결을 닫음)`로 확인).

## 검증한 시나리오

| 시나리오 | 결과 |
|---|---|
| ANGLES/PROGRESS/DONE 송수신 + AnglesQueue 적재 | 정상 (이벤트/큐 카운트 354개로 일치) |
| 특정 프로세스(Process-1) 정지 | 정상 (해당 프로세스만 즉시 종료, 나머지 계속 진행) |
| 전체 정지 | 정상 (남은 프로세스 전부 종료, Factory 반환) |
| Ping 5회 연속 미수신 → OnPingTimeout | 정상 (~5초 내 전체 정지 트리거) |
| 워치독 발동 후 실제 연결 종료(DisposeAsync) | 버그 발견 → 수정 → 재검증 통과 |

## 테스트에 쓴 스크래치 프로젝트 (프로덕션 코드 아님)

- `RobotTestClient` — 서버에 접속해 텔레메트리 수신, Ping, 타겟 정지/전체 정지를 실제로 전송해보는 클라이언트.
- `PingTimeoutTest` — 연결만 하고 아무것도 안 보내는(Ping 없음) 클라이언트로 워치독/타임아웃 경로를 검증.

## 아직 안 한 것 / 남은 결정 사항

- 동시 접속 클라이언트가 여러 개일 수 있는지 (현재는 1개만 accept, 브로드캐스트 미지원).
- `CmdStart`/`CmdPause` 수신 시 실제 동작(Factory가 지금은 로그만 남기지 않고 아무 처리도 안 함 — Program.cs가 Factory 생성 즉시 `RunAsync()`를 호출해 자동 가동되므로 `CmdStart`는 현재 의미가 없음. 필요하면 "가동 대기 → Start 수신 시 시작" 흐름으로 바꿔야 함).
- `CmdPause` 이벤트는 있지만 `FactoryProcess`/`Factory`에 실제 일시정지 로직 없음 (현재 미구현).
