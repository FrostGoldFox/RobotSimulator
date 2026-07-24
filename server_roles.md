# 스마트 팩토리 실시간 공정 모니터링 시스템 - 서버 역할 정의

## 전체 구조 개요

```
[로봇 50대 (스레드 시뮬레이션)]
   ├─ 데이터 채널 ──▶ Queue Server ──▶ Worker (x2) ──▶ DataCollectServer
   └─ 제어 채널   ◀▶ PingPongServer ◀─────────────────────┘ (에러 명령)
                                                              │
[카메라] ──UDP──▶ Camera Server ──▶ 추론 엔진 ────────────────┤ (배치: 1초 또는 50개)
                        │                                    ▼
                        │(Img 저장/스트리밍)              MainServer
                        └────────────────────────────────────┤
                                                              ├─ DB 저장
                                                              ├─ Web (일반 모니터링)
                                                              └─ WPF (관리자 전용, 제어)
```

역할 분담의 핵심 원칙: **"감지 → 판단 → 실행"** 3계층 분리
- **감지**: DataCollectServer
- **판단 및 제어 명령**: MainServer
- **실행(로봇과의 직접 통신)**: PingPongServer

---

## 1. 로봇 시뮬레이터 (Raspberry Pi, 50 Threads)

| 항목 | 내용 |
|---|---|
| 역할 | 실제 로봇 50대를 구할 수 없는 환경 제약으로 인해, 스레드 50개로 로봇 1대씩을 시뮬레이션 |
| 로봇 사양 가정 | 6관절(6-axis) 산업용 로봇 + 툴(그리퍼 등) |
| 전송 데이터 | robot_id, timestamp, actuator angle(6개), tool(bool), progress, energy, position |
| 이벤트 종류 | `WORK_START`(작업 시작), `WORK_COMPLETE`(작업 완료), `STATUS_UPDATE`(1초 주기 상태), `PROGRESS`(10% 단위 진행도) |
| 연결 대상 | 데이터 전송 → Queue Server / 제어(ping-pong, 비상정지 수신) → PingPongServer |

---

## 2. Queue Server

| 항목 | 내용 |
|---|---|
| 역할 | 로봇 50대(및 공장 데이터)로부터 실시간 신호를 수신하여 대기열에 적재 |
| 특징 | 센서/로봇 데이터 유실 없이 후단(Worker)에 안정적으로 전달하는 것이 목적 |
| 연결 대상 | 로봇 스레드(수신) → Worker Server(전달) |

---

## 3. Worker Server (x2)

| 항목 | 내용 |
|---|---|
| 역할 | Queue Server로부터 데이터를 소비(consume)하여 처리 후 DataCollectServer로 전달 |
| 목적 | 2대로 분산하여 부하 분산 및 확장성 확보 |
| 연결 대상 | Queue Server(수신) → DataCollectServer(전달) |

---

## 4. Camera Server

| 항목 | 내용 |
|---|---|
| 역할 | 카메라로부터 UDP로 수신한 영상을 1초 주기로 이미지(Img)로 변환 |
| 추가 기능 | 변환된 이미지 + 학습 데이터를 바탕으로 추론 수행 |
| 데이터 흐름 | 추론 결과 → DataCollectServer 전달 / 이미지 자체 → DB 저장 / Web으로 실시간 스트리밍 |

---

## 5. DataCollectServer

| 항목 | 내용 |
|---|---|
| 역할 | Worker Server 및 Camera Server로부터 수신한 데이터를 파싱(Parse) |
| 이상 감지 (핵심 책임) | ① STATUS_UPDATE 타임아웃 → 로봇 연결 끊김/고장 판단 (하트비트 기반)<br>② PROGRESS 타임아웃 → 작업 정체 판단 (공정 스텝별 예상 소요시간 기준) |
| 배치 처리 | 수신 데이터를 1초 주기 또는 50개 수집 시점(먼저 도달하는 조건) 기준으로 묶어서 전송 |
| 전송 대상 | 정상 배치 데이터 → MainServer (배치 채널)<br>에러/이상 감지 알림 → MainServer (에러 전용 채널, 배치 채널과 물리적으로 분리) |
| 설계 의도 | 데이터 파이프라인 처리와 판단에 필요한 "감지"만 담당. 실제 정지/재개 판단 및 명령은 MainServer로 위임 |

---

## 6. PingPongServer

| 항목 | 내용 |
|---|---|
| 역할 | 로봇 50대와의 연결 상태를 ping-pong으로 지속 확인 (하트비트 관리) |
| 연결 대상 | MainServer와 연결 (DataCollectServer와는 직접 연결되지 않음) |
| 동작 방식 | 평소: 로봇별 주기적 ping-pong 유지<br>에러 발생 시: MainServer로부터 정지 명령 수신 → 해당 robot_id의 ping-pong 중단 + 로봇에 비상정지 메시지 송신<br>해결 완료 시: MainServer로부터 재개 명령 수신 → 해당 robot_id ping-pong 재개 |
| 핵심 자료구조 | robot_id ↔ socket 커넥션 매핑 테이블 |

---

## 7. MainServer

| 항목 | 내용 |
|---|---|
| 역할 | 시스템의 "판단 및 제어" 계층 — 사실상의 컨트롤 타워 |
| 수신 | DataCollectServer로부터 정상 배치 데이터 + 에러 알림 (분리된 채널로 수신) |
| 담당 기능 | ① DB 저장<br>② Web 서빙 (일반 사용자용 실시간 현황 모니터링)<br>③ WPF 앱 서빙 (관리자 전용, 제어 권한 필요)<br>④ PingPongServer에 정지/재개 명령 전달 |
| 관리자 대응 흐름 | 관리자가 WPF에서 문제 확인 → 해결 완료 메시지를 MainServer로 전송 → MainServer가 PingPongServer에 재개 명령 전달 |
| 보안 고려사항 | Web(읽기 전용, 낮은 인증 수준)과 WPF(제어 권한, 관리자 인증 필요)의 엔드포인트별 권한 분리 필요 |

---

## 8. DB

| 항목 | 내용 |
|---|---|
| 역할 | 로봇/공장 데이터 및 카메라 이미지 정보를 시계열로 저장 |
| 저장 위치 | MainServer가 저장을 담당 (Camera Server의 이미지 데이터는 별도로 직접 저장) |

---

## 9. Web / WPF (Client)

| 구분 | Web | WPF |
|---|---|---|
| 대상 | 일반 사용자 | 관리자 전용 |
| 연결 경로 | MainServer | MainServer |
| 기능 | 실시간 현황 모니터링 (읽기 전용) | 공장 모니터링 + 문제 발생 시 확인/해결 완료 처리(제어 권한) |
| 인증 수준 | 낮음 | 높음 (관리자 인증 필수) |

---

## 설계상 남아있는 논의 지점 (향후 보완 필요)

- DataCollectServer → MainServer 배치 전송의 flush 조건(시간 vs 개수) 동시 충족 시 race condition 처리
- MainServer의 책임 집중(DB/Web/WPF/제어 명령)으로 인한 SPOF 가능성
- PingPongServer 장애 시 비상정지 명령 전달 불가 상황에 대한 대응 방안
- 공장 데이터(로봇과 별개)의 생성 방식 및 스키마 공유 여부
