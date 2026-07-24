using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// CsharpNetWorkServer/DataCollectServer/DataCollectServer.cs와 동일한 구조
    /// (Worker 수신용 Listen + Channel 버퍼 + 주기적 송신 루프)로 새로 작성.
    /// 차이점 1: 원본은 1초 주기로만 flush하지만, 문서(server_roles.md)의
    /// "1초 주기 또는 50개 수집 시점(먼저 도달하는 조건)"에 맞춰 두 조건 중 먼저 오는 쪽으로 flush한다.
    /// 차이점 2: 문서의 이상 감지 책임(STATUS_UPDATE/PROGRESS 타임아웃)을 실제로 구현한다 — 프로세스별로
    /// 마지막 텔레메트리 수신 시각을 추적해, 하트비트(Angles) 단절 또는 진행률 정체를 감지해 알린다.
    /// MainServer로의 전달은 문서의 "물리적으로 분리된 채널" 취지에 맞춰 배치/알림 소켓을 완전히 분리해서 연결한다.
    /// </summary>
    public class RobotDataCollectServer
    {
        private const int FlushThreshold = 50;
        private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(1);

        // RobotMotionGenerator.CycleDurationSec와 같은 값 — 이 프로젝트는 그 클래스를 참조하지 않으므로 상수로 복제.
        private const double CycleDurationSec = 10.5;
        private const double ExpectedDecileSec = CycleDurationSec / 10.0; // 진행률 10%p 전진에 걸리는 예상 시간(~1.05초)
        private const double ProgressTimeoutMultiplier = 3.0; // "예상시간의 N배 초과" 기준의 N

        // STATUS_UPDATE 타임아웃: 하트비트(Angles, 100ms 주기) 기준 — 문서상 "수 초 내 감지".
        private static readonly TimeSpan StatusTimeout = TimeSpan.FromSeconds(3);
        // PROGRESS 타임아웃: 10%p 전진 예상 시간의 N배를 넘도록 진행률이 안 움직이면 "작업 정체".
        private static readonly TimeSpan ProgressTimeout = TimeSpan.FromSeconds(ExpectedDecileSec * ProgressTimeoutMultiplier);

        private readonly IPEndPoint listenEndPoint;
        private readonly IPEndPoint cameraEndPoint;
        private readonly IPEndPoint mainServerBatchEndPoint;
        private readonly IPEndPoint mainServerAlertEndPoint;
        private readonly Socket listenSocket;
        private readonly Socket cameraListenSocket;
        private readonly Socket mainServerBatchSocket;
        private readonly Socket mainServerAlertSocket;

        // 수신한 카메라 프레임 관련 통계(가장 최근 프레임 정보) — 실제로 수신 중인지 확인용.
        private int cameraFrameCount;
        private DateTime lastCameraFrameAt;

        // Worker로부터 수신한 항목을 1초 동안(또는 50개 찰 때까지) 누적하는 버퍼.
        private readonly Channel<QueueItemPayload> buffer;

        // "50개 찼다" 신호를 SendLoop에 즉시 알리기 위한 트리거. 매 flush 라운드마다 새로 교체된다.
        private TaskCompletionSource flushSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly object flushLock = new();

        // ─── 프로세스(라인)별 이상 감지 상태 ───
        private readonly object trackingLock = new();
        private readonly Dictionary<string, DateTime> lastSeenAt = new();           // 마지막으로 어떤 텔레메트리든 받은 시각(STATUS_UPDATE 판단용)
        private readonly Dictionary<string, DateTime> lastProgressAt = new();       // 마지막으로 진행률이 전진한 시각(PROGRESS 판단용)
        private readonly Dictionary<string, double> lastProgressPercent = new();
        private readonly Dictionary<string, string> processRobotId = new();         // 이 프로세스가 어느 로봇 소속인지 — 알림에 실어 MainServer가 정지 대상을 정확히 지정하게 함
        private readonly HashSet<string> finishedProcesses = new();                 // IsLastCycle=true로 정상 종료한 프로세스 — 감지 대상에서 제외
        private readonly HashSet<string> statusAlerted = new();                     // 중복 알림 방지
        private readonly HashSet<string> progressAlerted = new();

        public RobotDataCollectServer(IPEndPoint listenEndPoint, IPEndPoint cameraEndPoint, IPEndPoint mainServerBatchEndPoint, IPEndPoint mainServerAlertEndPoint)
        {
            this.listenEndPoint = listenEndPoint;
            this.cameraEndPoint = cameraEndPoint;
            this.mainServerBatchEndPoint = mainServerBatchEndPoint;
            this.mainServerAlertEndPoint = mainServerAlertEndPoint;
            listenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            cameraListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            mainServerBatchSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            mainServerAlertSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);

            buffer = Channel.CreateBounded<QueueItemPayload>(
                new BoundedChannelOptions(1000) { FullMode = BoundedChannelFullMode.Wait });
        }

        public async Task StartAsync(CancellationToken ct = default)
        {
            await mainServerBatchSocket.ConnectAsync(mainServerBatchEndPoint, ct);
            mainServerBatchSocket.NoDelay = true;
            Console.WriteLine($"[RobotDataCollectServer] MainServer 연결 성공(배치) — {mainServerBatchEndPoint}");

            await mainServerAlertSocket.ConnectAsync(mainServerAlertEndPoint, ct);
            mainServerAlertSocket.NoDelay = true;
            Console.WriteLine($"[RobotDataCollectServer] MainServer 연결 성공(알림) — {mainServerAlertEndPoint}");

            listenSocket.Bind(listenEndPoint);
            listenSocket.Listen(10);
            Console.WriteLine($"[RobotDataCollectServer] {listenEndPoint} 에서 Worker 연결 대기 중...");

            cameraListenSocket.Bind(cameraEndPoint);
            cameraListenSocket.Listen(10);
            Console.WriteLine($"[RobotDataCollectServer] {cameraEndPoint} 에서 CameraServer(CameraChannel) 연결 대기 중...");

            try
            {
                // 수신 루프 + 카메라 채널 + 1초/50개 주기 송신 루프 + 이상 감지 루프 동시 실행
                await Task.WhenAll(AcceptLoopAsync(ct), CameraAcceptLoopAsync(ct), SendLoopAsync(ct), AnomalyCheckLoopAsync(ct));
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotDataCollectServer] 종료");
            }
            finally
            {
                buffer.Writer.TryComplete();
                listenSocket.Close();
                cameraListenSocket.Close();
                mainServerBatchSocket.Close();
                mainServerAlertSocket.Close();
            }
        }

        // ─── CameraServer 연결 수락 — 로봇 데이터 채널과 물리적으로 분리된 CameraChannel ───
        private async Task CameraAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await cameraListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotDataCollectServer] CameraServer 연결 — {client.RemoteEndPoint}");
                    _ = HandleCameraAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] Accept 오류(카메라) — {ex.SocketErrorCode}");
            }
        }

        private async Task HandleCameraAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(client, ct);
                    try
                    {
                        if (type != RobotMessageType.EvtCameraFrame)
                        {
                            Console.WriteLine($"[RobotDataCollectServer] 카메라 연결에서 예상치 못한 타입 — {type}");
                            continue;
                        }

                        var frame = JsonSerializer.Deserialize<CameraFramePayload>(body.Span);
                        if (frame is null) continue;

                        cameraFrameCount++;
                        lastCameraFrameAt = DateTime.UtcNow;

                        Console.WriteLine($"[RobotDataCollectServer][CAMERA] 프레임 수신 #{cameraFrameCount} — " +
                            $"camera_id={frame.CameraId} {frame.Width}x{frame.Height} {frame.Format} {frame.JpegBytes.Length}bytes");
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotDataCollectServer] 카메라 연결 처리 종료");
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] 카메라 연결 끊김 — {ex.Message}");
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] 소켓 오류(카메라) — {ex.SocketErrorCode}");
            }
            finally
            {
                client.Close();
            }
        }

        // ─── Worker 연결 수락 루프 ─────────────────────
        private async Task AcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await listenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotDataCollectServer] Worker 연결 — {client.RemoteEndPoint}");
                    _ = HandleWorkerAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] Accept 오류 — {ex.SocketErrorCode}");
            }
        }

        // ─── Worker로부터 배치 수신 → 버퍼에 적재 ───
        private async Task HandleWorkerAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(client, ct);
                    try
                    {
                        if (type != RobotMessageType.DataSend)
                        {
                            Console.WriteLine($"[RobotDataCollectServer] 예상치 못한 타입 — {type}");
                            continue;
                        }

                        var batch = JsonSerializer.Deserialize<BatchPayload>(body.Span);
                        if (batch is null)
                            continue;

                        foreach (var item in batch.Items)
                        {
                            await buffer.Writer.WriteAsync(item, ct);
                            TrackItem(item);
                        }

                        // 50개 이상 쌓였으면 1초 기다리지 않고 즉시 flush하도록 SendLoop에 신호
                        if (buffer.Reader.Count >= FlushThreshold)
                        {
                            lock (flushLock) { flushSignal.TrySetResult(); }
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotDataCollectServer] 클라이언트 처리 종료");
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] Worker 연결 끊김 — {ex.Message}");
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotDataCollectServer] 소켓 오류 — {ex.SocketErrorCode}");
            }
            finally
            {
                client.Close();
            }
        }

        // ─── 1초 주기 또는 50개 누적(먼저 도달하는 조건) → MainServer 전달 ───
        private async Task SendLoopAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                Task signalTask;
                lock (flushLock) { signalTask = flushSignal.Task; }

                try
                {
                    // 1초 타이머와 "50개 찼다" 신호 중 먼저 끝나는 쪽을 기다린다.
                    await Task.WhenAny(Task.Delay(FlushInterval, ct), signalTask);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                // 다음 라운드를 위해 신호를 새로 교체 (이번 라운드에서 이미 소비한 신호는 재사용하지 않음).
                lock (flushLock) { flushSignal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously); }

                var batchItems = new List<QueueItemPayload>();
                while (buffer.Reader.TryRead(out var item))
                {
                    batchItems.Add(item);
                }

                if (batchItems.Count == 0)
                {
                    Console.WriteLine("[RobotDataCollectServer] 전송할 데이터 없음");
                    continue;
                }

                await SendToMainServerAsync(batchItems, ct);
            }
        }

        // MainServer의 배치 포트로 실제 전송 (CsharpNetWorkServer/DataCollectServer/DataCollectServer.cs의 SendLoop 참고).
        private async Task SendToMainServerAsync(List<QueueItemPayload> batch, CancellationToken ct)
        {
            int angles = batch.Count(b => b.Kind == QueueItemKind.Angles);
            int progress = batch.Count(b => b.Kind == QueueItemKind.Progress);
            int done = batch.Count(b => b.Kind == QueueItemKind.Done);

            await RobotProtocols.SendMessageAsync(mainServerBatchSocket, RobotMessageType.DataSend,
                new BatchPayload { Items = batch }, ct);

            Console.WriteLine($"[RobotDataCollectServer] MainServer 전달(배치) — {batch.Count}개 (Angles={angles}, Progress={progress}, Done={done})");
        }

        // ─── 이상 감지: 항목 하나가 들어올 때마다 해당 프로세스의 "마지막으로 살아있음을 확인한 시각"을 갱신 ───
        private void TrackItem(QueueItemPayload item)
        {
            var now = DateTime.UtcNow;

            switch (item.Kind)
            {
                case QueueItemKind.Angles:
                {
                    var angles = JsonSerializer.Deserialize<AnglesPayload>(item.DataJson);
                    if (angles is null || string.IsNullOrEmpty(angles.ProcessName)) return;
                    MarkAlive(angles.RobotId, angles.ProcessName, now);
                    break;
                }
                case QueueItemKind.Progress:
                {
                    var progress = JsonSerializer.Deserialize<ProgressPayload>(item.DataJson);
                    if (progress is null || string.IsNullOrEmpty(progress.ProcessName)) return;
                    MarkAlive(progress.RobotId, progress.ProcessName, now);
                    lock (trackingLock)
                    {
                        lastProgressAt[progress.ProcessName] = now;
                        lastProgressPercent[progress.ProcessName] = progress.Percent;
                        if (progressAlerted.Remove(progress.ProcessName))
                            Console.WriteLine($"[RobotDataCollectServer][ALERT] {progress.ProcessName} PROGRESS 복구 — 진행률 재전진");
                    }
                    break;
                }
                case QueueItemKind.Done:
                {
                    var done = JsonSerializer.Deserialize<DonePayload>(item.DataJson);
                    if (done is null || string.IsNullOrEmpty(done.ProcessName)) return;

                    if (done.IsLastCycle)
                    {
                        // 배정된 반복 횟수를 전부 채우고 정상 종료 — 더 이상 텔레메트리가 오지 않는 게 정상이므로
                        // 감지 대상에서 완전히 제외한다(정상 종료를 고장으로 오탐하지 않기 위한 핵심 처리).
                        lock (trackingLock)
                        {
                            finishedProcesses.Add(done.ProcessName);
                            lastSeenAt.Remove(done.ProcessName);
                            lastProgressAt.Remove(done.ProcessName);
                            lastProgressPercent.Remove(done.ProcessName);
                            processRobotId.Remove(done.ProcessName);
                            statusAlerted.Remove(done.ProcessName);
                            progressAlerted.Remove(done.ProcessName);
                        }
                        Console.WriteLine($"[RobotDataCollectServer] {done.ProcessName} 전체 작업 정상 종료 — 이상 감지 대상에서 제외");
                    }
                    else
                    {
                        MarkAlive(done.RobotId, done.ProcessName, now);
                        // 사이클이 막 끝났으니 다음 사이클 진행률의 기준 시각도 여기서 갱신.
                        lock (trackingLock) { lastProgressAt[done.ProcessName] = now; }
                    }
                    break;
                }
            }
        }

        private void MarkAlive(string robotId, string processName, DateTime now)
        {
            lock (trackingLock)
            {
                if (finishedProcesses.Contains(processName)) return; // 이미 정상 종료 처리된 프로세스는 무시(방어적)
                lastSeenAt[processName] = now;
                processRobotId[processName] = robotId;
                if (statusAlerted.Remove(processName))
                    Console.WriteLine($"[RobotDataCollectServer][ALERT] {processName} STATUS_UPDATE 복구 — 텔레메트리 재수신");
            }
        }

        // ─── 이상 감지 루프: 500ms마다 프로세스별 STATUS_UPDATE/PROGRESS 타임아웃을 점검 ───
        private async Task AnomalyCheckLoopAsync(CancellationToken ct)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(500));
            try
            {
                while (await timer.WaitForNextTickAsync(ct))
                {
                    var now = DateTime.UtcNow;
                    var newAlerts = new List<(string RobotId, string Process, string AlertType, string Message)>();

                    lock (trackingLock)
                    {
                        foreach (var (process, seenAt) in lastSeenAt)
                        {
                            if (now - seenAt > StatusTimeout && !statusAlerted.Contains(process))
                            {
                                statusAlerted.Add(process);
                                string robotId = processRobotId.GetValueOrDefault(process, string.Empty);
                                newAlerts.Add((robotId, process, "STATUS_UPDATE_TIMEOUT",
                                    $"{StatusTimeout.TotalSeconds:0}초 이상 텔레메트리 미수신 — 로봇 연결 끊김/고장 의심"));
                            }
                        }

                        foreach (var (process, progAt) in lastProgressAt)
                        {
                            // 이미 STATUS_UPDATE 타임아웃으로 판단된 프로세스는 "로봇 자체 사망"이 원인이므로
                            // PROGRESS 정체(작업 정체) 알림을 중복으로 띄우지 않는다 — 문서의 "성격이 다른 두 감지" 구분.
                            if (statusAlerted.Contains(process)) continue;

                            if (now - progAt > ProgressTimeout && !progressAlerted.Contains(process))
                            {
                                progressAlerted.Add(process);
                                double lastPercent = lastProgressPercent.GetValueOrDefault(process);
                                string robotId = processRobotId.GetValueOrDefault(process, string.Empty);
                                newAlerts.Add((robotId, process, "PROGRESS_TIMEOUT",
                                    $"{ProgressTimeout.TotalSeconds:0.##}초 이상 진행률 정체(현재 {lastPercent:0}%) — 작업 정체 의심"));
                            }
                        }
                    }

                    foreach (var alert in newAlerts)
                    {
                        await SendAlertToMainServerAsync(alert.RobotId, alert.Process, alert.AlertType, alert.Message, ct);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
        }

        // MainServer의 알림 포트로 실제 전송 — 배치 채널(mainServerBatchSocket)과 물리적으로 분리된 소켓.
        // RobotId를 같이 실어 보내야 MainServer가 PingPongServer에 정지 명령을 보낼 때 어느 로봇인지 정확히 지정할 수 있다.
        private async Task SendAlertToMainServerAsync(string robotId, string processName, string alertType, string message, CancellationToken ct)
        {
            await RobotProtocols.SendMessageAsync(mainServerAlertSocket, RobotMessageType.EvtAlert,
                new AlertPayload { RobotId = robotId, ProcessName = processName, AlertType = alertType, Message = message }, ct);

            Console.WriteLine($"[RobotDataCollectServer][ALERT] MainServer 전달(알림) — robot_id={robotId} {processName}: {alertType}: {message}");
        }
    }
}
