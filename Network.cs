using System;
using System.Buffers;
using System.IO;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// 이미 연결된 Socket 위에서 RobotProtocols 프레임을 주고받는 통신 계층.
    /// 서버로 accept된 소켓인지 클라이언트로 connect한 소켓인지는 신경 쓰지 않는다 (양방향 겸용).
    /// 송신은 Channel 기반 단일 소비자 큐를 거쳐 직렬화된다 (동시 쓰기로 인한 프레임 섞임 방지).
    /// 양쪽 모두 ~1초 주기로 Ping을 주고받는다: 5회 연속(약 5초) 못 받으면 OnPingTimeout만 발행하고,
    /// 실제로 연결/로봇을 종료할지는 호출자(Factory/Main)가 결정한다.
    /// </summary>
    public class Network : IAsyncDisposable
    {
        private static readonly TimeSpan PingInterval = TimeSpan.FromSeconds(1);
        private const int PingMissedLimit = 5;

        private readonly Socket socket;
        private readonly Channel<(RobotMessageType Type, object Payload)> sendChannel;
        private readonly Channel<AnglesPayload> anglesQueue;
        private readonly CancellationTokenSource cts = new();
        private volatile bool pingReceivedSinceLastCheck;

        private Task? sendLoopTask;
        private Task? receiveLoopTask;
        private Task? pingSendLoopTask;
        private Task? pingWatchdogTask;

        public event Action? OnStart;
        public event Action<string?>? OnStop; // null = 전체 정지, 아니면 해당 프로세스만
        public event Action? OnPause;
        public event Action? OnPingTimeout;
        public event Action<AnglesPayload>? OnAngles;
        public event Action<ProgressPayload>? OnProgress;
        public event Action<DonePayload>? OnDone;
        public event Action<string>? OnIdentify; // 제어 채널 연결이 어느 robot_id인지 (PingPongServer에서 사용)

        public Network(Socket connectedSocket)
        {
            socket = connectedSocket;
            sendChannel = Channel.CreateBounded<(RobotMessageType, object)>(
                new BoundedChannelOptions(100) { FullMode = BoundedChannelFullMode.Wait });

            // QueueServer.cs의 JsonFileChannel과 동일한 관례: 수신된 로봇 데이터(ANGLES)를
            // 여기 쌓아두고, 소비자가 Reader로 따로 꺼내 가도록 한다.
            anglesQueue = Channel.CreateBounded<AnglesPayload>(
                new BoundedChannelOptions(100) { FullMode = BoundedChannelFullMode.Wait });
        }

        // 수신된 ANGLES가 쌓이는 큐. 소비자는 이 Reader로 직접 꺼내 가면 된다.
        public ChannelReader<AnglesPayload> AnglesQueue => anglesQueue.Reader;

        public void Start()
        {
            sendLoopTask = SendLoopAsync(cts.Token);
            receiveLoopTask = ReceiveLoopAsync(cts.Token);
            pingSendLoopTask = PingSendLoopAsync(cts.Token);
            pingWatchdogTask = PingWatchdogAsync(cts.Token);
        }

        // ---- 송신 큐 진입점 ----

        public ValueTask EnqueueAnglesAsync(string robotId, string processName, double[] angles, bool tool, double elapsedSec)
            => sendChannel.Writer.WriteAsync((RobotMessageType.EvtAngles,
                new AnglesPayload { RobotId = robotId, ProcessName = processName, Angles = angles, Tool = tool, ElapsedSec = elapsedSec }));

        public ValueTask EnqueueProgressAsync(string robotId, string processName, double percent)
            => sendChannel.Writer.WriteAsync((RobotMessageType.EvtProgress,
                new ProgressPayload { RobotId = robotId, ProcessName = processName, Percent = percent }));

        public ValueTask EnqueueDoneAsync(string robotId, string processName, double elapsedSec, bool isLastCycle)
            => sendChannel.Writer.WriteAsync((RobotMessageType.EvtDone,
                new DonePayload { RobotId = robotId, ProcessName = processName, ElapsedSec = elapsedSec, IsLastCycle = isLastCycle }));

        public ValueTask EnqueueCommandAsync(RobotMessageType type)
            => sendChannel.Writer.WriteAsync((type, new EmptyPayload()));

        // processName == null이면 전체 정지.
        public ValueTask EnqueueStopAsync(string? processName = null)
            => sendChannel.Writer.WriteAsync((RobotMessageType.CmdStop,
                new StopPayload { ProcessName = processName }));

        // 제어 채널 연결 후 최초 1회, 이 연결이 어느 robot_id인지 PingPongServer에 알린다.
        public ValueTask EnqueueIdentifyAsync(string robotId)
            => sendChannel.Writer.WriteAsync((RobotMessageType.Identify,
                new RobotIdentityPayload { RobotId = robotId }));

        // ---- 송신 루프: 큐를 유일하게 소비하는 태스크 ----

        private async Task SendLoopAsync(CancellationToken ct)
        {
            try
            {
                await foreach (var (type, payload) in sendChannel.Reader.ReadAllAsync(ct))
                {
                    await RobotProtocols.SendMessageAsync(socket, type, payload, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (SocketException)
            {
                // 상대가 먼저 연결을 끊음 (예: 전체 정지 후 상대가 소켓을 닫은 상태에서
                // 마지막 큐 항목을 보내려던 경우) — 종료 중이므로 무시.
            }
        }

        // ---- 수신 루프: 프레임을 읽어 타입별로 분기 ----

        private async Task ReceiveLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(socket, ct);
                    try
                    {
                        await DispatchAsync(type, body, ct);
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (IOException)
            {
                // 상대가 연결을 끊음
            }
            catch (SocketException)
            {
                // 상대가 연결을 끊음
            }
        }

        private async Task DispatchAsync(RobotMessageType type, Memory<byte> body, CancellationToken ct)
        {
            switch (type)
            {
                case RobotMessageType.CmdStart:
                    OnStart?.Invoke();
                    break;

                case RobotMessageType.CmdStop:
                    var stop = JsonSerializer.Deserialize<StopPayload>(body.Span);
                    OnStop?.Invoke(stop?.ProcessName);
                    break;

                case RobotMessageType.CmdPause:
                    OnPause?.Invoke();
                    break;

                case RobotMessageType.Ping:
                    pingReceivedSinceLastCheck = true;
                    break;

                case RobotMessageType.EvtAngles:
                    var angles = JsonSerializer.Deserialize<AnglesPayload>(body.Span);
                    if (angles is not null)
                    {
                        // QueueServer 관례대로 Wait 모드 큐에 쌓는다 — 소비자가 못 따라가면
                        // 여기서 백프레셔가 걸려 수신 루프 자체가 잠시 대기하게 된다.
                        await anglesQueue.Writer.WriteAsync(angles, ct);
                        OnAngles?.Invoke(angles);
                    }
                    break;

                case RobotMessageType.EvtProgress:
                    var progress = JsonSerializer.Deserialize<ProgressPayload>(body.Span);
                    if (progress is not null) OnProgress?.Invoke(progress);
                    break;

                case RobotMessageType.EvtDone:
                    var done = JsonSerializer.Deserialize<DonePayload>(body.Span);
                    if (done is not null) OnDone?.Invoke(done);
                    break;

                case RobotMessageType.Identify:
                    var identity = JsonSerializer.Deserialize<RobotIdentityPayload>(body.Span);
                    if (identity is not null && !string.IsNullOrEmpty(identity.RobotId))
                        OnIdentify?.Invoke(identity.RobotId);
                    break;

                default:
                    Console.WriteLine($"[Network] 처리되지 않은 타입 수신 — {type}");
                    break;
            }
        }

        // ---- Ping: 이 쪽에서도 ~1초마다 상대에게 보냄 (양쪽 다 감시할 수 있도록 대칭) ----

        private async Task PingSendLoopAsync(CancellationToken ct)
        {
            using var timer = new PeriodicTimer(PingInterval);
            try
            {
                while (await timer.WaitForNextTickAsync(ct))
                {
                    await EnqueueCommandAsync(RobotMessageType.Ping);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
        }

        // ---- Ping 워치독: 5회 연속(약 5초) 못 받으면 OnPingTimeout만 발행하고 감시를 멈춤 ----

        private async Task PingWatchdogAsync(CancellationToken ct)
        {
            int missed = 0;
            using var timer = new PeriodicTimer(PingInterval);
            try
            {
                while (await timer.WaitForNextTickAsync(ct))
                {
                    if (pingReceivedSinceLastCheck)
                    {
                        missed = 0;
                        pingReceivedSinceLastCheck = false;
                    }
                    else
                    {
                        missed++;
                        if (missed >= PingMissedLimit)
                        {
                            OnPingTimeout?.Invoke();
                            break;
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
        }

        public async ValueTask DisposeAsync()
        {
            cts.Cancel();
            sendChannel.Writer.TryComplete();
            anglesQueue.Writer.TryComplete();

            if (sendLoopTask is not null) await sendLoopTask;
            if (receiveLoopTask is not null) await receiveLoopTask;
            if (pingSendLoopTask is not null) await pingSendLoopTask;
            if (pingWatchdogTask is not null) await pingWatchdogTask;

            socket.Dispose();
            cts.Dispose();
        }
    }
}
