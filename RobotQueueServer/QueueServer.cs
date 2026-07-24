using System;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// CsharpNetWorkServer/QueueServer/QueueServer.cs의 Bind→Listen→AcceptAsync 루프 +
    /// Channel 적재 구조를 그대로 따르되, RobotProtocols 프레임(EvtAngles/EvtProgress/EvtDone)을
    /// 받도록 새로 작성한 로봇 전용 Queue Server.
    /// - 로봇 포트(endPoint): 로봇(RobotSimulator/Program.cs)이 접속해 텔레메트리를 보내면,
    ///   Network(기존 RobotSimulator 통신 계층)로 프레임을 파싱해 종류별 Channel에 적재한다.
    /// - Worker 포트(workerEndPoint): WorkerServer.cs의 RequestJson/ResponseJson 패턴과 동일하게,
    ///   Worker가 RequestQueueItem을 보내면 Channel에서 하나 꺼내 ResponseQueueItem으로 돌려준다.
    /// </summary>
    public class RobotQueueServer
    {
        private readonly IPEndPoint endPoint;
        private readonly IPEndPoint workerEndPoint;
        private readonly Socket listenSocket;
        private readonly Socket workerListenSocket;

        private readonly Channel<AnglesPayload> anglesChannel;
        private readonly Channel<ProgressPayload> progressChannel;
        private readonly Channel<DonePayload> doneChannel;

        public int AnglesCount => anglesChannel.Reader.Count;
        public int ProgressCount => progressChannel.Reader.Count;
        public int DoneCount => doneChannel.Reader.Count;

        public RobotQueueServer(IPEndPoint endPoint, IPEndPoint workerEndPoint)
        {
            this.endPoint = endPoint;
            this.workerEndPoint = workerEndPoint;
            listenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            workerListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);

            // Worker가 실제로 소비(drain)하므로 QueueServer.cs의 JsonFileChannel과 동일하게
            // Bounded + Wait(유실 방지, 백프레셔)로 되돌린다. Worker 없이 로봇만 붙는 상황이 생기면
            // capacity를 채운 뒤 블로킹되어 이전에 재현했던 데드락이 다시 날 수 있으니 주의.
            anglesChannel = Channel.CreateBounded<AnglesPayload>(
                new BoundedChannelOptions(500) { FullMode = BoundedChannelFullMode.Wait });
            progressChannel = Channel.CreateBounded<ProgressPayload>(
                new BoundedChannelOptions(500) { FullMode = BoundedChannelFullMode.Wait });
            doneChannel = Channel.CreateBounded<DonePayload>(
                new BoundedChannelOptions(500) { FullMode = BoundedChannelFullMode.Wait });
        }

        public async Task StartAsync(CancellationToken ct = default)
        {
            listenSocket.Bind(endPoint);
            listenSocket.Listen(10);
            Console.WriteLine($"[RobotQueueServer] {endPoint} 에서 로봇 연결 대기 중...");

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await listenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine("[RobotQueueServer] 로봇 연결됨 — 데이터 수신 시작");
                    _ = HandleRobotAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            finally
            {
                listenSocket.Close();
            }
        }

        public async Task StartWorkerListenerAsync(CancellationToken ct = default)
        {
            workerListenSocket.Bind(workerEndPoint);
            workerListenSocket.Listen(10);
            Console.WriteLine($"[RobotQueueServer] {workerEndPoint} 에서 Worker 연결 대기 중...");

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await workerListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine("[RobotQueueServer] Worker 연결됨 — 요청 처리 시작");
                    _ = HandleWorkerAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            finally
            {
                workerListenSocket.Close();
            }
        }

        // Worker 하나의 RequestQueueItem에 응답할 항목을 세 채널에서 순서대로 하나 꺼낸다.
        // 셋 다 비어있으면 Kind=None (WorkerServer.cs가 보던 "빈 응답"과 동일한 관례).
        private QueueItemPayload TryDequeueAny()
        {
            if (anglesChannel.Reader.TryRead(out var angles))
                return new QueueItemPayload { Kind = QueueItemKind.Angles, DataJson = JsonSerializer.Serialize(angles) };

            if (progressChannel.Reader.TryRead(out var progress))
                return new QueueItemPayload { Kind = QueueItemKind.Progress, DataJson = JsonSerializer.Serialize(progress) };

            if (doneChannel.Reader.TryRead(out var done))
                return new QueueItemPayload { Kind = QueueItemKind.Done, DataJson = JsonSerializer.Serialize(done) };

            return new QueueItemPayload { Kind = QueueItemKind.None };
        }

        private async Task HandleWorkerAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, _) = await RobotProtocols.RecvMessageAsync(client, ct);
                    System.Buffers.ArrayPool<byte>.Shared.Return(rented);

                    if (type != RobotMessageType.RequestQueueItem)
                    {
                        Console.WriteLine($"[RobotQueueServer] Worker 연결에서 알 수 없는 타입 수신 — {type}");
                        continue;
                    }

                    var response = TryDequeueAny();
                    await RobotProtocols.SendMessageAsync(client, RobotMessageType.ResponseQueueItem, response, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (Exception ex) when (ex is System.IO.IOException or SocketException)
            {
                Console.WriteLine("[RobotQueueServer] Worker 연결 종료");
            }
            finally
            {
                client.Close();
            }
        }

        private async Task HandleRobotAsync(Socket client, CancellationToken ct)
        {
            var network = new Network(client);
            var disconnected = new TaskCompletionSource();

            network.OnProgress += p => progressChannel.Writer.TryWrite(p);
            network.OnDone += d => doneChannel.Writer.TryWrite(d);
            // 로봇이 정상 종료로 소켓을 닫거나(수신 루프 예외) 실제로 연결이 끊겨도,
            // 양쪽 다 Ping을 주고받으므로 늦어도 ~5초 안에는 OnPingTimeout이 발행된다.
            // 이 신호를 "연결 종료"로 간주해 Dispose → Channel Writer 완료 → 드레인 종료로 이어간다.
            network.OnPingTimeout += () => disconnected.TrySetResult();

            network.Start();

            Task drainTask = DrainAnglesAsync(network, ct);

            await disconnected.Task;
            Console.WriteLine("[RobotQueueServer] 로봇 연결 종료 감지 — 정리 중...");
            await network.DisposeAsync();
            await drainTask;

            Console.WriteLine($"[RobotQueueServer] 로봇 연결 종료 처리 완료 — 최종 누적 Angles={AnglesCount}, Progress={ProgressCount}, Done={DoneCount}");
        }

        private async Task DrainAnglesAsync(Network network, CancellationToken ct)
        {
            try
            {
                await foreach (var angles in network.AnglesQueue.ReadAllAsync(ct))
                {
                    await anglesChannel.Writer.WriteAsync(angles, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
        }
    }
}
