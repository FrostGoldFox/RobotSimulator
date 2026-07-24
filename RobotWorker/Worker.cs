using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// CsharpNetWorkServer/WorkerServer/WorkerServer.cs와 동일한 패턴으로 새로 작성.
    /// RobotQueueServer의 Worker 포트에 RequestQueueItem을 보내 하나씩 꺼내오고,
    /// 빈 응답(Kind=None)이면 100ms 대기 후 재요청, 50건 모이거나 마지막 flush로부터 1초가
    /// 지나면(먼저 도달하는 조건) 배치로 묶어 DataCollectServer로 넘긴다.
    /// 원본 WorkerServer.cs는 50건 카운트로만 flush하지만, 그러면 로봇이 멈춘 뒤 50건 미달인
    /// 마지막 자투리 배치가 Worker 프로세스 종료 전까지 메모리에 무한정 남아있게 되어
    /// (실제로 재현: 이 자투리에 마지막 Done(IsLastCycle)이 포함돼 DataCollectServer가 그 프로세스를
    /// "3초 넘게 조용함"으로 오판) DataCollectServer.cs와 동일한 1초 타이머를 여기도 추가했다.
    /// </summary>
    public class RobotWorker
    {
        private const int FlushThreshold = 50;
        private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(1);

        private readonly IPEndPoint queueServerEndPoint;
        private readonly IPEndPoint dataCollectServerEndPoint;
        private readonly Socket queueSocket;
        private readonly Socket dataCollectSocket;
        private readonly List<QueueItemPayload> batch = new();
        private DateTime lastFlushAt = DateTime.UtcNow;

        public RobotWorker(IPEndPoint queueServerEndPoint, IPEndPoint dataCollectServerEndPoint)
        {
            this.queueServerEndPoint = queueServerEndPoint;
            this.dataCollectServerEndPoint = dataCollectServerEndPoint;
            queueSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            dataCollectSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        }

        public async Task RunAsync(CancellationToken ct = default)
        {
            await queueSocket.ConnectAsync(queueServerEndPoint, ct);
            queueSocket.NoDelay = true;
            Console.WriteLine("[RobotWorker] QueueServer 연결 성공");

            await dataCollectSocket.ConnectAsync(dataCollectServerEndPoint, ct);
            dataCollectSocket.NoDelay = true;
            Console.WriteLine("[RobotWorker] DataCollectServer 연결 성공");

            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await RobotProtocols.SendCommandAsync(queueSocket, RobotMessageType.RequestQueueItem, ct);

                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(queueSocket, ct);
                    QueueItemPayload? item;
                    try
                    {
                        item = JsonSerializer.Deserialize<QueueItemPayload>(body.Span);
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }

                    if (type != RobotMessageType.ResponseQueueItem || item is null)
                        continue;

                    // 세 채널이 모두 비어있음 → WorkerServer.cs의 "빈 응답 → 100ms 대기 후 재요청"과 동일.
                    // 단, 쌓인 자투리 배치가 이미 1초를 넘겼다면 다음 데이터를 기다리지 않고 지금 flush한다.
                    if (item.Kind == QueueItemKind.None)
                    {
                        if (batch.Count > 0 && DateTime.UtcNow - lastFlushAt >= FlushInterval)
                        {
                            await FlushAsync(ct);
                        }

                        await Task.Delay(100, ct);
                        continue;
                    }

                    batch.Add(item);
                    if (batch.Count >= FlushThreshold || DateTime.UtcNow - lastFlushAt >= FlushInterval)
                    {
                        await FlushAsync(ct);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (IOException ex)
                {
                    Console.WriteLine($"[RobotWorker] 연결 끊김 — {ex.Message}");
                    break;
                }
                catch (SocketException ex)
                {
                    Console.WriteLine($"[RobotWorker] 연결 끊김 — {ex.Message}");
                    break;
                }
            }

            if (batch.Count > 0)
                await FlushAsync(CancellationToken.None);

            queueSocket.Close();
            dataCollectSocket.Close();
        }

        private async Task FlushAsync(CancellationToken ct)
        {
            int angles = batch.Count(b => b.Kind == QueueItemKind.Angles);
            int progress = batch.Count(b => b.Kind == QueueItemKind.Progress);
            int done = batch.Count(b => b.Kind == QueueItemKind.Done);

            var sendBatch = new BatchPayload { Items = new List<QueueItemPayload>(batch) };
            await RobotProtocols.SendMessageAsync(dataCollectSocket, RobotMessageType.DataSend, sendBatch, ct);

            Console.WriteLine($"[RobotWorker] DataCollectServer 전달 — {batch.Count}건 (Angles={angles}, Progress={progress}, Done={done})");
            batch.Clear();
            lastFlushAt = DateTime.UtcNow;
        }
    }
}
