using System.Net;
using RobotSimulator;

var endPoint = new IPEndPoint(IPAddress.Loopback, 6060);
var workerEndPoint = new IPEndPoint(IPAddress.Loopback, 6061);
var queueServer = new RobotQueueServer(endPoint, workerEndPoint);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var serverTask = queueServer.StartAsync(cts.Token);
var workerListenerTask = queueServer.StartWorkerListenerAsync(cts.Token);
var reportTask = ReportLoopAsync(queueServer, cts.Token);

await Task.WhenAll(serverTask, workerListenerTask);
cts.Cancel();
await reportTask;

Console.WriteLine("[RobotQueueServer] 서버 종료");

static async Task ReportLoopAsync(RobotQueueServer server, CancellationToken ct)
{
    try
    {
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
            Console.WriteLine($"[RobotQueueServer] 채널 누적 현황 — Angles={server.AnglesCount}, Progress={server.ProgressCount}, Done={server.DoneCount}");
        }
    }
    catch (OperationCanceledException)
    {
        // 정상 종료 경로
    }
}
