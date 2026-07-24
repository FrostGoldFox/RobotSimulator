using System.Net;
using RobotSimulator;

var queueServerEndPoint = new IPEndPoint(IPAddress.Loopback, 6061);
var dataCollectServerEndPoint = new IPEndPoint(IPAddress.Loopback, 6070);
var worker = new RobotWorker(queueServerEndPoint, dataCollectServerEndPoint);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await worker.RunAsync(cts.Token);

Console.WriteLine("[RobotWorker] 종료");
