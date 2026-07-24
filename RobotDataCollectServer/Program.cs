using System.Net;
using RobotSimulator;

var listenEndPoint = new IPEndPoint(IPAddress.Loopback, 6070);
var cameraEndPoint = new IPEndPoint(IPAddress.Loopback, 6072);
var mainServerBatchEndPoint = new IPEndPoint(IPAddress.Loopback, 6090);
var mainServerAlertEndPoint = new IPEndPoint(IPAddress.Loopback, 6091);
var server = new RobotDataCollectServer(listenEndPoint, cameraEndPoint, mainServerBatchEndPoint, mainServerAlertEndPoint);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await server.StartAsync(cts.Token);

Console.WriteLine("[RobotDataCollectServer] 종료");
