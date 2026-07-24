using System.Net;
using RobotSimulator;

var device = args.Length > 0 ? args[0] : "/dev/video0";
var dataCollectServerEndPoint = new IPEndPoint(IPAddress.Loopback, 6072);
var server = new RobotCameraServer(device, width: 640, height: 480, dataCollectServerEndPoint);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await server.RunAsync(cts.Token);

Console.WriteLine("[RobotCameraServer] 종료");
