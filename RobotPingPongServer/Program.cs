using System.Net;
using RobotSimulator;

var robotEndPoint = new IPEndPoint(IPAddress.Loopback, 6080);
var adminEndPoint = new IPEndPoint(IPAddress.Loopback, 6081);
var server = new RobotPingPongServer(robotEndPoint, adminEndPoint);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await server.StartAsync(cts.Token);

Console.WriteLine("[RobotPingPongServer] 종료");
