using System.Net;
using RobotSimulator;

var config = new DbConfig();
var batchEndPoint = new IPEndPoint(IPAddress.Loopback, 6090);
var alertEndPoint = new IPEndPoint(IPAddress.Loopback, 6091);
var pingPongAdminEndPoint = new IPEndPoint(IPAddress.Loopback, 6081);
var mainServer = new RobotMainServer(config, batchEndPoint, alertEndPoint, pingPongAdminEndPoint);

Console.WriteLine("[RobotMainServer] DB 준비 중...");
await mainServer.EnsureDatabaseAsync();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await mainServer.StartAsync(cts.Token);

Console.WriteLine("[RobotMainServer] 종료");
