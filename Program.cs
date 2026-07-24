using System.Net;
using System.Net.Sockets;
using RobotSimulator;

// 아키텍처 문서의 채널 분리에 맞춰 두 개의 별도 연결을 맺는다:
// 데이터 채널 → Queue Server(텔레메트리), 제어 채널 → PingPongServer(하트비트/비상정지).
// 이 로봇 시뮬레이터 프로세스 전체를 식별하는 robot_id — 현재는 인스턴스가 하나뿐이라 고정값.
const string RobotId = "Robot-1";

var queueServerEndPoint = new IPEndPoint(IPAddress.Loopback, 6060);
var pingPongServerEndPoint = new IPEndPoint(IPAddress.Loopback, 6080);

var dataSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
Console.WriteLine($"[Main] Queue Server({queueServerEndPoint})에 연결 시도 중...");
await dataSocket.ConnectAsync(queueServerEndPoint);
dataSocket.NoDelay = true;
Console.WriteLine("[Main] Queue Server 연결됨 (데이터 채널)");

var controlSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
Console.WriteLine($"[Main] PingPongServer({pingPongServerEndPoint})에 연결 시도 중...");
await controlSocket.ConnectAsync(pingPongServerEndPoint);
controlSocket.NoDelay = true;
Console.WriteLine("[Main] PingPongServer 연결됨 (제어 채널)");

var dataNetwork = new Network(dataSocket);
dataNetwork.Start();

var controlNetwork = new Network(controlSocket);
controlNetwork.Start();
await controlNetwork.EnqueueIdentifyAsync(RobotId);
Console.WriteLine($"[Main] robot_id={RobotId} 로 식별 완료 — 공장 가동 시작");

var factory = new Factory(RobotId, dataNetwork, controlNetwork);
await factory.RunAsync();

await dataNetwork.DisposeAsync();
await controlNetwork.DisposeAsync();

Console.WriteLine("[Main] 공장 전체 작업 종료");
