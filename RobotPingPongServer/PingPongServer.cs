using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// server_roles.md §6(PingPongServer): 로봇과의 ping-pong(하트비트) 관리 +
    /// 관리자(MainServer)로부터 받은 정지 명령을 해당 robot_id의 제어 채널로 릴레이.
    /// - 로봇 포트: 로봇이 접속해 Identify로 robot_id를 알리면 robot_id ↔ Network 매핑 테이블에 등록.
    ///   이후 Network.cs가 자체적으로 수행하는 Ping 하트비트가 그대로 "로봇과의 ping-pong"이 된다.
    /// - 관리자 포트: CmdStop{RobotId, ProcessName}을 받으면 매핑 테이블에서 robot_id를 찾아
    ///   해당 로봇의 제어 채널로 그대로 전달한다(EnqueueStopAsync 재사용).
    ///   RobotId가 비어있으면(=MainServer가 어느 로봇인지 특정할 수 없음) 등록된 모든 로봇에 브로드캐스트한다 —
    ///   지금은 데이터 채널(로봇→QueueServer)에 robot_id가 없어 DataCollectServer/MainServer가 애초에
    ///   "어느 로봇"인지 알 방법이 없기 때문. 로봇이 1대뿐인 지금은 결과적으로 정확하지만, 로봇이 여러 대로
    ///   늘어나면 데이터 채널에도 robot_id를 실어야 이 브로드캐스트 한계가 해소된다.
    /// 재개(RESUME)는 FactoryProcess에 실제 일시정지 로직이 없어(문서에도 known gap으로 명시된 상태)
    /// 아직 만들지 않았다 — Factory가 실제로 멈춘 프로세스를 재개할 수 있게 된 뒤에 추가할 부분.
    /// </summary>
    public class RobotPingPongServer
    {
        private readonly IPEndPoint robotEndPoint;
        private readonly IPEndPoint adminEndPoint;
        private readonly Socket robotListenSocket;
        private readonly Socket adminListenSocket;

        // robot_id ↔ 제어 채널 Network — 문서의 "핵심 자료구조(robot_id ↔ socket 커넥션 매핑 테이블)".
        private readonly ConcurrentDictionary<string, Network> robots = new();

        public RobotPingPongServer(IPEndPoint robotEndPoint, IPEndPoint adminEndPoint)
        {
            this.robotEndPoint = robotEndPoint;
            this.adminEndPoint = adminEndPoint;
            robotListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            adminListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        }

        public async Task StartAsync(CancellationToken ct = default)
        {
            robotListenSocket.Bind(robotEndPoint);
            robotListenSocket.Listen(10);
            Console.WriteLine($"[RobotPingPongServer] {robotEndPoint} 에서 로봇(제어 채널) 연결 대기 중...");

            adminListenSocket.Bind(adminEndPoint);
            adminListenSocket.Listen(10);
            Console.WriteLine($"[RobotPingPongServer] {adminEndPoint} 에서 관리자(MainServer 대신) 연결 대기 중...");

            try
            {
                await Task.WhenAll(RobotAcceptLoopAsync(ct), AdminAcceptLoopAsync(ct));
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotPingPongServer] 종료");
            }
            finally
            {
                robotListenSocket.Close();
                adminListenSocket.Close();
            }
        }

        // ─── 로봇(제어 채널) 연결 수락 ───
        private async Task RobotAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await robotListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotPingPongServer] 로봇 연결 — {client.RemoteEndPoint}");
                    _ = HandleRobotAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotPingPongServer] Accept 오류 — {ex.SocketErrorCode}");
            }
        }

        private async Task HandleRobotAsync(Socket client, CancellationToken ct)
        {
            var network = new Network(client);
            var disconnected = new TaskCompletionSource();
            string? registeredId = null;

            network.OnIdentify += robotId =>
            {
                registeredId = robotId;
                robots[robotId] = network;
                Console.WriteLine($"[RobotPingPongServer] robot_id={robotId} 등록 — ping-pong 시작");
            };
            network.OnPingTimeout += () =>
            {
                Console.WriteLine($"[RobotPingPongServer] robot_id={registeredId ?? "(미식별)"} Ping 5회 연속 미수신 — 제어 채널 유실");
                disconnected.TrySetResult();
            };

            network.Start();
            await disconnected.Task;

            if (registeredId is not null)
            {
                robots.TryRemove(registeredId, out _);
                Console.WriteLine($"[RobotPingPongServer] robot_id={registeredId} 매핑 해제");
            }

            await network.DisposeAsync();
        }

        // ─── 관리자(MainServer 대신) 연결 수락 — 정지 명령 수신 ───
        private async Task AdminAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await adminListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotPingPongServer] 관리자 연결 — {client.RemoteEndPoint}");
                    _ = HandleAdminAsync(client, ct);
                }
            }
            catch (OperationCanceledException)
            {
                // 정상 종료 경로
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotPingPongServer] Accept 오류 — {ex.SocketErrorCode}");
            }
        }

        private async Task HandleAdminAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(client, ct);
                    try
                    {
                        if (type != RobotMessageType.CmdStop)
                        {
                            Console.WriteLine($"[RobotPingPongServer] 관리자 연결에서 알 수 없는 타입 — {type}");
                            continue;
                        }

                        var stop = JsonSerializer.Deserialize<StopPayload>(body.Span);
                        if (stop is null)
                        {
                            Console.WriteLine("[RobotPingPongServer] 정지 명령 역직렬화 실패 — 무시");
                            continue;
                        }

                        if (string.IsNullOrEmpty(stop.RobotId))
                        {
                            // 어느 로봇인지 특정 안 됨 — 등록된 모든 로봇에 브로드캐스트.
                            var targets = robots.ToArray();
                            if (targets.Length == 0)
                            {
                                Console.WriteLine("[RobotPingPongServer] 등록된 로봇이 없음 — 정지 명령 무시");
                                continue;
                            }

                            foreach (var (robotId, robotNetwork) in targets)
                            {
                                await robotNetwork.EnqueueStopAsync(stop.ProcessName);
                                Console.WriteLine($"[RobotPingPongServer] robot_id={robotId} 로 정지 명령 브로드캐스트 — ProcessName={stop.ProcessName ?? "(전체)"}");
                            }
                        }
                        else if (robots.TryGetValue(stop.RobotId, out var targetNetwork))
                        {
                            await targetNetwork.EnqueueStopAsync(stop.ProcessName);
                            Console.WriteLine($"[RobotPingPongServer] robot_id={stop.RobotId} 로 정지 명령 릴레이 — ProcessName={stop.ProcessName ?? "(전체)"}");
                        }
                        else
                        {
                            Console.WriteLine($"[RobotPingPongServer] robot_id={stop.RobotId} 를 찾을 수 없음 — 정지 명령 무시");
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotPingPongServer] 관리자 연결 종료");
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[RobotPingPongServer] 관리자 연결 끊김 — {ex.Message}");
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotPingPongServer] 소켓 오류 — {ex.SocketErrorCode}");
            }
            finally
            {
                client.Close();
            }
        }
    }
}
