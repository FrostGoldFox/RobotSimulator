using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// 공장 프로세스 5개(이름 + 반복 횟수)를 동시에 굴리고,
    /// controlNetwork의 OnStop(전체/특정 프로세스)·OnPingTimeout(연결 유실)에 따라 취소를 건다.
    /// 데이터(Angles/Progress/Done)는 dataNetwork로, 제어(Stop/Ping)는 controlNetwork로 — 아키텍처 문서의
    /// "데이터 채널 → Queue Server / 제어 채널 → PingPongServer" 분리에 맞춰 두 연결을 구분해서 받는다.
    /// </summary>
    public class Factory
    {
        // 프로세스별 반복 횟수: 5, 5, 5, 7, 7. 이름은 나중에 실제 라인명으로 바꾸면 됨.
        private static readonly (string Name, int RepeatCount)[] ProcessSpecs = new[]
        {
            ("Process-1", 5),
            ("Process-2", 5),
            ("Process-3", 5),
            ("Process-4", 7),
            ("Process-5", 7),
        };

        private readonly string robotId;
        private readonly Network dataNetwork;
        private readonly CancellationTokenSource stopAllCts = new();
        private readonly Dictionary<string, CancellationTokenSource> processCts = new();

        public Factory(string robotId, Network dataNetwork, Network controlNetwork)
        {
            this.robotId = robotId;
            this.dataNetwork = dataNetwork;
            controlNetwork.OnStop += HandleStop;
            controlNetwork.OnPingTimeout += HandlePingTimeout;
        }

        public async Task RunAsync()
        {
            var tasks = new List<Task>();

            foreach (var (name, repeatCount) in ProcessSpecs)
            {
                var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stopAllCts.Token);
                processCts[name] = linkedCts;

                var process = new FactoryProcess(robotId, name, repeatCount, dataNetwork);
                tasks.Add(RunProcessAsync(process, linkedCts.Token));
            }

            await Task.WhenAll(tasks);
        }

        private async Task RunProcessAsync(FactoryProcess process, CancellationToken ct)
        {
            try
            {
                await process.RunAsync(ct);
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine($"[{process.Name}] 정지됨 (STOP 수신 또는 전체 정지)");
            }
        }

        // processName == null이면 전체 정지, 아니면 해당 프로세스만 정지.
        private void HandleStop(string? processName)
        {
            if (processName is null)
            {
                Console.WriteLine("[Factory] 전체 정지 명령 수신");
                stopAllCts.Cancel();
                return;
            }

            if (processCts.TryGetValue(processName, out var cts))
            {
                Console.WriteLine($"[Factory] {processName} 정지 명령 수신");
                cts.Cancel();
            }
            else
            {
                Console.WriteLine($"[Factory] 알 수 없는 프로세스 정지 요청 — {processName}");
            }
        }

        private void HandlePingTimeout()
        {
            Console.WriteLine("[Factory] 제어 채널 Ping 5회 연속 미수신 — PingPongServer 연결 유실로 간주, 전체 정지");
            stopAllCts.Cancel();
        }
    }
}
