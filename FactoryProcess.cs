using System;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// 공장의 프로세스(라인) 하나. 이름과 반복 횟수를 가지며,
    /// RobotMotionGenerator를 PeriodicTimer로 틱마다 굴려서 ANGLES/PROGRESS/DONE을 Network로 송신한다.
    /// STOP은 즉시 중단(현재 사이클 미완료 폐기) 시맨틱이라 ct.ThrowIfCancellationRequested()로 바로 빠져나온다.
    /// </summary>
    public class FactoryProcess
    {
        private static readonly TimeSpan TickInterval = TimeSpan.FromMilliseconds(100);
        private static readonly int TicksPerCycle =
            (int)Math.Round(RobotMotionGenerator.CycleDurationSec / TickInterval.TotalSeconds); // 105

        public string Name { get; }
        private readonly string robotId;
        private readonly int repeatCount;
        private readonly Network network;
        private readonly RobotMotionGenerator generator = new();

        public FactoryProcess(string robotId, string name, int repeatCount, Network network)
        {
            this.robotId = robotId;
            Name = name;
            this.repeatCount = repeatCount;
            this.network = network;
        }

        public async Task RunAsync(CancellationToken ct)
        {
            using var timer = new PeriodicTimer(TickInterval);

            for (int cycle = 1; cycle <= repeatCount; cycle++)
            {
                int lastDecile = -1;

                for (int tick = 0; tick <= TicksPerCycle; tick++)
                {
                    ct.ThrowIfCancellationRequested();

                    double elapsedSec = tick * TickInterval.TotalSeconds;
                    var (angles, tool) = generator.GetCurrentPose(elapsedSec);
                    double progress = generator.GetProgressPercent(elapsedSec);

                    await network.EnqueueAnglesAsync(robotId, Name, angles, tool, elapsedSec);

                    // PROGRESS는 10% 구간을 새로 넘어설 때만 송신
                    int decile = (int)(progress / 10.0);
                    if (decile != lastDecile)
                    {
                        lastDecile = decile;
                        await network.EnqueueProgressAsync(robotId, Name, progress);
                    }

                    if (tick < TicksPerCycle)
                    {
                        if (!await timer.WaitForNextTickAsync(ct))
                            return; // 타이머 자체가 중단됨 (ct 취소 등)
                    }
                }

                await network.EnqueueDoneAsync(robotId, Name, RobotMotionGenerator.CycleDurationSec, isLastCycle: cycle == repeatCount);
                Console.WriteLine($"[{Name}] 사이클 {cycle}/{repeatCount} 완료");
            }

            Console.WriteLine($"[{Name}] 전체 작업 완료 ({repeatCount}회)");
        }
    }
}
