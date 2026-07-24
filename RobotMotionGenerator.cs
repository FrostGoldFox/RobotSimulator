using System;
using System.Linq;

namespace RobotSimulator
{
    /// <summary>
    /// 로봇 팔의 특정 시점(자세, waypoint)을 나타냄.
    /// J1~J6 관절 각도, 해당 자세까지의 누적 도달 시각(초), 그 시점의 툴(그리퍼) 상태를 가짐.
    /// </summary>
    public class Pose
    {
        public double[] Angles { get; set; } = new double[6]; // J1 ~ J6
        public double TimeSec { get; set; }                    // 사이클 시작(0초) 기준 누적 도달 시각
        public bool ToolState { get; set; }                    // 이 자세에서의 그리퍼 상태 (true = 파지 중)
    }

    /// <summary>
    /// 하드코딩된 자세(Pose) 시퀀스를 기반으로,
    /// 경과 시간(elapsedSec)에 따른 현재 관절 각도와 툴 상태를 선형 보간하여 계산한다.
    /// 작업 하나(1 사이클)의 전체 소요 시간은 10.5초.
    /// </summary>
    public class RobotMotionGenerator
    {
        public const double CycleDurationSec = 10.5;

        // 하드코딩된 자세 시퀀스: 접근 -> 파지 -> 들어올림 -> 회전 이동 -> 반대편 배치 -> 홈 복귀
        private static readonly Pose[] DefaultPoseSequence = new Pose[]
        {
            // 0번: 기본 자세 (홈)
            new Pose { Angles = new double[]{ 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 }, TimeSec = 0.0, ToolState = false },

            // 1번: 목표 지점 접근 (X=0, Y=15, 높이 20cm)
            new Pose { Angles = new double[]{ 90.0, 59.5, -51.3, 0.0, -98.2, 0.0 }, TimeSec = 1.5, ToolState = false },

            // 2번: 목표 지점 도달 및 파지 (X=0, Y=10, 높이 20cm)
            new Pose { Angles = new double[]{ 90.0, 90.0, -90.0, 0.0, -90.0, 0.0 }, TimeSec = 3.0, ToolState = true },

            // 3번: 파지 후 들어올려 몸통 쪽으로 당김 (X=0, Y=12)
            new Pose { Angles = new double[]{ 90.0, 35.1, -154.0, 0.0, 148.9, 0.0 }, TimeSec = 4.5, ToolState = true },

            // 4번: 배치 위치로 회전 이동 (물체를 든 채 회전)
            new Pose { Angles = new double[]{ 90.0, -43.1, 105.1, 0.0, -152.0, 0.0 }, TimeSec = 6.0, ToolState = true },

            // 5번: 베이스 180도 회전, 반대편(-Y축)으로 이동
            new Pose { Angles = new double[]{ -90.0, -43.1, 105.1, 0.0, -152.0, 0.0 }, TimeSec = 7.5, ToolState = true },

            // 6번: 반대편 목표 지점 도달 및 배치 완료 (그리퍼 오픈)
            new Pose { Angles = new double[]{ 90.0, 90.0, -90.0, 0.0, -90.0, 0.0 }, TimeSec = 9.0, ToolState = false },

            // 7번: 홈 포지션 복귀 (사이클 종료)
            new Pose { Angles = new double[]{ 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 }, TimeSec = 10.5, ToolState = false },
        };

        private readonly Pose[] poses;

        public RobotMotionGenerator(Pose[]? poseSequence = null)
        {
            poses = poseSequence ?? DefaultPoseSequence;
        }

        /// <summary>
        /// 경과 시간(elapsedSec, 0 ~ CycleDurationSec)을 받아
        /// 현재 관절 각도(J1~J6)와 툴 상태를 계산해서 반환한다.
        /// </summary>
        public (double[] angles, bool tool) GetCurrentPose(double elapsedSec)
        {
            elapsedSec = Math.Clamp(elapsedSec, 0.0, poses[^1].TimeSec);

            int idx = FindSegmentIndex(elapsedSec);
            Pose prev = poses[idx];
            Pose next = poses[idx + 1];

            double segmentDuration = next.TimeSec - prev.TimeSec;
            double ratio = segmentDuration <= 0
                ? 1.0
                : (elapsedSec - prev.TimeSec) / segmentDuration;
            ratio = Math.Clamp(ratio, 0.0, 1.0);

            double[] angles = new double[6];
            for (int j = 0; j < 6; j++)
            {
                angles[j] = prev.Angles[j] + (next.Angles[j] - prev.Angles[j]) * ratio;
            }

            // 다음 자세에 도달(ratio >= 1.0)하면 다음 자세의 툴 상태를 반영, 그 전까지는 이전 자세의 상태 유지
            bool tool = ratio >= 1.0 ? next.ToolState : prev.ToolState;

            return (angles, tool);
        }

        /// <summary>
        /// 현재 경과 시간이 속한 구간의 시작 인덱스를 찾는다. (poses[idx] ~ poses[idx+1] 구간)
        /// </summary>
        private int FindSegmentIndex(double elapsedSec)
        {
            for (int i = 0; i < poses.Length - 1; i++)
            {
                if (elapsedSec <= poses[i + 1].TimeSec)
                {
                    return i;
                }
            }
            return poses.Length - 2; // 마지막 구간
        }

        /// <summary>
        /// 진행도(%)를 계산한다. PROGRESS 이벤트(10% 단위 송신)에 사용.
        /// </summary>
        public double GetProgressPercent(double elapsedSec)
        {
            elapsedSec = Math.Clamp(elapsedSec, 0.0, CycleDurationSec);
            return elapsedSec / CycleDurationSec * 100.0;
        }
    }
}
