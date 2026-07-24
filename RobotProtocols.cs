using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    // CsharpServer/CsharpNetWorkServer/Shared/Protocols.cs를 복사해 로봇 도메인에 맞게 확장한 버전.
    // 프레임 구조는 동일: [4B: headerLength][headerBytes(JSON)][bodyBytes(JSON, header.TotalSize 만큼)]
    // 차이점: JsonFile(byte[] Data)로 감싸지 않고, 타입별 payload DTO를 바디에 바로 직렬화한다.

    public enum RobotMessageType
    {
        CmdStart,
        CmdStop,
        CmdPause,
        EvtAngles,
        EvtProgress,
        EvtDone,
        Ping,
        // Worker -> QueueServer: 큐에 쌓인 항목 하나를 요청/응답 (QueueServer.cs의 RequestJson/ResponseJson과 동일한 관례).
        RequestQueueItem,
        ResponseQueueItem,
        // Worker -> DataCollectServer: 배치로 묶은 항목들 전달 (Protocols.FileType.DataSend와 동일한 관례).
        DataSend,
        // Robot -> PingPongServer: 제어 채널 연결 후 최초 1회, 이 연결이 어느 robot_id인지 식별.
        Identify,
        // DataCollectServer -> MainServer: 이상 감지 알림. 배치 채널(DataSend)과 물리적으로 분리된 채널로 보낸다.
        EvtAlert,
        // CameraServer -> DataCollectServer: 카메라 프레임 하나. 로봇 데이터 채널과 물리적으로 분리된 채널로 보낸다.
        EvtCameraFrame,
    }

    public class RobotHeaderPacket
    {
        public RobotMessageType Type { get; set; }
        public long TotalSize { get; set; }
    }

    // 바디가 필요 없는 명령/하트비트(Start/Pause/Ping)에 공통으로 사용.
    public class EmptyPayload
    {
    }

    // 정지 명령. ProcessName == null이면 전체 정지, 지정하면 해당 프로세스만 정지.
    // RobotId: 관리자(→PingPongServer 방향)가 "어느 로봇"을 정지시킬지 지정할 때만 사용.
    // PingPongServer가 로봇 쪽 제어 채널로 릴레이할 때는 이미 소켓이 특정 로봇으로 고정돼 있으므로 비워둔다.
    public class StopPayload
    {
        public string? RobotId { get; set; }
        public string? ProcessName { get; set; }
    }

    // Robot -> PingPongServer: 제어 채널이 어느 robot_id에 해당하는지 식별.
    public class RobotIdentityPayload
    {
        public string RobotId { get; set; } = string.Empty;
    }

    // Server -> Client: 매 틱 관절 각도 + 툴 상태 브로드캐스트.
    // RobotId: 이 데이터를 보낸 로봇 시뮬레이터 인스턴스. ProcessName: 그 안의 어느 라인(FactoryProcess)인지.
    // 데이터 채널에도 RobotId를 실어야 DataCollectServer/MainServer가 "어느 로봇"인지 알 수 있다
    // (제어 채널의 Identify만으로는 데이터 채널 쪽에서 알 방법이 없었던 gap을 여기서 메운다).
    public class AnglesPayload
    {
        public string RobotId { get; set; } = string.Empty;
        public string ProcessName { get; set; } = string.Empty;
        public double[] Angles { get; set; } = Array.Empty<double>();
        public bool Tool { get; set; }
        public double ElapsedSec { get; set; }
    }

    // Server -> Client: 10% 단위 진행률.
    public class ProgressPayload
    {
        public string RobotId { get; set; } = string.Empty;
        public string ProcessName { get; set; } = string.Empty;
        public double Percent { get; set; }
    }

    // Server -> Client: 사이클 종료 알림.
    // IsLastCycle: 이 프로세스에 배정된 반복 횟수(5회/7회)를 전부 채운 마지막 사이클인지 여부.
    // true면 이 프로세스는 더 이상 어떤 텔레메트리도 보내지 않는다(정상 종료) — DataCollectServer가
    // 이후 STATUS_UPDATE/PROGRESS 타임아웃 검사 대상에서 빼는 데 사용한다(정상 종료를 고장으로 오탐 방지).
    public class DonePayload
    {
        public string RobotId { get; set; } = string.Empty;
        public string ProcessName { get; set; } = string.Empty;
        public double ElapsedSec { get; set; }
        public bool IsLastCycle { get; set; }
    }

    // QueueServer의 세 Channel(Angles/Progress/Done) 중 어느 것에서 꺼낸 항목인지 구분.
    // None == 세 채널 모두 비어있었음 (WorkerServer.cs의 "Data.Length == 0" 빈 응답과 동일한 관례).
    public enum QueueItemKind
    {
        None,
        Angles,
        Progress,
        Done,
    }

    // QueueServer -> Worker: 큐에서 꺼낸 항목 하나. Kind에 따라 DataJson을 AnglesPayload/ProgressPayload/DonePayload로 역직렬화.
    public class QueueItemPayload
    {
        public QueueItemKind Kind { get; set; } = QueueItemKind.None;
        public string DataJson { get; set; } = string.Empty;
    }

    // Worker -> DataCollectServer: 50건(또는 종료 시 남은 만큼) 모은 배치.
    public class BatchPayload
    {
        public List<QueueItemPayload> Items { get; set; } = new();
    }

    // DataCollectServer -> MainServer: 이상 감지 알림 하나.
    // RobotId: AnglesPayload/ProgressPayload/DonePayload에서 그대로 전달돼 온 값 — MainServer가
    // PingPongServer에 정지 명령을 보낼 때 "어느 로봇"인지 정확히 지정할 수 있게 한다.
    public class AlertPayload
    {
        public string RobotId { get; set; } = string.Empty;
        public string ProcessName { get; set; } = string.Empty;
        public string AlertType { get; set; } = string.Empty;
        public string Message { get; set; } = string.Empty;
    }

    // CameraServer -> DataCollectServer: 1초 주기로 변환된 카메라 프레임 하나.
    // 로봇 텔레메트리(AnglesPayload 등)와는 성격이 다른 비정형 스트림이라 별도 채널(CameraChannel)로 보낸다.
    public class CameraFramePayload
    {
        public string CameraId { get; set; } = string.Empty;
        public int Width { get; set; }
        public int Height { get; set; }
        public string Format { get; set; } = string.Empty; // 예: "MJPG"
        public long CapturedAtUnixMs { get; set; }
        public byte[] JpegBytes { get; set; } = Array.Empty<byte>(); // System.Text.Json이 byte[]를 base64로 직렬화
    }

    public static class RobotProtocols
    {
        // ct를 실제 Socket.SendAsync/ReceiveAsync에 넘겨야 취소 시 블로킹된 I/O가 즉시 풀린다.
        // (넘기지 않으면 cts.Cancel()을 해도 상대가 뭔가 보내거나 연결을 끊을 때까지 무한 대기하게 됨)
        public static async Task SendAll(Socket connect, Memory<byte> data, CancellationToken ct = default)
        {
            while (!data.IsEmpty)
            {
                int sent = await connect.SendAsync(data, SocketFlags.None, ct);
                data = data[sent..];
            }
        }

        public static async Task<(byte[] RentedArray, Memory<byte> Data)> RecvExact(Socket connect, int size, CancellationToken ct = default)
        {
            byte[] rentBuf = ArrayPool<byte>.Shared.Rent(size);
            Memory<byte> mem = rentBuf.AsMemory(0, size);
            int received = 0;

            while (received < size)
            {
                int read = await connect.ReceiveAsync(mem[received..], SocketFlags.None, ct);
                if (read == 0)
                    throw new IOException("연결이 끊겼습니다.");
                received += read;
            }
            return (rentBuf, mem);
        }

        /// <summary>
        /// 타입 + payload를 [headerLength][header][body] 프레임으로 직렬화해 전송한다.
        /// </summary>
        public static async Task SendMessageAsync<T>(Socket connect, RobotMessageType type, T payload, CancellationToken ct = default)
        {
            byte[] bodyBytes = JsonSerializer.SerializeToUtf8Bytes(payload);
            var header = new RobotHeaderPacket { Type = type, TotalSize = bodyBytes.Length };
            byte[] headerBytes = JsonSerializer.SerializeToUtf8Bytes(header);

            int totalSize = 4 + headerBytes.Length + bodyBytes.Length;
            byte[] rentBuf = ArrayPool<byte>.Shared.Rent(totalSize);
            try
            {
                Memory<byte> mem = rentBuf;
                BitConverter.GetBytes(headerBytes.Length).CopyTo(mem.Span);
                headerBytes.CopyTo(mem[4..].Span);
                bodyBytes.CopyTo(mem[(4 + headerBytes.Length)..].Span);
                await SendAll(connect, mem[..totalSize], ct);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rentBuf);
            }
        }

        // 바디가 없는 명령/하트비트(Start/Pause/Ping) 전송용 편의 메서드.
        public static Task SendCommandAsync(Socket connect, RobotMessageType type, CancellationToken ct = default)
            => SendMessageAsync(connect, type, new EmptyPayload(), ct);

        // 정지 명령 전송용 편의 메서드. processName == null이면 전체 정지.
        public static Task SendStopAsync(Socket connect, string? processName, CancellationToken ct = default)
            => SendMessageAsync(connect, RobotMessageType.CmdStop, new StopPayload { ProcessName = processName }, ct);

        /// <summary>
        /// 프레임 하나를 수신해 (Type, 대여한 버퍼, 바디 Memory)를 반환한다.
        /// 호출자는 바디를 원하는 payload 타입으로 역직렬화한 뒤 반드시
        /// ArrayPool&lt;byte&gt;.Shared.Return(RentedArray)로 반납해야 한다.
        /// </summary>
        public static async Task<(RobotMessageType Type, byte[] RentedArray, Memory<byte> Body)> RecvMessageAsync(Socket connect, CancellationToken ct = default)
        {
            int headerLength;
            var (lenRented, lenMem) = await RecvExact(connect, 4, ct);
            try
            {
                headerLength = BitConverter.ToInt32(lenMem.Span);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(lenRented);
            }

            RobotHeaderPacket header;
            var (headerRented, headerMem) = await RecvExact(connect, headerLength, ct);
            try
            {
                header = JsonSerializer.Deserialize<RobotHeaderPacket>(headerMem.Span)
                    ?? throw new InvalidDataException("헤더 역직렬화 실패");
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(headerRented);
            }

            var (bodyRented, bodyMem) = await RecvExact(connect, (int)header.TotalSize, ct);
            return (header.Type, bodyRented, bodyMem);
        }
    }
}
