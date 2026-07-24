using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace RobotSimulator
{
    /// <summary>
    /// server_roles.md §4(Camera Server): 카메라로부터 영상을 받아 1초 주기로 이미지로 변환,
    /// DataCollectServer로 전달. 문서는 "UDP로 수신"을 가정하지만, 이 환경엔 원격 카메라 하드웨어가
    /// 아니라 이 머신에 직결된 로지텍 웹캠(/dev/video0)이 있어서, v4l2-ctl로 로컬 V4L2 장치를
    /// 직접 캡처하는 방식으로 구현했다(실제 원격 UDP 스트리밍 카메라가 생기면 CaptureFrameAsync만 교체하면 됨).
    /// </summary>
    public class RobotCameraServer
    {
        private static readonly TimeSpan CaptureInterval = TimeSpan.FromSeconds(1);

        private readonly string device;
        private readonly int width;
        private readonly int height;
        private readonly IPEndPoint dataCollectServerEndPoint;
        private readonly Socket socket;

        public RobotCameraServer(string device, int width, int height, IPEndPoint dataCollectServerEndPoint)
        {
            this.device = device;
            this.width = width;
            this.height = height;
            this.dataCollectServerEndPoint = dataCollectServerEndPoint;
            socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        }

        public async Task RunAsync(CancellationToken ct = default)
        {
            await socket.ConnectAsync(dataCollectServerEndPoint, ct);
            socket.NoDelay = true;
            Console.WriteLine($"[RobotCameraServer] DataCollectServer 연결 성공(CameraChannel) — {dataCollectServerEndPoint}");
            Console.WriteLine($"[RobotCameraServer] 장치={device} {width}x{height} MJPG, 1초 주기 캡처 시작");

            int seq = 0;
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    byte[]? jpeg = await CaptureFrameAsync(ct);
                    if (jpeg is null || jpeg.Length == 0)
                    {
                        Console.WriteLine("[RobotCameraServer] 프레임 캡처 실패 — 이번 주기 건너뜀");
                    }
                    else
                    {
                        seq++;
                        var frame = new CameraFramePayload
                        {
                            CameraId = device,
                            Width = width,
                            Height = height,
                            Format = "MJPG",
                            CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                            JpegBytes = jpeg,
                        };
                        await RobotProtocols.SendMessageAsync(socket, RobotMessageType.EvtCameraFrame, frame, ct);
                        Console.WriteLine($"[RobotCameraServer] 프레임 전송 #{seq} — {jpeg.Length}bytes");
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex) when (ex is IOException or SocketException)
                {
                    Console.WriteLine($"[RobotCameraServer] DataCollectServer 연결 끊김 — {ex.Message}");
                    break;
                }

                try
                {
                    await Task.Delay(CaptureInterval, ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }

            socket.Close();
        }

        // v4l2-ctl로 --stream-count=1 캡처를 임시 파일에 뜨고 바이트로 읽어온다.
        // (.NET에는 표준 V4L2 바인딩이 없어, 실제 캡처가 되는지 이미 검증된 v4l2-ctl을 그대로 활용)
        private async Task<byte[]?> CaptureFrameAsync(CancellationToken ct)
        {
            string tempFile = Path.Combine(Path.GetTempPath(), $"robotcam_{Guid.NewGuid():N}.jpg");
            try
            {
                var psi = new ProcessStartInfo
                {
                    FileName = "v4l2-ctl",
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                };
                psi.ArgumentList.Add("--device");
                psi.ArgumentList.Add(device);
                psi.ArgumentList.Add("--set-fmt-video");
                psi.ArgumentList.Add($"width={width},height={height},pixelformat=MJPG");
                psi.ArgumentList.Add("--stream-mmap");
                psi.ArgumentList.Add("--stream-count=1");
                psi.ArgumentList.Add("--stream-to");
                psi.ArgumentList.Add(tempFile);

                using var proc = Process.Start(psi);
                if (proc is null) return null;

                await proc.WaitForExitAsync(ct);

                if (proc.ExitCode != 0 || !File.Exists(tempFile))
                {
                    string stderr = await proc.StandardError.ReadToEndAsync(ct);
                    if (!string.IsNullOrWhiteSpace(stderr))
                        Console.WriteLine($"[RobotCameraServer] v4l2-ctl 오류 — {stderr.Trim()}");
                    return null;
                }

                return await File.ReadAllBytesAsync(tempFile, ct);
            }
            finally
            {
                if (File.Exists(tempFile))
                {
                    try { File.Delete(tempFile); } catch { /* 무시 */ }
                }
            }
        }
    }
}
