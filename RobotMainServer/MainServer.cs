using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using MySqlConnector;

namespace RobotSimulator
{
    /// <summary>
    /// CsharpNetWorkServer/MainServer/MainServer.cs를 참조해 새로 작성.
    /// DB 저장은 collected_readings/anomaly_alerts 두 테이블로 분리했고(EnsureDatabaseAsync 등),
    /// 네트워크 수신도 문서(server_roles.md)의 "물리적으로 분리된 채널" 취지에 맞춰
    /// 배치 포트(DataCollectServer의 정상 배치)와 알림 포트(이상 감지 알림)를 완전히 별도로 둔다.
    /// </summary>
    public class RobotMainServer
    {
        private readonly DbConfig config;
        private readonly IPEndPoint batchEndPoint;
        private readonly IPEndPoint alertEndPoint;
        private readonly IPEndPoint pingPongAdminEndPoint;
        private readonly Socket batchListenSocket;
        private readonly Socket alertListenSocket;
        private readonly Socket pingPongAdminSocket;

        public RobotMainServer(DbConfig config, IPEndPoint batchEndPoint, IPEndPoint alertEndPoint, IPEndPoint pingPongAdminEndPoint)
        {
            this.config = config;
            this.batchEndPoint = batchEndPoint;
            this.alertEndPoint = alertEndPoint;
            this.pingPongAdminEndPoint = pingPongAdminEndPoint;
            batchListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            alertListenSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            pingPongAdminSocket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        }

        public async Task StartAsync(CancellationToken ct = default)
        {
            await pingPongAdminSocket.ConnectAsync(pingPongAdminEndPoint, ct);
            pingPongAdminSocket.NoDelay = true;
            Console.WriteLine($"[RobotMainServer] PingPongServer 연결 성공(관리자) — {pingPongAdminEndPoint}");

            batchListenSocket.Bind(batchEndPoint);
            batchListenSocket.Listen(10);
            Console.WriteLine($"[RobotMainServer] {batchEndPoint} 에서 DataCollectServer(배치) 연결 대기 중...");

            alertListenSocket.Bind(alertEndPoint);
            alertListenSocket.Listen(10);
            Console.WriteLine($"[RobotMainServer] {alertEndPoint} 에서 DataCollectServer(알림) 연결 대기 중...");

            try
            {
                await Task.WhenAll(BatchAcceptLoopAsync(ct), AlertAcceptLoopAsync(ct));
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotMainServer] 종료");
            }
            finally
            {
                batchListenSocket.Close();
                alertListenSocket.Close();
                pingPongAdminSocket.Close();
            }
        }

        // ─── 배치(정상 데이터) 연결 ───
        private async Task BatchAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await batchListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotMainServer] DataCollectServer 연결(배치) — {client.RemoteEndPoint}");
                    _ = HandleBatchClientAsync(client, ct);
                }
            }
            catch (OperationCanceledException) { }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotMainServer] Accept 오류(배치) — {ex.SocketErrorCode}");
            }
        }

        private async Task HandleBatchClientAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(client, ct);
                    try
                    {
                        if (type != RobotMessageType.DataSend)
                        {
                            Console.WriteLine($"[RobotMainServer] 배치 연결에서 예상치 못한 타입 — {type}");
                            continue;
                        }

                        var batch = JsonSerializer.Deserialize<BatchPayload>(body.Span);
                        if (batch is null || batch.Items.Count == 0) continue;

                        int inserted = await SaveReadingsAsync(batch.Items);
                        Console.WriteLine($"[RobotMainServer] DB 저장(collected_readings) — {inserted}건");
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotMainServer] 배치 연결 처리 종료");
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[RobotMainServer] 배치 연결 끊김 — {ex.Message}");
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotMainServer] 소켓 오류(배치) — {ex.SocketErrorCode}");
            }
            finally
            {
                client.Close();
            }
        }

        // ─── 알림(이상 감지) 연결 — 배치와 물리적으로 분리 ───
        private async Task AlertAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    Socket client = await alertListenSocket.AcceptAsync(ct);
                    client.NoDelay = true;
                    Console.WriteLine($"[RobotMainServer] DataCollectServer 연결(알림) — {client.RemoteEndPoint}");
                    _ = HandleAlertClientAsync(client, ct);
                }
            }
            catch (OperationCanceledException) { }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotMainServer] Accept 오류(알림) — {ex.SocketErrorCode}");
            }
        }

        private async Task HandleAlertClientAsync(Socket client, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var (type, rented, body) = await RobotProtocols.RecvMessageAsync(client, ct);
                    try
                    {
                        if (type != RobotMessageType.EvtAlert)
                        {
                            Console.WriteLine($"[RobotMainServer] 알림 연결에서 예상치 못한 타입 — {type}");
                            continue;
                        }

                        var alert = JsonSerializer.Deserialize<AlertPayload>(body.Span);
                        if (alert is null) continue;

                        await SaveAlertAsync(alert.RobotId, alert.ProcessName, alert.AlertType, alert.Message);
                        Console.WriteLine($"[RobotMainServer][ALERT] DB 저장(anomaly_alerts) — robot_id={alert.RobotId} {alert.ProcessName}: {alert.AlertType}");

                        // ─── 판단: 이상 알림을 받으면 해당 프로세스를 정지시킨다 ───
                        await JudgeAndRelayStopAsync(alert.RobotId, alert.ProcessName, alert.AlertType, ct);
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(rented);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[RobotMainServer] 알림 연결 처리 종료");
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[RobotMainServer] 알림 연결 끊김 — {ex.Message}");
            }
            catch (SocketException ex)
            {
                Console.WriteLine($"[RobotMainServer] 소켓 오류(알림) — {ex.SocketErrorCode}");
            }
            finally
            {
                client.Close();
            }
        }

        // ─── 판단: DataCollectServer의 이상 알림을 근거로 정지 명령을 내릴지 결정 ───
        // 문서(server_roles.md)의 "MainServer가 판단 후 PingPongServer에 정지 명령" 단계.
        // 지금 판단 기준은 단순하다 — STATUS_UPDATE_TIMEOUT/PROGRESS_TIMEOUT 둘 다, 해당 프로세스(라인)만
        // 정지시킨다(로봇 전체가 아니라 그 라인만 — 다른 라인은 멀쩡할 수 있으므로 영향 범위를 최소화).
        // DataCollectServer의 알림 dedup(statusAlerted/progressAlerted) 덕분에 같은 이상에 대해 여러 번
        // 정지 명령이 중복 전송되지는 않는다.
        private async Task JudgeAndRelayStopAsync(string robotId, string processName, string alertType, CancellationToken ct)
        {
            await RobotProtocols.SendMessageAsync(pingPongAdminSocket, RobotMessageType.CmdStop,
                new StopPayload { RobotId = robotId, ProcessName = processName }, ct);

            Console.WriteLine($"[RobotMainServer][판단] {alertType} 감지 → robot_id={robotId} {processName} 정지 명령 전송");
        }

        // ─── DB 초기화 — 데이터베이스/테이블 생성 ────────────
        public async Task EnsureDatabaseAsync()
        {
            await using (var conn = new MySqlConnection(config.DbServerConnectionString))
            {
                await conn.OpenAsync();
                await using var cmd = new MySqlCommand(
                    $"CREATE DATABASE IF NOT EXISTS `{DbConfig.DbName}` CHARACTER SET utf8mb4;", conn);
                await cmd.ExecuteNonQueryAsync();
            }

            await using (var conn = new MySqlConnection(config.DbConnectionString))
            {
                await conn.OpenAsync();

                const string createReadings = @"
                    CREATE TABLE IF NOT EXISTS collected_readings (
                        id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                        robot_id      VARCHAR(64) NOT NULL DEFAULT '',
                        process_name  VARCHAR(64) NOT NULL,
                        kind          VARCHAR(32) NOT NULL,
                        payload       JSON NOT NULL,
                        received_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                        INDEX idx_process_time (process_name, received_at)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;";
                await using var cmd1 = new MySqlCommand(createReadings, conn);
                await cmd1.ExecuteNonQueryAsync();

                const string createAlerts = @"
                    CREATE TABLE IF NOT EXISTS anomaly_alerts (
                        id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                        robot_id      VARCHAR(64) NOT NULL DEFAULT '',
                        process_name  VARCHAR(64) NOT NULL,
                        alert_type    VARCHAR(64) NOT NULL,
                        message       VARCHAR(255) NOT NULL,
                        received_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;";
                await using var cmd2 = new MySqlCommand(createAlerts, conn);
                await cmd2.ExecuteNonQueryAsync();

                // 이미 만들어져 있던(로봇 wiring 이전) 테이블에도 robot_id 컬럼을 추가.
                // MySQL(MariaDB와 달리)은 ADD COLUMN IF NOT EXISTS를 지원하지 않으므로
                // INFORMATION_SCHEMA로 존재 여부를 먼저 확인한다.
                await AddColumnIfMissingAsync(conn, "collected_readings", "robot_id",
                    "robot_id VARCHAR(64) NOT NULL DEFAULT '' AFTER id");
                await AddColumnIfMissingAsync(conn, "anomaly_alerts", "robot_id",
                    "robot_id VARCHAR(64) NOT NULL DEFAULT '' AFTER id");
            }

            Console.WriteLine($"[RobotMainServer] DB 준비 완료 — {DbConfig.DbName}.collected_readings / anomaly_alerts");
        }

        private static async Task AddColumnIfMissingAsync(MySqlConnection conn, string table, string column, string addColumnClause)
        {
            const string checkSql = @"
                SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = @table AND COLUMN_NAME = @column;";
            await using var checkCmd = new MySqlCommand(checkSql, conn);
            checkCmd.Parameters.AddWithValue("@table", table);
            checkCmd.Parameters.AddWithValue("@column", column);
            long existing = (long)(await checkCmd.ExecuteScalarAsync() ?? 0L);
            if (existing > 0) return;

            await using var alterCmd = new MySqlCommand($"ALTER TABLE `{table}` ADD COLUMN {addColumnClause};", conn);
            await alterCmd.ExecuteNonQueryAsync();
        }

        // DataCollectServer가 보낸 정상 배치(QueueItemPayload 목록)를 collected_readings에 저장.
        public async Task<int> SaveReadingsAsync(List<QueueItemPayload> batch)
        {
            await using var conn = new MySqlConnection(config.DbConnectionString);
            await conn.OpenAsync();

            const string insertSql = @"
                INSERT INTO collected_readings (robot_id, process_name, kind, payload)
                VALUES (@robot, @process, @kind, @payload);";

            int inserted = 0;
            foreach (var item in batch)
            {
                var (robotId, processName) = ExtractIdentity(item.DataJson);

                await using var cmd = new MySqlCommand(insertSql, conn);
                cmd.Parameters.AddWithValue("@robot", robotId);
                cmd.Parameters.AddWithValue("@process", processName);
                cmd.Parameters.AddWithValue("@kind", item.Kind.ToString());
                cmd.Parameters.AddWithValue("@payload", item.DataJson);
                await cmd.ExecuteNonQueryAsync();
                inserted++;
            }

            return inserted;
        }

        // DataCollectServer가 보낸 이상 알림을 anomaly_alerts에 저장 — 배치 테이블과 물리적으로 분리.
        public async Task SaveAlertAsync(string robotId, string processName, string alertType, string message)
        {
            await using var conn = new MySqlConnection(config.DbConnectionString);
            await conn.OpenAsync();

            const string insertSql = @"
                INSERT INTO anomaly_alerts (robot_id, process_name, alert_type, message)
                VALUES (@robot, @process, @type, @message);";

            await using var cmd = new MySqlCommand(insertSql, conn);
            cmd.Parameters.AddWithValue("@robot", robotId);
            cmd.Parameters.AddWithValue("@process", processName);
            cmd.Parameters.AddWithValue("@type", alertType);
            cmd.Parameters.AddWithValue("@message", message);
            await cmd.ExecuteNonQueryAsync();
        }

        // AnglesPayload/ProgressPayload/DonePayload가 전부 RobotId/ProcessName 필드를 공통으로 가지므로,
        // Kind를 가리지 않고 이 최소 shape으로만 역직렬화해서 뽑아낸다.
        private static (string RobotId, string ProcessName) ExtractIdentity(string dataJson)
        {
            try
            {
                var minimal = JsonSerializer.Deserialize<IdentityOnly>(dataJson);
                return (minimal?.RobotId ?? "(unknown)", minimal?.ProcessName ?? "(unknown)");
            }
            catch (JsonException)
            {
                return ("(unknown)", "(unknown)");
            }
        }

        private class IdentityOnly
        {
            public string RobotId { get; set; } = string.Empty;
            public string ProcessName { get; set; } = string.Empty;
        }
    }
}
