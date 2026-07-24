using System;

namespace RobotSimulator
{
    // CsharpNetWorkServer/Shared/Config.cs의 DB 접속 정보 관례를 따르되, 로봇 쪽은 별도 DB로 분리.
    // 비밀번호는 코드에 하드코딩하지 않고 환경변수(ROBOT_DB_PASSWORD)로 받는다 — 이 저장소를
    // Git/GitHub에 올릴 때 실제 자격증명이 커밋에 남지 않도록.
    public class DbConfig
    {
        public const string DbHost = "127.0.0.1";
        public const string DbUser = "root";
        public const string DbName = "RobotFactoryDB";

        public string DbServerConnectionString { get; }
        public string DbConnectionString { get; }

        public DbConfig()
        {
            string password = Environment.GetEnvironmentVariable("ROBOT_DB_PASSWORD")
                ?? throw new InvalidOperationException(
                    "환경변수 ROBOT_DB_PASSWORD가 설정되지 않았습니다. 예: export ROBOT_DB_PASSWORD=1234");

            DbServerConnectionString = $"Server={DbHost};User ID={DbUser};Password={password};";
            DbConnectionString = $"Server={DbHost};User ID={DbUser};Password={password};Database={DbName};";
        }
    }
}
