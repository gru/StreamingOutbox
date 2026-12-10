using System.Globalization;
using System.Text;
using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class WalMessagesDeliveryTests(IntegrationFixture fixture)
{
    [Fact]
    public async Task WalMessages_ProductionSqlScript_DeliversSingleAndBatchOverEmptyPublicationUnderLeastPrivilegeRoles()
    {
        var writerPassword = "it_wal_writer_pwd_123";
        var replPassword = "it_wal_repl_pwd_123";
        await EnsureLeastPrivilegeRolesAndSchemaAsync(writerPassword, replPassword);
        await ApplyWalInitScriptAsync();

        var baseConnString = fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection).Value.ConnectionString;
        var replConnString = new NpgsqlConnectionStringBuilder(baseConnString)
        {
            Username = "sys_replication",
            Password = replPassword,
        }.ConnectionString;
        var writerConnString = new NpgsqlConnectionStringBuilder(baseConnString)
        {
            Username = "sys_writer",
            Password = writerPassword,
        }.ConnectionString;

        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateLogicalSlotAsync(slotName, "pgoutput", failover: true);
        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replPostgresOptions = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));

        // 1. Проверяем, что PublicationVerifier принимает пустую outbox_wal_publication под sys_replication
        var verifier = new PublicationVerifier(
            replPostgresOptions,
            replicationOptions,
            NullLogger<PublicationVerifier>.Instance);
        await verifier.VerifyAsync(CancellationToken.None);

        // 2. Пишем сообщения от имени бесправной роли sys_writer через функции 04-wal-messages.sql
        await using (var writerConn = new NpgsqlConnection(writerConnString))
        {
            await writerConn.OpenAsync();

            // 2a. Одиночное 1-к-1 сообщение через outbox.emit_message (PL/pgSQL OBX v1)
            await using (var singleCmd = new NpgsqlCommand(
                "SELECT outbox.emit_message($1, $2, $3, '{\"x-src\":\"pg\"}', 2, 'cluster-a', now(), $4)",
                writerConn))
            {
                singleCmd.Parameters.Add(new() { Value = eventsTopic });
                singleCmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes("sql-key-1") });
                singleCmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes("{\"origin\":\"plpgsql\",\"value\":42}") });
                singleCmd.Parameters.Add(new() { Value = prefix });
                var emittedId = Convert.ToInt64(await singleCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
                emittedId.ShouldBeGreaterThan(0);
            }

            // 2b. Откаченная транзакция — не должна попасть в Kafka
            await using (var tx = await writerConn.BeginTransactionAsync())
            {
                await using var rollbackCmd = new NpgsqlCommand(
                    "SELECT outbox.emit_message($1, $2, $3, '{}', NULL, NULL, now(), $4)",
                    writerConn,
                    tx);
                rollbackCmd.Parameters.Add(new() { Value = eventsTopic });
                rollbackCmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes("rolled-back") });
                rollbackCmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes("{\"rolledBack\":true}") });
                rollbackCmd.Parameters.Add(new() { Value = prefix });
                await rollbackCmd.ExecuteScalarAsync();
                await tx.RollbackAsync();
            }

            // 2c. Чужой префикс и нетранзакционное сообщение — должны безопасно вычитаться без поломки протокола
            await fixture.ExecuteAsync("SELECT pg_logical_emit_message(true, 'foreign_prefix', '\\xdeadbeef'::bytea)");
            await fixture.ExecuteAsync("SELECT pg_logical_emit_message(false, $1, '\\x010203'::bytea)", prefix);

            // 2d. Пакетный кадр из 5 сообщений через outbox.emit_frame (WalOutboxFrameCodec.Encode)
            var batchMessages = Enumerable.Range(1, 5).Select(i => new OutboxMessage
            {
                Id = 2000 + i,
                Topic = eventsTopic,
                Key = Encoding.UTF8.GetBytes($"batch-key-{i}"),
                Body = Encoding.UTF8.GetBytes($"{{\"seq\":{i}}}"),
                Headers = $"{{\"n\":\"{i}\"}}",
                Partition = i % 3,
                CreatedAt = DateTime.UtcNow,
            }).ToArray();

            await using (var frameCmd = new NpgsqlCommand("SELECT outbox.emit_frame($1, $2)", writerConn))
            {
                frameCmd.Parameters.Add(new() { Value = WalOutboxFrameCodec.Encode(batchMessages) });
                frameCmd.Parameters.Add(new() { Value = prefix });
                await frameCmd.ExecuteScalarAsync();
            }
        }

        // 3. Читаем слот от имени sys_replication и доставляем в Kafka
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var processorOptions = Options.Create(new ProcessorOptions { CheckpointIntervalSeconds = 1, HeartbeatIntervalSeconds = 3600 });
        var reader = new OutboxSlotReader(
            replPostgresOptions,
            replicationOptions,
            storageOptions,
            processorOptions,
            fixture.CreateHeartbeat(slotName, storageOptions, processorOptions, replPostgresOptions),
            progress,
            TimeProvider.System,
            metrics,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxSlotReader>.Instance);

        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var checkpointStore = new CheckpointStore(
            fixture.TransactionalProducer,
            kafkaOptions,
            replicationOptions,
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
        var publisher = new OutboxPublisher(
            fixture.TransactionalProducer,
            Options.Create(new ProcessorOptions { BatchSize = 50, CheckpointIntervalSeconds = 1 }),
            TimeProvider.System,
            metrics,
            progress,
            checkpointStore,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxPublisher>.Instance);

        await RunPipelineUntilDeliveredAsync(reader, publisher, progress, registry, slotName, expectedCount: 6);

        var consumed = fixture.ConsumeTopic(eventsTopic, expected: 6, idleWindow: TimeSpan.FromSeconds(2));
        consumed.Count.ShouldBe(6);

        var bodies = consumed.Select(c => Encoding.UTF8.GetString(c.Message.Value)).ToHashSet();
        bodies.ShouldContain("{\"origin\":\"plpgsql\",\"value\":42}");
        bodies.ShouldNotContain("{\"rolledBack\":true}");
        for (var i = 1; i <= 5; i++)
        {
            bodies.ShouldContain($"{{\"seq\":{i}}}");
        }

        var sqlRecord = consumed.Single(c => Encoding.UTF8.GetString(c.Message.Key) == "sql-key-1");
        sqlRecord.Partition.Value.ShouldBe(2);
        Encoding.UTF8.GetString(sqlRecord.Message.Headers.GetLastBytes("x-src")).ShouldBe("pg");
    }

    [Fact]
    public async Task Heartbeat_UnderReplicationRole_AdvancesSlotWithoutPublishing()
    {
        var replPassword = "it_wal_repl_pwd_123";
        await EnsureLeastPrivilegeRolesAndSchemaAsync("it_wal_writer_pwd_123", replPassword);

        var baseConnString = fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection).Value.ConnectionString;
        var replPostgresOptions = Options.Create(new PostgresOptions
        {
            ConnectionString = new NpgsqlConnectionStringBuilder(baseConnString)
            {
                Username = "sys_replication",
                Password = replPassword,
            }.ConnectionString,
        });

        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName, "pgoutput", failover: true);
        var confirmedBefore = LsnText.TryParse((await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn);
        confirmedBefore.ShouldNotBeNull();
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", publicationName));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 1,
            RetryDelaySeconds = 1,
        });

        // и чтение, и отправка heartbeat — от роли без прав сверх REPLICATION и CONNECT
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var emitterLogger = new RecordingLogger<OutboxHeartbeatEmitter>();
        var storageOptions = Options.Create(new OutboxStorageOptions { WalMessagePrefix = IntegrationFixture.NewName() });
        var reader = new OutboxSlotReader(
            replPostgresOptions,
            replicationOptions,
            storageOptions,
            processorOptions,
            new OutboxHeartbeatEmitter(replPostgresOptions, replicationOptions, storageOptions, processorOptions, TimeProvider.System, emitterLogger),
            progress,
            TimeProvider.System,
            metrics,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxSlotReader>.Instance);
        var checkpointStore = new CheckpointStore(
            fixture.TransactionalProducer,
            fixture.BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic)),
            replicationOptions,
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
        var publisher = new OutboxPublisher(
            fixture.TransactionalProducer,
            processorOptions,
            TimeProvider.System,
            metrics,
            progress,
            checkpointStore,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxPublisher>.Instance);

        await RunPipelineUntilMetricAsync(reader, publisher, progress, registry, slotName, "outbox_heartbeats_total", expected: 2);

        var text = await MetricsExport.ExportAsync(registry);
        MetricsExport.ReadValue(text, "outbox_processor_sent_messages_total", slotName).ShouldBeNull();
        emitterLogger.Entries.ShouldNotContain(entry => entry.Level >= LogLevel.Warning);

        // без пула: после остановки эмиттер не оставляет соединений к PostgreSQL
        // (стартовые проверки под этой же ролью пул сохраняют — их сессии не считаются)
        var noConnections = await Wait.UntilAsync(async () => (await fixture.QueryAsync(
            "SELECT count(*) FROM pg_stat_activity WHERE usename = 'sys_replication' AND query LIKE '%pg_logical_emit_message%'",
            reader => reader.GetInt64(0))).Single() == 0, TimeSpan.FromSeconds(10));
        noConnections.ShouldBeTrue();

        var confirmed = await Wait.UntilAsync(async () =>
            LsnText.TryParse((await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn) > confirmedBefore,
            TimeSpan.FromSeconds(30));
        confirmed.ShouldBeTrue();
    }

    private async Task EnsureLeastPrivilegeRolesAndSchemaAsync(string writerPassword, string replPassword)
    {
        await fixture.ExecuteAsync(
            "DO $$ BEGIN " +
            $"IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sys_writer') THEN CREATE ROLE sys_writer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD '{writerPassword}'; ELSE ALTER ROLE sys_writer PASSWORD '{writerPassword}'; END IF; " +
            $"IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sys_replication') THEN CREATE ROLE sys_replication LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE REPLICATION NOINHERIT PASSWORD '{replPassword}'; ELSE ALTER ROLE sys_replication PASSWORD '{replPassword}'; END IF; " +
            "END $$;");

        await fixture.ExecuteAsync("CREATE SCHEMA IF NOT EXISTS outbox");
        await fixture.ExecuteAsync("REVOKE ALL ON SCHEMA outbox FROM PUBLIC");
        await fixture.ExecuteAsync("GRANT CONNECT ON DATABASE outbox TO sys_writer, sys_replication");
        await fixture.ExecuteAsync("GRANT USAGE ON SCHEMA outbox TO sys_writer");
    }

    private async Task ApplyWalInitScriptAsync()
    {
        var scriptPath = FindInitScriptPath();
        var lines = await File.ReadAllLinesAsync(scriptPath);

        var sqlBuffer = new StringBuilder();
        foreach (var rawLine in lines)
        {
            var trimmed = rawLine.Trim();
            if (trimmed.StartsWith(@"\connect", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (trimmed.EndsWith(@"\gexec", StringComparison.OrdinalIgnoreCase))
            {
                var selectLine = rawLine[..rawLine.LastIndexOf(@"\gexec", StringComparison.OrdinalIgnoreCase)];
                sqlBuffer.AppendLine(selectLine);
                var queryText = sqlBuffer.ToString().Trim();
                sqlBuffer.Clear();

                var statements = await fixture.QueryAsync(queryText, r => r.GetString(0));
                foreach (var statement in statements)
                {
                    if (!string.IsNullOrWhiteSpace(statement))
                    {
                        await fixture.ExecuteAsync(statement);
                    }
                }

                continue;
            }

            if (trimmed.StartsWith("SELECT ", StringComparison.OrdinalIgnoreCase)
                && sqlBuffer.Length > 0
                && !sqlBuffer.ToString().Contains("$$", StringComparison.Ordinal))
            {
                await ExecuteIfNotBlankAsync(sqlBuffer.ToString());
                sqlBuffer.Clear();
            }

            sqlBuffer.AppendLine(rawLine);

            if (trimmed.Equals("$$;", StringComparison.Ordinal))
            {
                await ExecuteIfNotBlankAsync(sqlBuffer.ToString());
                sqlBuffer.Clear();
            }
        }

        await ExecuteIfNotBlankAsync(sqlBuffer.ToString());
    }

    private async Task ExecuteIfNotBlankAsync(string sql)
    {
        var cleaned = string.Join(
            '\n',
            sql.Split('\n').Where(l => !l.TrimStart().StartsWith("--", StringComparison.Ordinal))).Trim();
        if (!string.IsNullOrWhiteSpace(cleaned))
        {
            await fixture.ExecuteAsync(cleaned);
        }
    }

    private static string FindInitScriptPath()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, "infrastructure", "postgres", "init", "04-wal-messages.sql");
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException("Не найден скрипт infrastructure/postgres/init/04-wal-messages.sql от каталога тестов.");
    }

    private static Task RunPipelineUntilDeliveredAsync(
        OutboxSlotReader reader,
        OutboxPublisher publisher,
        ReplicationProgress progress,
        CollectorRegistry registry,
        string slotName,
        int expectedCount) =>
        RunPipelineUntilMetricAsync(reader, publisher, progress, registry, slotName, "outbox_processor_sent_messages_total", expectedCount);

    private static async Task RunPipelineUntilMetricAsync(
        OutboxSlotReader reader,
        OutboxPublisher publisher,
        ReplicationProgress progress,
        CollectorRegistry registry,
        string slotName,
        string metric,
        double expected)
    {
        var channel = Channel.CreateBounded<OutboxMessage>(128);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var readTask = reader.ReadAsync(channel.Writer, cts.Token);
        var publishTask = publisher.PublishAsync(channel.Reader, CancellationToken.None);

        var ok = await Wait.UntilAsync(async () =>
        {
            if (progress.CheckpointedPosition == 0)
            {
                return false;
            }

            var exported = await MetricsExport.ExportAsync(registry);
            return MetricsExport.ReadValue(exported, metric, slotName) >= expected;
        }, TimeSpan.FromSeconds(35));
        ok.ShouldBeTrue($"метрика {metric} не достигла {expected} за отведённый таймаут");

        await cts.CancelAsync();
        await readTask;
        channel.Writer.TryComplete();
        await publishTask;
    }
}
