using System.Globalization;
using System.Text;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class PartitionBackupAndRecoveryTests(IntegrationFixture fixture)
{
    private const string WriterPassword = "it_part_writer_pwd_123";
    private const string ReplPassword = "it_part_repl_pwd_123";

    private static int NextMigrationPort = 5432;

    private long _nextExplicitId = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1000L;

    [Fact]
    public async Task PartitionLifecycle_EnsurePhysicalSealAndDrop_WorksUnderLeastPrivilegeRoles()
    {
        await EnsureRolesAndScriptsAsync();

        var (replConnString, writerConnString) = BuildRoleConnectionStrings();
        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var registryClient = new PartitionRegistryClient(replPostgres);
        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            Options.Create(new ReplicationOptions { SlotName = "it_part_sysid", PublicationName = "outbox_wal_publication" }),
            NullLogger<OutboxSlotProvisioner>.Instance);
        var (currentSysId, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(CancellationToken.None);

        // 1. Проверяем минимальные права: у sys_writer НЕТ прав на последовательность outbox.wal_messages_id_seq
        var writerHasSeqPriv = await fixture.QueryAsync(
            "SELECT has_sequence_privilege('sys_writer', 'outbox.wal_messages_id_seq', 'USAGE')",
            r => r.GetBoolean(0));
        writerHasSeqPriv.ShouldHaveSingleItem().ShouldBeFalse();

        // Предсоздание текущей и 48 будущих часовых партиций от имени бесправной роли sys_replication
        var ensured = await registryClient.EnsurePartitionsAsync(48, CancellationToken.None);
        ensured.FuturePartitionsCount.ShouldBeGreaterThanOrEqualTo(48);

        // 1b. Проверяем, что exact SQL генератора testloop/Writer (unnest + ON CONFLICT DO NOTHING без арбитра)
        //     работает под ролью sys_writer (только INSERT, без SELECT и без USAGE на sequence),
        //     а ensure_partitions (CREATE LIKE + ATTACH PARTITION) не блокируется открытой пишущей транзакцией!
        await using (var writerTxConn = new NpgsqlConnection(writerConnString))
        {
            await writerTxConn.OpenAsync();
            await using var writerTx = await writerTxConn.BeginTransactionAsync();
            var batchIds = new[]
            {
                Interlocked.Increment(ref _nextExplicitId),
                Interlocked.Increment(ref _nextExplicitId),
            };
            await using (var unnestCmd = new NpgsqlCommand(
                "INSERT INTO outbox.messages_partitioned (id, topic, key, body, headers) " +
                "SELECT * FROM unnest($1::bigint[], $2::varchar[], $3::bytea[], $4::bytea[], $5::varchar[]) " +
                "ON CONFLICT DO NOTHING",
                writerTxConn,
                writerTx))
            {
                unnestCmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = batchIds });
                unnestCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Varchar, TypedValue = ["part.seal.test", "part.seal.test"] });
                unnestCmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = ["u1"u8.ToArray(), "u2"u8.ToArray()] });
                unnestCmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = ["{\"u\":1}"u8.ToArray(), "{\"u\":2}"u8.ToArray()] });
                unnestCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Varchar, TypedValue = ["{}", "{}"] });
                await unnestCmd.ExecuteNonQueryAsync();
            }

            // Пока открытая транзакция держит RowExclusiveLock на outbox.messages_partitioned,
            // предсоздание новой 49-й будущей партиции проходит мгновенно без блокировки писателей (ATTACH PARTITION = SHARE UPDATE EXCLUSIVE).
            var ensuredDuringWrite = await registryClient.EnsurePartitionsAsync(49, CancellationToken.None);
            ensuredDuringWrite.FuturePartitionsCount.ShouldBeGreaterThanOrEqualTo(49);

            await writerTx.RollbackAsync();
        }

        // Страховочная таблица НЕ входит в publication outbox_wal_publication
        var pubTableCount = await fixture.QueryAsync(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = 'outbox_wal_publication' AND tablename = 'messages_partitioned'",
            r => r.GetInt64(0));
        pubTableCount.ShouldHaveSingleItem().ShouldBe(0);

        // 2. Создаём закрытую партицию прошлого часа (currentHour - 2h .. currentHour - 1h) для проверки физической пломбы
        var nowUtc = DateTime.UtcNow;
        var currentHour = new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Utc);
        var pastHourStart = currentHour.AddHours(-2);
        var pastHourEnd = currentHour.AddHours(-1);
        var pastPartitionName = $"messages_{pastHourStart:yyyyMMdd_HH}";

        await fixture.ExecuteAsync($"DROP TABLE IF EXISTS outbox.\"{pastPartitionName}\"");
        await fixture.ExecuteAsync($"DELETE FROM outbox.partition_registry WHERE partition_name = '{pastPartitionName}'");
        await fixture.ExecuteAsync(
            $"CREATE TABLE outbox.\"{pastPartitionName}\" PARTITION OF outbox.messages_partitioned " +
            $"FOR VALUES FROM ('{pastHourStart:yyyy-MM-dd HH:mm:ss+00}') TO ('{pastHourEnd:yyyy-MM-dd HH:mm:ss+00}')");
        await fixture.ExecuteAsync(
            $"INSERT INTO outbox.partition_registry (partition_name, hour_start, hour_end) " +
            $"VALUES ('{pastPartitionName}', '{pastHourStart:yyyy-MM-dd HH:mm:ss+00}', '{pastHourEnd:yyyy-MM-dd HH:mm:ss+00}')");

        try
        {
            await InsertBackupRowAsWriterAsync(writerConnString, "part.seal.test", "k1", pastHourStart.AddMinutes(10));

            // 3. Открытая транзакция в прошлой партиции удерживает RowExclusiveLock ->
            //    seal_closed_partitions безопасно откладывает пломбировку по lock_timeout (500ms), не блокируя текущий час!
            await using (var blockerConn = new NpgsqlConnection(writerConnString))
            {
                await blockerConn.OpenAsync();
                await using var blockerTx = await blockerConn.BeginTransactionAsync();
                await InsertBackupRowInTxAsync(blockerConn, blockerTx, "part.seal.test", "k2", pastHourStart.AddMinutes(20));

                var sealTask = registryClient.SealClosedPartitionsAsync(sealGraceMinutes: 30, CancellationToken.None);

                // Пока закрытая партиция заблокирована, активная запись в ТЕКУЩИЙ час проходит мгновенно
                await InsertBackupRowAsWriterAsync(writerConnString, "part.seal.test", "active-now", nowUtc);

                var sealedWhileBlocked = await sealTask;
                sealedWhileBlocked.ShouldBe(0);

                var sealedLsnWhileBlocked = await fixture.QueryAsync(
                    $"SELECT sealed_lsn::text FROM outbox.partition_registry WHERE partition_name = '{pastPartitionName}'",
                    r => r.IsDBNull(0) ? null : r.GetString(0));
                sealedLsnWhileBlocked.ShouldHaveSingleItem().ShouldBeNull();

                await blockerTx.CommitAsync();
            }

            // 4. После commit открытой транзакции пломбировка проходит мгновенно
            var sealedAfterCommit = await registryClient.SealClosedPartitionsAsync(sealGraceMinutes: 30, CancellationToken.None);
            sealedAfterCommit.ShouldBeGreaterThanOrEqualTo(1);

            var sealedLsnText = (await fixture.QueryAsync(
                $"SELECT sealed_lsn::text FROM outbox.partition_registry WHERE partition_name = '{pastPartitionName}'",
                r => r.IsDBNull(0) ? null : r.GetString(0))).ShouldHaveSingleItem();
            sealedLsnText.ShouldNotBeNullOrWhiteSpace();
            var sealedLsn = LsnText.TryParse(sealedLsnText)!.Value;

            // 5. Физическая пломба CHECK (false) NOT VALID отклоняет новый INSERT (SQLSTATE 23514)
            var checkViolation = await Should.ThrowAsync<PostgresException>(
                () => InsertBackupRowAsWriterAsync(writerConnString, "part.seal.test", "late-insert", pastHourStart.AddMinutes(30)));
            checkViolation.SqlState.ShouldBe(PostgresErrorCodes.CheckViolation);

            // 6. При этом существующие строки в запечатанной партиции 100% читаемы ролью sys_replication (NOT VALID!)
            await using (var replConn = new NpgsqlConnection(replConnString))
            {
                await replConn.OpenAsync();
                await using var countCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM outbox.messages_partitioned WHERE created_at >= $1 AND created_at < $2",
                    replConn);
                countCmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = pastHourStart, NpgsqlDbType = NpgsqlDbType.TimestampTz });
                countCmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = pastHourEnd, NpgsqlDbType = NpgsqlDbType.TimestampTz });
                var readableCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
                readableCount.ShouldBe(2);
            }

            // 7. Удаление ЗАПРЕЩЕНО при checkpoint < sealed_lsn, при несовпавшем system_identifier И при несовпавшем timeline (атомарно в SQL!)
            (await registryClient.DropDeliveredPartitionsAsync(sealedLsn - 1UL, currentSysId, currentTimeline, retentionHours: 0, CancellationToken.None))
                .ShouldBe(0);
            (await registryClient.DropDeliveredPartitionsAsync(sealedLsn, currentSysId + 1L, currentTimeline, retentionHours: 0, CancellationToken.None))
                .ShouldBe(0);
            (await registryClient.DropDeliveredPartitionsAsync(sealedLsn, currentSysId, currentTimeline + 1, retentionHours: 0, CancellationToken.None))
                .ShouldBe(0);

            var droppedOnTime = await registryClient.DropDeliveredPartitionsAsync(sealedLsn, currentSysId, currentTimeline, retentionHours: 0, CancellationToken.None);
            droppedOnTime.ShouldBeGreaterThanOrEqualTo(1);

            var existsAfterDrop = await fixture.QueryAsync(
                $"SELECT to_regclass('outbox.\"{pastPartitionName}\"')::text",
                r => r.IsDBNull(0) ? null : r.GetString(0));
            existsAfterDrop.ShouldHaveSingleItem().ShouldBeNull();
        }
        finally
        {
            await fixture.ExecuteAsync($"DROP TABLE IF EXISTS outbox.\"{pastPartitionName}\"");
            await fixture.ExecuteAsync($"DELETE FROM outbox.partition_registry WHERE partition_name = '{pastPartitionName}'");
            await fixture.ExecuteAsync("DELETE FROM outbox.messages_partitioned WHERE topic = 'part.seal.test'");
        }
    }

    [Fact]
    public async Task AutoRecovery_SlotDroppedDuringOutage_DeliversAllMessagesWithZeroLossAndKeysetPagination()
    {
        await EnsureRolesAndScriptsAsync();
        await fixture.ExecuteAsync("TRUNCATE outbox.messages_partitioned");

        var (replConnString, writerConnString) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var partitionOptions = Options.Create(new PartitionOptions
        {
            Enabled = true,
            PrecreateHours = 48,
            RecoveryBatchSize = 3,
        });

        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            replicationOptions,
            NullLogger<OutboxSlotProvisioner>.Instance);
        var (currentSysId, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(CancellationToken.None);

        // === ФАЗА 1: Штатный холодный старт + живая доставка 5 сообщений через WAL ===
        await using (var phase1 = CreatePipelineTerm(
            replPostgres,
            replicationOptions,
            storageOptions,
            kafkaOptions,
            processorOptions,
            partitionOptions,
            slotName))
        {
            await phase1.StartupChecks.RunAllAsync(CancellationToken.None);

            for (var i = 1; i <= 5; i++)
            {
                await PublishDualAsWriterAsync(writerConnString, eventsTopic, $"p1-{i}", $"{{\"phase\":1,\"seq\":{i}}}", prefix);
            }

            await RunProcessorUntilDeliveredAsync(phase1, slotName, expectedCount: 5);

            var stateAfterPhase1 = phase1.CheckpointStore.ReadLatest(CancellationToken.None);
            stateAfterPhase1.ShouldNotBeNull();
            stateAfterPhase1.Lsn.ShouldBeGreaterThan(0UL);
            stateAfterPhase1.SystemIdentifier.ShouldBe(currentSysId);
            stateAfterPhase1.Timeline.ShouldBe(currentTimeline);
        }

        // === ФАЗА 2: Авария — слот удалён, а sys_writer пишет 7 обычных сообщений + 1 «длинную транзакцию»
        //             с created_at в начале текущего часа (раньше доставленных в фазе 1!) ===
        await fixture.ExecuteAsync($"SELECT pg_drop_replication_slot('{slotName}')");
        (await slotProvisioner.FindSlotAsync(CancellationToken.None)).ShouldBeNull();

        var nowUtc = DateTime.UtcNow;
        var currentHourStart = new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Utc);
        await PublishDualAsWriterAsync(
            writerConnString,
            eventsTopic,
            "p2-longtx",
            "{\"phase\":2,\"longTx\":true}",
            prefix,
            createdAtUtc: currentHourStart.AddSeconds(1));

        for (var i = 1; i <= 7; i++)
        {
            await PublishDualAsWriterAsync(writerConnString, eventsTopic, $"p2-{i}", $"{{\"phase\":2,\"seq\":{i}}}", prefix);
        }

        // Активный OutboxProcessor при SQLSTATE 42704 на primary немедленно сигнализирует SlotRecoveryRequiredException
        await using (var detectorTerm = CreatePipelineTerm(
            replPostgres,
            replicationOptions,
            storageOptions,
            kafkaOptions,
            processorOptions,
            partitionOptions,
            slotName))
        {
            await Should.ThrowAsync<SlotRecoveryRequiredException>(
                () => detectorTerm.Processor.RunAsync(CancellationToken.None));
        }

        // === ФАЗА 3 & 4: Рестарт лидера -> 24/7 авто-восстановление keyset-пачками по 3 -> живая доставка ещё 4 сообщений ===
        await using (var phase3 = CreatePipelineTerm(
            replPostgres,
            replicationOptions,
            storageOptions,
            kafkaOptions,
            processorOptions,
            partitionOptions,
            slotName))
        {
            await phase3.StartupChecks.RunAllAsync(CancellationToken.None);

            // Слот пересоздан с failover=true и валиден
            var recreatedSlot = await slotProvisioner.FindSlotAsync(CancellationToken.None);
            recreatedSlot.ShouldNotBeNull();
            recreatedSlot.Plugin.ShouldBe("pgoutput");
            recreatedSlot.Failover.ShouldBe(true);
            recreatedSlot.IsInvalidated.ShouldBeFalse();

            // Стартовый checkpoint выставлен для обслуживания партиций без дёрганья CheckpointedPosition
            phase3.Progress.ConfirmedCheckpointForMaintenance.ShouldBeGreaterThan(0UL);

            var exportedAfterRecovery = await MetricsExport.ExportAsync(phase3.Registry);
            MetricsExport.ReadValue(exportedAfterRecovery, "outbox_partition_auto_recoveries_total", slotName).ShouldBe(1);
            var recoveredMetric = MetricsExport.ReadValue(exportedAfterRecovery, "outbox_partition_recovered_messages_total", slotName);
            recoveredMetric.ShouldNotBeNull();
            recoveredMetric.Value.ShouldBeGreaterThanOrEqualTo(8);

            var stateAfterRecovery = phase3.CheckpointStore.ReadLatest(CancellationToken.None);
            stateAfterRecovery.ShouldNotBeNull();
            stateAfterRecovery.SystemIdentifier.ShouldBe(currentSysId);
            stateAfterRecovery.Timeline.ShouldBe(currentTimeline);

            // Пишем ещё 4 новых сообщения после восстановления — доставляются через новый WAL-слот
            var sentBeforePhase4 = MetricsExport.ReadValue(exportedAfterRecovery, "outbox_processor_sent_messages_total", slotName) ?? 0;
            for (var i = 1; i <= 4; i++)
            {
                await PublishDualAsWriterAsync(writerConnString, eventsTopic, $"p4-{i}", $"{{\"phase\":4,\"seq\":{i}}}", prefix);
            }

            await RunProcessorUntilDeliveredAsync(phase3, slotName, expectedCount: sentBeforePhase4 + 4);
        }

        // === ИТОГОВАЯ ПРОВЕРКА ZERO-LOSS: все 17 уникальных ключей (включая p2-longtx) дошли до Kafka ===
        var deliveredKeys = ConsumeAllKeys(kafkaOptions.Value, eventsTopic, expectedUniqueCount: 17);
        deliveredKeys.Count.ShouldBe(17);
        deliveredKeys.ShouldContain("p2-longtx");
        for (var i = 1; i <= 5; i++)
        {
            deliveredKeys.ShouldContain($"p1-{i}");
        }

        for (var i = 1; i <= 7; i++)
        {
            deliveredKeys.ShouldContain($"p2-{i}");
        }

        for (var i = 1; i <= 4; i++)
        {
            deliveredKeys.ShouldContain($"p4-{i}");
        }
    }

    [Fact]
    public async Task ColdStart_PreExistingBackupRowsWrittenBeforeFirstStart_DeliveredWithZeroLoss()
    {
        await EnsureRolesAndScriptsAsync();
        await fixture.ExecuteAsync("TRUNCATE outbox.messages_partitioned");

        var (replConnString, writerConnString) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var partitionOptions = Options.Create(new PartitionOptions
        {
            Enabled = true,
            PrecreateHours = 48,
            RecoveryBatchSize = 2,
        });

        // Писатель записал 3 сообщения ДО первого запуска cdc-outbox (когда ещё нет ни слота, ни cdc-checkpoints)
        for (var i = 1; i <= 3; i++)
        {
            await PublishDualAsWriterAsync(writerConnString, eventsTopic, $"cold-{i}", $"{{\"cold\":{i}}}", prefix);
        }

        await using (var coldTerm = CreatePipelineTerm(
            replPostgres,
            replicationOptions,
            storageOptions,
            kafkaOptions,
            processorOptions,
            partitionOptions,
            slotName))
        {
            await coldTerm.StartupChecks.RunAllAsync(CancellationToken.None);

            var state = coldTerm.CheckpointStore.ReadLatest(CancellationToken.None);
            state.ShouldNotBeNull();
            state.Lsn.ShouldBeGreaterThan(0UL);

            var exported = await MetricsExport.ExportAsync(coldTerm.Registry);
            MetricsExport.ReadValue(exported, "outbox_partition_auto_recoveries_total", slotName).ShouldBe(1);
            MetricsExport.ReadValue(exported, "outbox_partition_recovered_messages_total", slotName).ShouldBe(3);
        }

        var deliveredKeys = ConsumeAllKeys(kafkaOptions.Value, eventsTopic, expectedUniqueCount: 3);
        deliveredKeys.ShouldBe(["cold-1", "cold-2", "cold-3"], ignoreOrder: true);
        await fixture.ExecuteAsync($"SELECT pg_drop_replication_slot('{slotName}')");
    }

    [Fact]
    public async Task ColdStart_MalformedHeadersInBackupRows_SkippedAndRecoveryCompletes()
    {
        await EnsureRolesAndScriptsAsync();
        await fixture.ExecuteAsync("TRUNCATE outbox.messages_partitioned");

        var (replConnString, writerConnString) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var partitionOptions = Options.Create(new PartitionOptions
        {
            Enabled = true,
            PrecreateHours = 48,
            RecoveryBatchSize = 2,
        });

        // 3 строки в страховочной таблице ДО первого запуска; средняя — с некорректными headers
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "cold-1", DateTime.UtcNow);
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "cold-2", DateTime.UtcNow, headers: "not-json");
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "cold-3", DateTime.UtcNow);

        await using (var coldTerm = CreatePipelineTerm(
            replPostgres,
            replicationOptions,
            storageOptions,
            kafkaOptions,
            processorOptions,
            partitionOptions,
            slotName))
        {
            await coldTerm.StartupChecks.RunAllAsync(CancellationToken.None);

            var state = coldTerm.CheckpointStore.ReadLatest(CancellationToken.None);
            state.ShouldNotBeNull();
            state.Lsn.ShouldBeGreaterThan(0UL);

            var exported = await MetricsExport.ExportAsync(coldTerm.Registry);
            MetricsExport.ReadValue(exported, "outbox_partition_auto_recoveries_total", slotName).ShouldBe(1);
            MetricsExport.ReadValue(exported, "outbox_partition_recovered_messages_total", slotName).ShouldBe(2);
            MetricsExport.ReadValue(exported, "outbox_skipped_messages_total", slotName, "headers").ShouldBe(1);
            MetricsExport.ReadValue(exported, "outbox_processor_errors_total", slotName).ShouldBe(1);
        }

        var deliveredKeys = ConsumeAllKeys(kafkaOptions.Value, eventsTopic, expectedUniqueCount: 2);
        deliveredKeys.ShouldBe(["cold-1", "cold-3"], ignoreOrder: true);
        await fixture.ExecuteAsync($"SELECT pg_drop_replication_slot('{slotName}')");
    }

    [Fact]
    public async Task InterruptedRecovery_AfterPitrWithHighCheckpoint_ResumesAndDeliversAllRows()
    {
        await EnsureRolesAndScriptsAsync();
        await fixture.ExecuteAsync("TRUNCATE outbox.messages_partitioned");

        var (replConnString, writerConnString) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var partitionOptions = Options.Create(new PartitionOptions
        {
            Enabled = true,
            PrecreateHours = 48,
            RecoveryBatchSize = 2,
        });

        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            replicationOptions,
            NullLogger<OutboxSlotProvisioner>.Instance);
        var (currentSysId, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(CancellationToken.None);

        // Имитируем состояние после PITR с тем же system_identifier: в Kafka сохранился высокий checkpoint C,
        // который заведомо больше позиции нового слота A, а в таблице лежат 3 недоставленных строки
        // (публикация 2-й пачки прерывается сбоем продюсера).
        // Привязываем метки строго внутрь текущего UTC-часа, чтобы тест не падал в первые 3 секунды нового часа.
        const ulong highPrePitrCheckpoint = 0xFFFF_FFFF_0000_0000UL;
        var nowUtc = DateTime.UtcNow;
        var currentHourStart = new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Utc);
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "pitr-1", currentHourStart.AddSeconds(1));
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "pitr-2", currentHourStart.AddSeconds(2));
        await InsertBackupRowAsWriterAsync(writerConnString, eventsTopic, "pitr-3", currentHourStart.AddSeconds(3));

        try
        {
            await using (var interruptedTerm = CreatePipelineTerm(
                replPostgres,
                replicationOptions,
                storageOptions,
                kafkaOptions,
                processorOptions,
                partitionOptions,
                slotName,
                producer => new FailingBeginProducer(producer, failingCall: 2)))
            {
                await interruptedTerm.CheckpointStore.SaveTransactionAsync(
                    new CheckpointState(highPrePitrCheckpoint, currentSysId, currentTimeline),
                    CancellationToken.None);

                // Первая попытка фиксирует маркер 0/1, создаёт слот A (< C), коммитит 1-ю пачку
                // и падает на 2-й пачке: отказ begin без fencing — продюсер непригоден, срок перезапускается
                await Should.ThrowAsync<ProducerRecoveryRequiredException>(
                    () => interruptedTerm.StartupChecks.RunAllAsync(CancellationToken.None));

                var createdSlotLsn = await slotProvisioner.GetConfirmedFlushAsync(CancellationToken.None);
                createdSlotLsn.ShouldNotBeNull();
                createdSlotLsn.Value.ShouldBeLessThan(highPrePitrCheckpoint);

                var midCrashState = interruptedTerm.CheckpointStore.ReadLatest(CancellationToken.None);
                midCrashState.ShouldNotBeNull();
                midCrashState.Lsn.ShouldBe(1UL);
                midCrashState.SystemIdentifier.ShouldBe(currentSysId);
            }

            // Перезапускаем с исправным продюсером: благодаря маркеру 0/1 (< A) рестарт ОБЯЗАН дочитать всё
            await using (var resumedTerm = CreatePipelineTerm(
                replPostgres,
                replicationOptions,
                storageOptions,
                kafkaOptions,
                processorOptions,
                partitionOptions,
                slotName))
            {
                await resumedTerm.StartupChecks.RunAllAsync(CancellationToken.None);

                var exported = await MetricsExport.ExportAsync(resumedTerm.Registry);
                MetricsExport.ReadValue(exported, "outbox_partition_auto_recoveries_total", slotName).ShouldBe(1);
                MetricsExport.ReadValue(exported, "outbox_partition_recovered_messages_total", slotName).ShouldBe(3);
            }

            var deliveredKeys = ConsumeAllKeys(kafkaOptions.Value, eventsTopic, expectedUniqueCount: 3);
            deliveredKeys.ShouldBe(["pitr-1", "pitr-2", "pitr-3"], ignoreOrder: true);
        }
        finally
        {
            await fixture.ExecuteAsync($"DELETE FROM outbox.messages_partitioned WHERE topic = '{eventsTopic}'");
            await fixture.ExecuteAsync(
                $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '{slotName}') " +
                $"THEN PERFORM pg_drop_replication_slot('{slotName}'); END IF; END $$;");
        }
    }

    [Fact]
    public async Task WalOnlyMode_ChangedSystemIdentifierWithTransferredSlot_ContinuesAndIdentifySystemDetectsLiveSwitch()
    {
        await EnsureRolesAndScriptsAsync();

        var (replConnString, _) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var walOnlyPartitions = Options.Create(new PartitionOptions { Enabled = false });

        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            replicationOptions,
            NullLogger<OutboxSlotProvisioner>.Instance);
        var (currentSysId, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(CancellationToken.None);

        try
        {
            // 1. Создаём перенесённый здоровый слот и checkpoint с другим system_identifier (сценарий pg_upgrade PG17+)
            await slotProvisioner.EnsureAsync(CancellationToken.None);
            var flushLsn = (await slotProvisioner.GetConfirmedFlushAsync(CancellationToken.None))!.Value;

            await using (var walOnlyTerm = CreatePipelineTerm(
                replPostgres,
                replicationOptions,
                storageOptions,
                kafkaOptions,
                processorOptions,
                walOnlyPartitions,
                slotName))
            {
                await walOnlyTerm.CheckpointStore.SaveTransactionAsync(
                    new CheckpointState(flushLsn, currentSysId + 12345L, currentTimeline + 1),
                    CancellationToken.None);

                // По контракту AGENTS.md WAL-only режим (Partitions:Enabled=false) согласует перенесённый слот без StartupCheckException
                await walOnlyTerm.StartupChecks.RunAllAsync(CancellationToken.None);
                walOnlyTerm.Progress.Identity.ShouldBe(new ClusterIdentity(currentSysId, currentTimeline));

                // 2. Живая проверка IDENTIFY_SYSTEM на LogicalReplicationConnection:
                //    при несовпадении system_identifier ИЛИ timeline OutboxSlotReader немедленно сигнализирует SlotRecoveryRequiredException
                walOnlyTerm.Progress.SetIdentity(new ClusterIdentity(currentSysId + 99999L, currentTimeline));
                using var cts1 = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                var switchFailure = await Should.ThrowAsync<SlotRecoveryRequiredException>(
                    () => walOnlyTerm.Processor.RunAsync(cts1.Token));
                switchFailure.Message.ShouldContain("system_identifier");

                walOnlyTerm.Progress.SetIdentity(new ClusterIdentity(currentSysId, currentTimeline + 1));
                using var cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                var timelineFailure = await Should.ThrowAsync<SlotRecoveryRequiredException>(
                    () => walOnlyTerm.Processor.RunAsync(cts2.Token));
                timelineFailure.Message.ShouldContain("timeline");
            }
        }
        finally
        {
            await fixture.ExecuteAsync(
                $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '{slotName}') " +
                $"THEN PERFORM pg_drop_replication_slot('{slotName}'); END IF; END $$;");
        }
    }

    [Fact]
    public async Task WalOnlyMode_AcceptingSlotPosition_FencedProducer_ReturnsLeadershipLost()
    {
        await EnsureRolesAndScriptsAsync();

        var (replConnString, _) = BuildRoleConnectionStrings();
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var prefix = $"obx_{Guid.NewGuid():N}";

        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);

        var replPostgres = Options.Create(new PostgresOptions { ConnectionString = replConnString });
        var replicationOptions = fixture.BuildOptions<ReplicationOptions>(
            ReplicationOptions.ConfigurationSection,
            ("CdcOutbox:Replication:SlotName", slotName),
            ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication"));
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            ("CdcOutbox:Storage:WalMessagePrefix", prefix));
        var kafkaOptions = fixture.BuildOptions<KafkaOptions>(
            KafkaOptions.ConfigurationSection,
            ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic));
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 50,
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 10,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 5,
        });
        var walOnlyPartitions = Options.Create(new PartitionOptions { Enabled = false });

        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            replicationOptions,
            NullLogger<OutboxSlotProvisioner>.Instance);
        var (currentSysId, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(CancellationToken.None);

        try
        {
            // слот уходит вперёд при отставшем checkpoint: старт принимает позицию слота как checkpoint
            await slotProvisioner.EnsureAsync(CancellationToken.None);
            var checkpointLsn = (await slotProvisioner.GetConfirmedFlushAsync(CancellationToken.None))!.Value;
            await fixture.ExecuteAsync("SELECT pg_logical_emit_message(true, 'fencing-probe', 'x')");
            await fixture.ExecuteAsync("SELECT pg_replication_slot_advance($1, pg_current_wal_lsn())", slotName);

            await using var term = CreatePipelineTerm(
                replPostgres,
                replicationOptions,
                storageOptions,
                kafkaOptions,
                processorOptions,
                walOnlyPartitions,
                slotName);
            await term.CheckpointStore.SaveTransactionAsync(
                new CheckpointState(checkpointLsn, currentSysId, currentTimeline),
                CancellationToken.None);

            // параллельный лидер инициализировался с тем же transactional.id: продюсер срока заблокирован
            using var newer = new ProducerBuilder<byte[], byte[]>(OutboxProducerConfig.Build(kafkaOptions.Value, slotName)).Build();
            newer.InitTransactions(TimeSpan.FromSeconds(30));

            var exception = await Should.ThrowAsync<LeadershipLostException>(
                () => term.StartupChecks.RunAllAsync(CancellationToken.None));

            Fencing.IsFenced(exception.InnerException!).ShouldBeTrue();
        }
        finally
        {
            await fixture.ExecuteAsync(
                $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '{slotName}') " +
                $"THEN PERFORM pg_drop_replication_slot('{slotName}'); END IF; END $$;");
        }
    }

    [Fact]
    public async Task DumpRestore_PartitionMode_RecreatesSlotAndDeliversAllMessagesWithoutLoss()
    {
        const int deliveredBefore = 5;
        const int undelivered = 4;
        const int deliveredAfter = 3;

        var serverConnectionString = ServerConnectionString();
        await using var shell = new PgServerShell(serverConnectionString);
        await using var source = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        await using var migrated = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        var world = await CreateMigrationWorldAsync();

        var sourceIdentity = await StartSourceClusterAsync(source, world, deliveredBefore);
        await WriteMessagesAsync(source.ConnectionString("sys_writer", WriterPassword), world, "backlog", undelivered);

        await DumpAndRestoreAsync(source, migrated);

        await AssertMigratedClusterAsync(migrated, world, sourceIdentity, deliveredBefore + undelivered, expectedSlots: 0);
        await RunMigratedTermAsync(migrated, world, deliveredBefore + undelivered, deliveredAfter);

        ConsumeAllKeys(world.Kafka.Value, world.EventsTopic, deliveredBefore + undelivered + deliveredAfter)
            .ShouldBe(
                MigrationKeys(("before", deliveredBefore), ("backlog", undelivered), ("after", deliveredAfter)),
                ignoreOrder: true);
    }

    [Fact]
    public async Task PgUpgrade_MigratedSlot_PartitionMode_RecreatesSlotAndContinuesWithoutLoss()
    {
        const int deliveredBefore = 5;
        const int deliveredAfter = 3;

        var serverConnectionString = ServerConnectionString();
        await using var shell = new PgServerShell(serverConnectionString);
        await using var source = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        await using var migrated = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        var world = await CreateMigrationWorldAsync();

        var sourceIdentity = await StartSourceClusterAsync(source, world, deliveredBefore);

        await source.AdvanceSlotToEndAsync(world.SlotName);
        await UpgradeAsync(source, migrated);

        await AssertMigratedClusterAsync(migrated, world, sourceIdentity, deliveredBefore, expectedSlots: 1);
        await RunMigratedTermAsync(migrated, world, deliveredBefore, deliveredAfter);

        ConsumeAllKeys(world.Kafka.Value, world.EventsTopic, deliveredBefore + deliveredAfter)
            .ShouldBe(MigrationKeys(("before", deliveredBefore), ("after", deliveredAfter)), ignoreOrder: true);
    }

    [Fact]
    public async Task PgUpgrade_UndeliveredBacklog_PartitionMode_DeliversMessagesFromPartitionsWithoutLoss()
    {
        const int deliveredBefore = 5;
        const int undelivered = 4;
        const int deliveredAfter = 3;

        var serverConnectionString = ServerConnectionString();
        await using var shell = new PgServerShell(serverConnectionString);
        await using var source = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        await using var migrated = await ThrowawayPgCluster.InitdbAsync(shell, serverConnectionString, TakeMigrationPort());
        var world = await CreateMigrationWorldAsync();

        var sourceIdentity = await StartSourceClusterAsync(source, world, deliveredBefore);
        await WriteMessagesAsync(source.ConnectionString("sys_writer", WriterPassword), world, "backlog", undelivered);

        await source.ExecuteAsync("SELECT pg_drop_replication_slot($1)", world.SlotName);
        await UpgradeAsync(source, migrated);

        await AssertMigratedClusterAsync(migrated, world, sourceIdentity, deliveredBefore + undelivered, expectedSlots: 0);
        await RunMigratedTermAsync(migrated, world, deliveredBefore + undelivered, deliveredAfter);

        ConsumeAllKeys(world.Kafka.Value, world.EventsTopic, deliveredBefore + undelivered + deliveredAfter)
            .ShouldBe(
                MigrationKeys(("before", deliveredBefore), ("backlog", undelivered), ("after", deliveredAfter)),
                ignoreOrder: true);
    }

    private PipelineTerm CreatePipelineTerm(
        IOptions<PostgresOptions> replPostgres,
        IOptions<ReplicationOptions> replicationOptions,
        IOptions<OutboxStorageOptions> storageOptions,
        IOptions<KafkaOptions> kafkaOptions,
        IOptions<ProcessorOptions> processorOptions,
        IOptions<PartitionOptions> partitionOptions,
        string slotName,
        Func<IProducer<byte[], byte[]>, IProducer<byte[], byte[]>>? wrapPublisherProducer = null)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = new ReplicationProgress();
        var admin = new AdminClientBuilder(OutboxProducerConfig.BuildAdminConfig(kafkaOptions.Value)).Build();
        var producer = new ProducerBuilder<byte[], byte[]>(OutboxProducerConfig.Build(kafkaOptions.Value, slotName)).Build();
        producer.InitTransactions(TimeSpan.FromSeconds(30));

        var slotProvisioner = new OutboxSlotProvisioner(
            replPostgres,
            replicationOptions,
            NullLogger<OutboxSlotProvisioner>.Instance);
        var publicationVerifier = new PublicationVerifier(
            replPostgres,
            replicationOptions,
            NullLogger<PublicationVerifier>.Instance);
        var topicVerifier = new CheckpointTopicVerifier(
            admin,
            kafkaOptions,
            NullLogger<CheckpointTopicVerifier>.Instance);
        var checkpointStore = new CheckpointStore(
            producer,
            kafkaOptions,
            replicationOptions,
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
        var registryClient = new PartitionRegistryClient(replPostgres);
        var publisher = new OutboxPublisher(
            wrapPublisherProducer?.Invoke(producer) ?? producer,
            processorOptions,
            TimeProvider.System,
            metrics,
            progress,
            checkpointStore,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxPublisher>.Instance);
        var recoveryService = new PartitionRecoveryService(
            partitionOptions,
            publisher,
            checkpointStore,
            progress,
            metrics,
            NullLogger<PartitionRecoveryService>.Instance);
        var startupChecks = new OutboxStartupChecks(
            slotProvisioner,
            publicationVerifier,
            topicVerifier,
            checkpointStore,
            progress,
            registryClient,
            recoveryService,
            replicationOptions,
            partitionOptions,
            metrics,
            NullLogger<OutboxStartupChecks>.Instance);
        var heartbeat = new OutboxHeartbeatEmitter(
            replPostgres,
            replicationOptions,
            storageOptions,
            processorOptions,
            TimeProvider.System,
            NullLogger<OutboxHeartbeatEmitter>.Instance);
        var reader = new OutboxSlotReader(
            replPostgres,
            replicationOptions,
            storageOptions,
            processorOptions,
            heartbeat,
            progress,
            TimeProvider.System,
            metrics,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxSlotReader>.Instance);
        var maintenanceWorker = new OutboxPartitionMaintenanceWorker(
            registryClient,
            slotProvisioner,
            progress,
            partitionOptions,
            TimeProvider.System,
            metrics,
            NullLogger<OutboxPartitionMaintenanceWorker>.Instance);
        var processor = new OutboxProcessor(
            reader,
            publisher,
            slotProvisioner,
            maintenanceWorker,
            processorOptions,
            partitionOptions,
            metrics,
            NullLogger<OutboxProcessor>.Instance);

        return new PipelineTerm(registry, progress, checkpointStore, startupChecks, processor, producer, admin);
    }

    private static async Task RunProcessorUntilDeliveredAsync(
        PipelineTerm term,
        string slotName,
        double expectedCount)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var running = term.Processor.RunAsync(cts.Token);

        var ok = await Wait.UntilAsync(async () =>
        {
            if (term.Progress.CheckpointedPosition == 0)
            {
                return false;
            }

            var exported = await MetricsExport.ExportAsync(term.Registry);
            return MetricsExport.ReadValue(exported, "outbox_processor_sent_messages_total", slotName) >= expectedCount;
        }, TimeSpan.FromSeconds(35));
        ok.ShouldBeTrue($"доставка не достигла {expectedCount} сообщений за таймаут");

        await cts.CancelAsync();
        await running;
    }

    private static HashSet<string> ConsumeAllKeys(KafkaOptions kafka, string topic, int expectedUniqueCount)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = $"it-verify-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            IsolationLevel = IsolationLevel.ReadCommitted,
        };
        using var consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        consumer.Subscribe(topic);

        var keys = new HashSet<string>(StringComparer.Ordinal);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline && keys.Count < expectedUniqueCount)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result?.Message?.Key is { } keyBytes)
            {
                keys.Add(Encoding.UTF8.GetString(keyBytes));
            }
        }

        return keys;
    }

    private static async Task PublishDualAsWriterAsync(
        string writerConnString,
        string topic,
        string key,
        string bodyJson,
        string prefix,
        DateTime? createdAtUtc = null)
    {
        await using var conn = new NpgsqlConnection(writerConnString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT outbox.publish_message($1, $2, $3, '{\"x-src\":\"dual\"}', NULL, NULL, $4, $5, true)",
            conn);
        cmd.Parameters.Add(new() { Value = topic });
        cmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes(key) });
        cmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes(bodyJson) });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = createdAtUtc ?? DateTime.UtcNow,
            NpgsqlDbType = NpgsqlDbType.TimestampTz,
        });
        cmd.Parameters.Add(new() { Value = prefix });
        _ = await cmd.ExecuteScalarAsync();
    }

    private async Task InsertBackupRowAsWriterAsync(
        string writerConnString,
        string topic,
        string key,
        DateTime createdAtUtc,
        string headers = "{}")
    {
        await using var conn = new NpgsqlConnection(writerConnString);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await InsertBackupRowInTxAsync(conn, tx, topic, key, createdAtUtc, headers);
        await tx.CommitAsync();
    }

    private async Task InsertBackupRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string topic,
        string key,
        DateTime createdAtUtc,
        string headers = "{}")
    {
        // Явный id (как в testloop/Writer): роли sys_writer не нужны права на outbox.wal_messages_id_seq.
        var explicitId = Interlocked.Increment(ref _nextExplicitId);
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO outbox.messages_partitioned (id, topic, key, body, headers, created_at) " +
            "VALUES ($1, $2, $3, $4, $5, $6)",
            conn,
            tx);
        cmd.Parameters.Add(new NpgsqlParameter<long> { TypedValue = explicitId, NpgsqlDbType = NpgsqlDbType.Bigint });
        cmd.Parameters.Add(new() { Value = topic });
        cmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes(key) });
        cmd.Parameters.Add(new() { Value = Encoding.UTF8.GetBytes("{\"test\":true}") });
        cmd.Parameters.Add(new() { Value = headers });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = createdAtUtc, NpgsqlDbType = NpgsqlDbType.TimestampTz });
        await cmd.ExecuteNonQueryAsync();
    }

    private (string ReplConnString, string WriterConnString) BuildRoleConnectionStrings(int? port = null)
    {
        var baseConnString = ServerConnectionString();
        var replBuilder = new NpgsqlConnectionStringBuilder(baseConnString)
        {
            Username = "sys_replication",
            Password = ReplPassword,
        };
        var writerBuilder = new NpgsqlConnectionStringBuilder(baseConnString)
        {
            Username = "sys_writer",
            Password = WriterPassword,
        };
        if (port is { } overridePort)
        {
            replBuilder.Port = overridePort;
            writerBuilder.Port = overridePort;
        }

        return (replBuilder.ConnectionString, writerBuilder.ConnectionString);
    }

    private string ServerConnectionString() =>
        fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection).Value.ConnectionString;

    private async Task EnsureRolesAndScriptsAsync()
    {
        await fixture.ExecuteAsync(
            $"DO $$ BEGIN " +
            $"IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sys_writer') THEN CREATE ROLE sys_writer LOGIN PASSWORD '{WriterPassword}'; ELSE ALTER ROLE sys_writer WITH LOGIN PASSWORD '{WriterPassword}'; END IF; " +
            $"IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sys_replication') THEN CREATE ROLE sys_replication LOGIN REPLICATION PASSWORD '{ReplPassword}'; ELSE ALTER ROLE sys_replication WITH LOGIN REPLICATION PASSWORD '{ReplPassword}'; END IF; " +
            $"END $$;");
        await fixture.ExecuteAsync("CREATE SCHEMA IF NOT EXISTS outbox");
        await fixture.ExecuteAsync("GRANT USAGE ON SCHEMA outbox TO sys_writer");
        await fixture.ExecuteAsync(
            "DO $$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO sys_writer, sys_replication', current_database()); END $$;");

        await ApplyInitScriptAsync("04-wal-messages.sql");
        await ApplyInitScriptAsync("05-partition-backup.sql");
    }

    private async Task ApplyInitScriptAsync(string fileName)
    {
        var lines = await File.ReadAllLinesAsync(FindInitScriptPath(fileName));
        var buffer = new StringBuilder();

        foreach (var rawLine in lines)
        {
            var trimmed = rawLine.Trim();
            if (trimmed.StartsWith(@"\connect", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (trimmed.EndsWith(@"\gexec", StringComparison.OrdinalIgnoreCase))
            {
                buffer.AppendLine(rawLine[..rawLine.LastIndexOf(@"\gexec", StringComparison.OrdinalIgnoreCase)]);
                var statements = await fixture.QueryAsync(buffer.ToString().Trim(), r => r.GetString(0));
                buffer.Clear();
                foreach (var statement in statements.Where(s => !string.IsNullOrWhiteSpace(s)))
                {
                    await fixture.ExecuteAsync(statement);
                }

                continue;
            }

            if (trimmed.StartsWith("SELECT ", StringComparison.OrdinalIgnoreCase)
                && buffer.Length > 0
                && !buffer.ToString().Contains("$$", StringComparison.Ordinal))
            {
                await ExecuteSqlAsync(buffer.ToString());
                buffer.Clear();
            }

            buffer.AppendLine(rawLine);
            if (trimmed.Equals("$$;", StringComparison.Ordinal))
            {
                await ExecuteSqlAsync(buffer.ToString());
                buffer.Clear();
            }
        }

        await ExecuteSqlAsync(buffer.ToString());
    }

    private async Task ExecuteSqlAsync(string sql)
    {
        var cleaned = string.Join(
            '\n',
            sql.Split('\n').Where(l => !l.TrimStart().StartsWith("--", StringComparison.Ordinal))).Trim();
        if (!string.IsNullOrWhiteSpace(cleaned))
        {
            await fixture.ExecuteAsync(cleaned);
        }
    }

    private static string FindInitScriptPath(string fileName)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, "infrastructure", "postgres", "init", fileName);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException($"Не найден скрипт infrastructure/postgres/init/{fileName} от каталога тестов.");
    }

    private static int TakeMigrationPort() => Interlocked.Increment(ref NextMigrationPort);

    private async Task<MigrationWorld> CreateMigrationWorldAsync()
    {
        var slotName = IntegrationFixture.NewName();
        var checkpointTopic = IntegrationFixture.NewName();
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic, partitions: 1);
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);

        return new MigrationWorld(
            slotName,
            eventsTopic,
            fixture.BuildOptions<ReplicationOptions>(
                ReplicationOptions.ConfigurationSection,
                ("CdcOutbox:Replication:SlotName", slotName),
                ("CdcOutbox:Replication:PublicationName", "outbox_wal_publication")),
            fixture.BuildOptions<OutboxStorageOptions>(
                OutboxStorageOptions.ConfigurationSection,
                ("CdcOutbox:Storage:WalMessagePrefix", $"obx_{Guid.NewGuid():N}")),
            fixture.BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                ("CdcOutbox:Kafka:CheckpointTopic", checkpointTopic)),
            Options.Create(new ProcessorOptions
            {
                BatchSize = 50,
                CheckpointIntervalSeconds = 1,
                HeartbeatIntervalSeconds = 10,
                RetryDelaySeconds = 1,
                FinalCheckpointWaitSeconds = 5,
            }),
            Options.Create(new PartitionOptions
            {
                Enabled = true,
                PrecreateHours = 48,
                RecoveryBatchSize = 3,
            }));
    }

    private async Task<ClusterIdentity> StartSourceClusterAsync(
        ThrowawayPgCluster source,
        MigrationWorld world,
        int deliveredBefore)
    {
        await source.StartAsync();
        string[] initScripts = ["00-roles.sql", "01-appdb-objects.sql", "04-wal-messages.sql", "05-partition-backup.sql"];
        foreach (var script in initScripts)
        {
            await source.PutFileAsync($"{source.RootDirectory}/{script}", File.ReadAllBytes(FindInitScriptPath(script)));
        }

        foreach (var script in initScripts)
        {
            await source.RunAsync(
                $"{PgServerShell.BinDirectory}/psql -p {source.Port} -U postgres -d postgres -v ON_ERROR_STOP=1 " +
                $"-v sys_writer_password={WriterPassword} -v sys_replication_password={ReplPassword} " +
                $"-v sys_monitor_password=it_monitor_pwd_123 -q -f {source.RootDirectory}/{script}");
        }

        var (replConnString, writerConnString) = BuildRoleConnectionStrings(source.Port);
        await using (var term = CreateTerm(replConnString, world))
        {
            await term.StartupChecks.RunAllAsync(CancellationToken.None);
            await WriteMessagesAsync(writerConnString, world, "before", deliveredBefore);
            await RunProcessorUntilDeliveredAsync(term, world.SlotName, deliveredBefore);

            var sourceIdentity = await source.ReadIdentityAsync();
            var checkpoint = term.CheckpointStore.ReadLatest(CancellationToken.None);
            checkpoint.ShouldNotBeNull();
            checkpoint.SystemIdentifier.ShouldBe(sourceIdentity.SystemIdentifier);
            checkpoint.Timeline.ShouldBe(sourceIdentity.Timeline);
            return sourceIdentity;
        }
    }

    private PipelineTerm CreateTerm(string replConnString, MigrationWorld world) =>
        CreatePipelineTerm(
            Options.Create(new PostgresOptions { ConnectionString = replConnString }),
            world.Replication,
            world.Storage,
            world.Kafka,
            world.Processor,
            world.Partitions,
            world.SlotName);

    private static async Task WriteMessagesAsync(string writerConnString, MigrationWorld world, string stage, int count)
    {
        for (var i = 1; i <= count; i++)
        {
            await PublishDualAsWriterAsync(
                writerConnString,
                world.EventsTopic,
                $"{stage}-{i}",
                $"{{\"stage\":\"{stage}\",\"seq\":{i}}}",
                world.Prefix);
        }
    }

    private static async Task DumpAndRestoreAsync(ThrowawayPgCluster source, ThrowawayPgCluster migrated)
    {
        var bin = PgServerShell.BinDirectory;
        var files = migrated.RootDirectory;
        await source.RunAsync(
            "set -euo pipefail\n" +
            $"{bin}/pg_dumpall -p {source.Port} -U postgres --globals-only > {files}/globals.sql\n" +
            $"{bin}/pg_dump -p {source.Port} -U postgres -d outbox > {files}/outbox.sql\n");
        await source.StopAsync();
        await migrated.StartAsync();
        await migrated.RunAsync(
            "set -euo pipefail\n" +
            $"{bin}/psql -p {migrated.Port} -U postgres -d postgres -q -f {files}/globals.sql\n" +
            $"{bin}/psql -p {migrated.Port} -U postgres -d postgres -v ON_ERROR_STOP=1 -c 'CREATE DATABASE outbox'\n" +
            $"{bin}/psql -p {migrated.Port} -U postgres -d outbox -v ON_ERROR_STOP=1 -q -f {files}/outbox.sql\n");
    }

    private static async Task UpgradeAsync(ThrowawayPgCluster source, ThrowawayPgCluster migrated)
    {
        var bin = PgServerShell.BinDirectory;
        var options =
            $"--old-bindir={bin} --new-bindir={bin} --old-datadir={source.DataDirectory} " +
            $"--new-datadir={migrated.DataDirectory} --old-port={source.Port} --new-port={migrated.Port} " +
            "--socketdir=/var/run/postgresql --no-sync";
        await source.StopAsync();
        await migrated.RunAsync($"set -euo pipefail\ncd {migrated.RootDirectory}\n{bin}/pg_upgrade {options} --check");
        await migrated.RunAsync($"set -euo pipefail\ncd {migrated.RootDirectory}\n{bin}/pg_upgrade {options}");
        await migrated.StartAsync();
    }

    private static async Task AssertMigratedClusterAsync(
        ThrowawayPgCluster migrated,
        MigrationWorld world,
        ClusterIdentity sourceIdentity,
        int expectedRows,
        int expectedSlots)
    {
        var identity = await migrated.ReadIdentityAsync();
        identity.SystemIdentifier.ShouldNotBe(sourceIdentity.SystemIdentifier);

        (await migrated.QueryAsync("SELECT count(*) FROM outbox.messages_partitioned", r => r.GetInt64(0)))
            .ShouldHaveSingleItem().ShouldBe(expectedRows);
        (await migrated.QueryAsync("SELECT count(*) FROM outbox.partition_registry", r => r.GetInt64(0)))
            .ShouldHaveSingleItem().ShouldBeGreaterThanOrEqualTo(49L);
        (await migrated.QueryAsync(
            "SELECT count(*) FROM pg_publication WHERE pubname = 'outbox_wal_publication'",
            r => r.GetInt64(0)))
            .ShouldHaveSingleItem().ShouldBe(1L);
        (await migrated.QueryAsync(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace " +
            "WHERE n.nspname = 'outbox' AND p.proname IN ('emit_frame', 'emit_message', 'publish_message', " +
            "'ensure_partitions', 'seal_closed_partitions', 'drop_delivered_partitions')",
            r => r.GetInt64(0)))
            .ShouldHaveSingleItem().ShouldBe(6L);
        (await migrated.QueryAsync(
            "SELECT rolname, rolcanlogin, rolreplication FROM pg_authid " +
            "WHERE rolname IN ('sys_replication', 'sys_writer') ORDER BY rolname",
            r => $"{r.GetString(0)}:{r.GetBoolean(1)}:{r.GetBoolean(2)}"))
            .ShouldBe(["sys_replication:True:True", "sys_writer:True:False"], ignoreOrder: true);
        (await migrated.QueryAsync(
            "SELECT has_function_privilege('sys_writer', " +
            "'outbox.publish_message(varchar,bytea,bytea,varchar,integer,varchar,timestamptz,text,boolean)', 'EXECUTE'), " +
            "has_table_privilege('sys_replication', 'outbox.messages_partitioned', 'SELECT'), " +
            "has_function_privilege('sys_replication', 'outbox.ensure_partitions(integer)', 'EXECUTE')",
            r => (r.GetBoolean(0), r.GetBoolean(1), r.GetBoolean(2))))
            .ShouldHaveSingleItem().ShouldBe((true, true, true));

        var slots = await migrated.QueryAsync(
            "SELECT plugin, failover FROM pg_replication_slots WHERE slot_name = $1",
            r => (Plugin: r.GetString(0), Failover: r.GetBoolean(1)),
            world.SlotName);
        slots.Count.ShouldBe(expectedSlots);
        slots.ShouldAllBe(slot => slot.Plugin == "pgoutput" && slot.Failover);
    }

    private async Task RunMigratedTermAsync(
        ThrowawayPgCluster migrated,
        MigrationWorld world,
        int expectedRecovered,
        int deliveredAfter)
    {
        var (replConnString, writerConnString) = BuildRoleConnectionStrings(migrated.Port);
        await using var term = CreateTerm(replConnString, world);
        await term.StartupChecks.RunAllAsync(CancellationToken.None);

        var identity = await migrated.ReadIdentityAsync();
        term.Progress.Identity.ShouldBe(identity);
        term.Progress.ConfirmedCheckpointForMaintenance.ShouldBeGreaterThan(0UL);

        (await migrated.QueryAsync(
            "SELECT count(*) FROM pg_replication_slots " +
            "WHERE slot_name = $1 AND plugin = 'pgoutput' AND failover AND invalidation_reason IS NULL",
            r => r.GetInt64(0),
            world.SlotName))
            .ShouldHaveSingleItem().ShouldBe(1L);

        var exported = await MetricsExport.ExportAsync(term.Registry);
        MetricsExport.ReadValue(exported, "outbox_partition_auto_recoveries_total", world.SlotName).ShouldBe(1);
        MetricsExport.ReadValue(exported, "outbox_partition_recovered_messages_total", world.SlotName)
            .ShouldBe(expectedRecovered);

        var checkpoint = term.CheckpointStore.ReadLatest(CancellationToken.None);
        checkpoint.ShouldNotBeNull();
        checkpoint.Lsn.ShouldBeGreaterThan(0UL);
        checkpoint.SystemIdentifier.ShouldBe(identity.SystemIdentifier);
        checkpoint.Timeline.ShouldBe(identity.Timeline);

        await WriteMessagesAsync(writerConnString, world, "after", deliveredAfter);
        var sentBefore = MetricsExport.ReadValue(exported, "outbox_processor_sent_messages_total", world.SlotName) ?? 0;
        await RunProcessorUntilDeliveredAsync(term, world.SlotName, sentBefore + deliveredAfter);
    }

    private static string[] MigrationKeys(params (string Stage, int Count)[] stages) =>
        stages.SelectMany(stage => Enumerable.Range(1, stage.Count).Select(i => $"{stage.Stage}-{i}")).ToArray();

    private sealed record MigrationWorld(
        string SlotName,
        string EventsTopic,
        IOptions<ReplicationOptions> Replication,
        IOptions<OutboxStorageOptions> Storage,
        IOptions<KafkaOptions> Kafka,
        IOptions<ProcessorOptions> Processor,
        IOptions<PartitionOptions> Partitions)
    {
        public string Prefix => Storage.Value.WalMessagePrefix;
    }

    private sealed class PipelineTerm(
        CollectorRegistry registry,
        ReplicationProgress progress,
        CheckpointStore checkpointStore,
        OutboxStartupChecks startupChecks,
        OutboxProcessor processor,
        IProducer<byte[], byte[]> producer,
        IAdminClient admin) : IAsyncDisposable
    {
        public CollectorRegistry Registry { get; } = registry;

        public ReplicationProgress Progress { get; } = progress;

        public CheckpointStore CheckpointStore { get; } = checkpointStore;

        public OutboxStartupChecks StartupChecks { get; } = startupChecks;

        public OutboxProcessor Processor { get; } = processor;

        public ValueTask DisposeAsync()
        {
            producer.Dispose();
            admin.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // сбой продюсера на заданном по счёту открытии транзакции
    private sealed class FailingBeginProducer(IProducer<byte[], byte[]> inner, int failingCall) : IProducer<byte[], byte[]>
    {
        private int _beginCalls;

        public Handle Handle => inner.Handle;

        public string Name => inner.Name;

        // как реальный клиент при незавершённом откате — следующий begin отклоняется бессрочно
        public void BeginTransaction()
        {
            if (Interlocked.Increment(ref _beginCalls) == failingCall)
            {
                throw new KafkaException(new Error(ErrorCode.Local_State, "Operation not valid in state BeginAbort"));
            }

            inner.BeginTransaction();
        }

        public void AbortTransaction(TimeSpan timeout) => inner.AbortTransaction(timeout);

        public void AbortTransaction() => inner.AbortTransaction();

        public void CommitTransaction(TimeSpan timeout) => inner.CommitTransaction(timeout);

        public void CommitTransaction() => inner.CommitTransaction();

        public void InitTransactions(TimeSpan timeout) => inner.InitTransactions(timeout);

        public void SendOffsetsToTransaction(IEnumerable<TopicPartitionOffset> offsets, IConsumerGroupMetadata groupMetadata, TimeSpan timeout) =>
            inner.SendOffsetsToTransaction(offsets, groupMetadata, timeout);

        public int AddBrokers(string brokers) => inner.AddBrokers(brokers);

        public void SetSaslCredentials(string username, string password) => inner.SetSaslCredentials(username, password);

        public void Dispose() => inner.Dispose();

        public int Flush(TimeSpan timeout) => inner.Flush(timeout);

        public void Flush(CancellationToken cancellationToken = default) => inner.Flush(cancellationToken);

        public int Poll(TimeSpan timeout) => inner.Poll(timeout);

        public void Produce(string topic, Message<byte[], byte[]> message, Action<DeliveryReport<byte[], byte[]>>? deliveryHandler = null) =>
            inner.Produce(topic, message, deliveryHandler);

        public void Produce(TopicPartition topicPartition, Message<byte[], byte[]> message, Action<DeliveryReport<byte[], byte[]>>? deliveryHandler = null) =>
            inner.Produce(topicPartition, message, deliveryHandler);

        public Task<DeliveryResult<byte[], byte[]>> ProduceAsync(string topic, Message<byte[], byte[]> message, CancellationToken cancellationToken = default) =>
            inner.ProduceAsync(topic, message, cancellationToken);

        public Task<DeliveryResult<byte[], byte[]>> ProduceAsync(TopicPartition topicPartition, Message<byte[], byte[]> message, CancellationToken cancellationToken = default) =>
            inner.ProduceAsync(topicPartition, message, cancellationToken);
    }
}
