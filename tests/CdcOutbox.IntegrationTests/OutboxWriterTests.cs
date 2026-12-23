using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using System.Transactions;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using CdcOutbox.Migrations;
using CdcOutbox.Writer;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Prometheus;
using Shouldly;
using Xunit;
using Xunit.Sdk;
using ServiceMessage = CdcOutbox.Core.OutboxMessage;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class OutboxWriterTests(IntegrationFixture fixture)
{
    private const string SchemaName = "outbox";
    private const string PublicationName = CdcOutboxMigrator.DefaultPublicationName;
    private const string WriterPassword = "it_writer_pwd_123";
    private const string CreateOrdersTableSql = "CREATE TABLE orders (id bigint PRIMARY KEY, note text NOT NULL)";
    private const int DisabledHeartbeatSeconds = 3600;
    private const int EventsTopicPartitions = 3;
    private const long FrameIdBase = 9000;

    private static readonly OutboxHeaders TraceHeaders =
        new OutboxHeaders().Add("traceId", "abc-123").Add("источник", "заказы");

    // подписи — дословно из функций скриптов 04 и 05: права выдаются по ним
    private static readonly string[] EmitFunctionSignatures =
    [
        "outbox.emit_frame(bytea, text)",
        "outbox.emit_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text)",
        "outbox.publish_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text, boolean)",
    ];

    private string ServerConnectionString =>
        fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection).Value.ConnectionString;

    [Fact]
    public async Task EmitMessageAsync_OnMigratedDatabase_ServiceReaderDecodesTheSameMessage()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            var message = CreateMessage(1, TraceHeaders, partition: 7, producerKey: "orders-primary");
            var before = DateTime.UtcNow;
            var id = await SendAsync(database, transaction => writer.EmitMessageAsync(transaction, message));
            var after = DateTime.UtcNow;

            id.ShouldBeGreaterThan(0);
            var decoded = (await ReadMessagesAsync(session.Channel, 1, session.Cts.Token)).ShouldHaveSingleItem();
            AssertSameMessage(decoded, id, message);
            decoded.CreatedAt.Kind.ShouldBe(DateTimeKind.Utc);
            decoded.CreatedAt.ShouldBeInRange(before, after);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task PublishMessageAsync_OnMigratedDatabase_WritesWalMessageAndBackupRow()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            var message = CreateMessage(2, TraceHeaders, partition: 4, producerKey: "orders-primary");
            var before = DateTime.UtcNow;
            var id = await SendAsync(database, transaction => writer.PublishMessageAsync(transaction, message));
            var after = DateTime.UtcNow;

            var decoded = (await ReadMessagesAsync(session.Channel, 1, session.Cts.Token)).ShouldHaveSingleItem();
            AssertSameMessage(decoded, id, message);
            decoded.CreatedAt.ShouldBeInRange(before, after);

            var row = (await QueryAsync(
                database.ConnectionString,
                "SELECT id, topic, key, body, headers, partition, producer_key, created_at " +
                $"FROM {SchemaName}.messages_partitioned WHERE id = $1",
                reader => new BackupRow(
                    reader.GetInt64(0),
                    reader.GetString(1),
                    reader.GetFieldValue<byte[]>(2),
                    reader.GetFieldValue<byte[]>(3),
                    reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetInt32(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    reader.GetDateTime(7)),
                id)).ShouldHaveSingleItem();
            row.Id.ShouldBe(id);
            row.Topic.ShouldBe(message.Topic);
            row.Key.ShouldBe(message.Key);
            row.Body.ShouldBe(message.Body);
            row.Headers.ShouldBe(message.Headers.ToJson());
            row.Partition.ShouldBe(message.Partition);
            row.ProducerKey.ShouldBe(message.ProducerKey);
            row.CreatedAt.ShouldBeInRange(before, after);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task EmitFrameAsync_OnMigratedDatabase_ServiceReaderDecodesBatchInOrder()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var createdAt = new DateTime(2026, 12, 23, 10, 20, 30, 123, 456, DateTimeKind.Utc);
            var writer = new OutboxWriter(prefix, new FixedTimeProvider(createdAt));
            OutboxMessage[] messages =
            [
                CreateMessage(3, TraceHeaders, partition: 1, messageId: FrameIdBase + 3),
                CreateMessage(4, messageId: FrameIdBase + 4),
                CreateMessage(5, producerKey: "orders-primary", messageId: FrameIdBase + 5),
            ];

            await SendAsync<object?>(database, async transaction =>
            {
                await writer.EmitFrameAsync(transaction, messages);
                return null;
            });

            var decoded = await ReadMessagesAsync(session.Channel, messages.Length, session.Cts.Token);
            for (var i = 0; i < messages.Length; i++)
            {
                AssertSameMessage(decoded[i], messages[i].Id, messages[i]);
                decoded[i].CreatedAt.ShouldBe(createdAt);
            }
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_MessageReachesWalOnlyOnCommit_RollbackLeavesNothing()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            await connection.OpenAsync();

            await using (var rolledBack = await connection.BeginTransactionAsync())
            {
                await writer.EmitMessageAsync(rolledBack, CreateMessage(1));
                await rolledBack.RollbackAsync();
            }

            await using (var pending = await connection.BeginTransactionAsync())
            {
                await writer.EmitMessageAsync(pending, CreateMessage(2));
                await Task.Delay(TimeSpan.FromMilliseconds(500));
                session.Channel.Reader.TryRead(out _).ShouldBeFalse();
                await pending.CommitAsync();
            }

            var committedId = await SendAsync(database, transaction => writer.EmitMessageAsync(transaction, CreateMessage(3)));

            var decoded = await ReadMessagesAsync(session.Channel, 2, session.Cts.Token);
            decoded.Select(message => Encoding.UTF8.GetString(message.Key)).ShouldBe(["key-2", "key-3"]);
            decoded[1].Id.ShouldBe(committedId);
            decoded[1].Id.ShouldBeGreaterThan(decoded[0].Id);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_InvalidMessageOrFinishedTransaction_ThrowsAndSendsNothing()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            await connection.OpenAsync();

            NpgsqlTransaction committed;
            await using (committed = await connection.BeginTransactionAsync())
            {
                await Should.ThrowAsync<ArgumentException>(
                    () => writer.EmitMessageAsync(committed, new OutboxMessage { Topic = " " }));
                await Should.ThrowAsync<ArgumentException>(
                    () => writer.PublishMessageAsync(committed, new OutboxMessage { Id = 5, Topic = "orders.events" }));
                await Should.ThrowAsync<ArgumentException>(
                    () => writer.EmitFrameAsync(
                        committed,
                        [new OutboxMessage { Id = 1, Topic = "orders.events" }, new OutboxMessage { Id = 1, Topic = "orders.events" }]));
                await committed.CommitAsync();

                // завершённая, но ещё не освобождённая транзакция: иначе команда ушла бы в автocommit
                await Should.ThrowAsync<InvalidOperationException>(() => writer.EmitMessageAsync(committed, CreateMessage(1)));
            }

            // освобождённая транзакция
            await Should.ThrowAsync<InvalidOperationException>(() => writer.EmitMessageAsync(committed, CreateMessage(1)));

            await using (var rolledBack = await connection.BeginTransactionAsync())
            {
                await rolledBack.RollbackAsync();

                await Should.ThrowAsync<InvalidOperationException>(
                    () => writer.PublishMessageAsync(rolledBack, CreateMessage(1)));
            }

            await SendAsync(database, transaction => writer.EmitMessageAsync(transaction, CreateMessage(2)));

            var decoded = (await ReadMessagesAsync(session.Channel, 1, session.Cts.Token)).ShouldHaveSingleItem();
            Encoding.UTF8.GetString(decoded.Key).ShouldBe("key-2");
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_InAmbientTransaction_ScopeCompletesWithOpenConnection_CommitsBusinessChangeAndMessages()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            await ExecuteAsync(database.ConnectionString, CreateOrdersTableSql);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            long emittedId;
            long publishedId;
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await connection.OpenAsync();
                await InsertOrderAsync(connection, 1);
                (emittedId, publishedId) = await SendAllThreeWaysAsync(writer, connection, 1);
                scope.Complete();
            }

            (await ScalarAsync<long>(database.ConnectionString, "SELECT COUNT(*) FROM orders")).ShouldBe(1);
            await AssertAmbientMessagesAsync(session, emittedId, publishedId, 1);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_InAmbientTransaction_ScopeCompletesAfterConnectionClosed_StillCommits()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            await ExecuteAsync(database.ConnectionString, CreateOrdersTableSql);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            long emittedId;
            long publishedId;
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await using var connection = new NpgsqlConnection(database.ConnectionString);
                await connection.OpenAsync();
                await InsertOrderAsync(connection, 2);
                (emittedId, publishedId) = await SendAllThreeWaysAsync(writer, connection, 2);
                scope.Complete();
            }

            // соединение закрыто до завершения scope — фиксация всё равно одна на бизнес-изменение и сообщения
            (await ScalarAsync<long>(database.ConnectionString, "SELECT COUNT(*) FROM orders")).ShouldBe(1);
            await AssertAmbientMessagesAsync(session, emittedId, publishedId, 2);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_InAmbientTransaction_ScopeRollsBack_LeavesNeitherRowNorMessage()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            await ExecuteAsync(database.ConnectionString, CreateOrdersTableSql);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await using var connection = new NpgsqlConnection(database.ConnectionString);
                await connection.OpenAsync();
                await InsertOrderAsync(connection, 6);
                await SendAllThreeWaysAsync(writer, connection, 6);

                // без Complete() — откат
            }

            (await ScalarAsync<long>(database.ConnectionString, "SELECT COUNT(*) FROM orders")).ShouldBe(0);
            await AssertOnlyMarkerAsync(database, session, writer, 9);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_InAmbientTransaction_ConnectionWithoutEnlistment_MessageFollowsScope_ChangeBeforeEnlistmentStaysCommitted()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            await ExecuteAsync(database.ConnectionString, CreateOrdersTableSql);
            var withoutEnlist = new NpgsqlConnectionStringBuilder(database.ConnectionString) { Enlist = false }
                .ConnectionString;
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await using var connection = new NpgsqlConnection(withoutEnlist);
                await connection.OpenAsync();
                await InsertOrderAsync(connection, 4);
                await writer.EmitMessageAsync(connection, CreateMessage(4));
            }

            // сообщение следует исходу scope — enlistment выполнен помощником; бизнес-изменение,
            // сделанное до enlistment, драйвер зафиксировал автocommit — откат scope его не тронул
            (await ScalarAsync<long>(database.ConnectionString, "SELECT COUNT(*) FROM orders")).ShouldBe(1);
            long committedId;
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await using var connection = new NpgsqlConnection(withoutEnlist);
                await connection.OpenAsync();
                committedId = await writer.EmitMessageAsync(connection, CreateMessage(5));
                scope.Complete();
            }

            var decoded = await ReadMessagesAsync(session.Channel, 1, session.Cts.Token);
            AssertSameMessage(decoded[0], committedId, CreateMessage(5));
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_OutsideAmbientTransaction_ThrowsAndSendsNothing()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            await connection.OpenAsync();

            var failure = await Should.ThrowAsync<InvalidOperationException>(
                () => writer.EmitMessageAsync(connection, CreateMessage(1)));
            failure.Message.ShouldBe("Ambient-транзакция отсутствует.");
            await Should.ThrowAsync<InvalidOperationException>(() => writer.PublishMessageAsync(connection, CreateMessage(1)));
            await Should.ThrowAsync<InvalidOperationException>(
                () => writer.EmitFrameAsync(connection, [CreateMessage(3, messageId: FrameIdBase + 3)]));

            await AssertOnlyMarkerAsync(database, session, writer, 2);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_ConnectionEnlistedInAnotherAmbientTransaction_ThrowsAndSendsNothing()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            await ExecuteAsync(database.ConnectionString, CreateOrdersTableSql);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            await using var connection = new NpgsqlConnection(database.ConnectionString);
            using (var outer = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await connection.OpenAsync();
                await InsertOrderAsync(connection, 7);
                using (var inner = new TransactionScope(
                    TransactionScopeOption.RequiresNew,
                    TransactionScopeAsyncFlowOption.Enabled))
                {
                    // соединение участвует во внешней транзакции, текущая — другая
                    await Should.ThrowAsync<InvalidOperationException>(
                        () => writer.EmitMessageAsync(connection, CreateMessage(7)));
                    inner.Complete();
                }

                // outer не завершается: откат
            }

            (await ScalarAsync<long>(database.ConnectionString, "SELECT COUNT(*) FROM orders")).ShouldBe(0);
            await AssertOnlyMarkerAsync(database, session, writer, 8);
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Send_UnderExecuteOnlyRole_SendsByAllThreeWays()
    {
        var database = await CreateMigratedDatabaseAsync();
        var role = $"it_writer_{Guid.NewGuid():N}";
        try
        {
            await fixture.ExecuteAsync(
                $"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD '{WriterPassword}'");
            await GrantEmitFunctionsAsync(database, role);
            foreach (var signature in EmitFunctionSignatures)
            {
                (await ScalarAsync<bool>(database.ConnectionString, "SELECT has_function_privilege($1, $2, 'EXECUTE')", role, signature))
                    .ShouldBeTrue(signature);
            }

            (await ScalarAsync<bool>(
                database.ConnectionString, "SELECT has_function_privilege('public', $1, 'EXECUTE')", EmitFunctionSignatures[1]))
                .ShouldBeFalse();
            (await ScalarAsync<bool>(
                database.ConnectionString, "SELECT has_table_privilege($1, 'outbox.messages_partitioned', 'INSERT')", role))
                .ShouldBeFalse();
            (await ScalarAsync<bool>(
                database.ConnectionString, "SELECT has_sequence_privilege($1, 'outbox.wal_messages_id_seq', 'USAGE')", role))
                .ShouldBeFalse();

            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            var writer = new OutboxWriter(prefix);
            var connectionString = new NpgsqlConnectionStringBuilder(database.ConnectionString)
            {
                Username = role,
                Password = WriterPassword,
                Pooling = false,
            }.ConnectionString;
            OutboxMessage[] frame =
            [
                CreateMessage(3, TraceHeaders, partition: 1, messageId: FrameIdBase + 3),
                CreateMessage(4, messageId: FrameIdBase + 4),
            ];
            long emittedId;
            long publishedId;
            await using (var connection = new NpgsqlConnection(connectionString))
            {
                await connection.OpenAsync();
                await using var transaction = await connection.BeginTransactionAsync();
                emittedId = await writer.EmitMessageAsync(transaction, CreateMessage(1, partition: 2));
                publishedId = await writer.PublishMessageAsync(transaction, CreateMessage(2, producerKey: "orders-primary"));
                await writer.EmitFrameAsync(transaction, frame);
                await transaction.CommitAsync();

                // за пределами выданных прав роль бессильна
                (await Should.ThrowAsync<PostgresException>(
                    () => new NpgsqlCommand(
                            "INSERT INTO outbox.messages_partitioned (topic, key, body) VALUES ('t', '\\x00'::bytea, '\\x00'::bytea)",
                            connection)
                        .ExecuteNonQueryAsync()))
                    .SqlState.ShouldBe("42501");
                (await Should.ThrowAsync<PostgresException>(
                    () => new NpgsqlCommand("SELECT nextval('outbox.wal_messages_id_seq')", connection).ExecuteScalarAsync()))
                    .SqlState.ShouldBe("42501");
            }

            var decoded = await ReadMessagesAsync(session.Channel, 4, session.Cts.Token);
            AssertSameMessage(decoded[0], emittedId, CreateMessage(1, partition: 2));
            AssertSameMessage(decoded[1], publishedId, CreateMessage(2, producerKey: "orders-primary"));
            AssertSameMessage(decoded[2], frame[0].Id, frame[0]);
            AssertSameMessage(decoded[3], frame[1].Id, frame[1]);
            (await ScalarAsync<long>(
                database.ConnectionString,
                $"SELECT COUNT(*) FROM {SchemaName}.messages_partitioned WHERE id = $1",
                publishedId)).ShouldBe(1);
        }
        finally
        {
            await DropDatabaseAsync(database);
            await fixture.ExecuteAsync($"DROP ROLE {role}");
        }
    }

    [Fact]
    public async Task Send_ByAllThreeWays_ArriveInKafkaWithKeysBodiesHeadersAndPartitions()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var eventsTopic = IntegrationFixture.NewName();
            await fixture.CreateTopicAsync(eventsTopic, EventsTopicPartitions);
            var checkpointTopic = IntegrationFixture.NewName();
            await fixture.CreateTopicAsync(checkpointTopic);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            await WithPublisherAsync(session, StartPublisher(session, checkpointTopic), async publisher =>
            {
                var writer = new OutboxWriter(prefix);
                OutboxMessage[] frame =
                [
                    CreateMessage(3, TraceHeaders, partition: 1, messageId: FrameIdBase + 3, topic: eventsTopic),
                    CreateMessage(4, messageId: FrameIdBase + 4, topic: eventsTopic),
                ];
                await SendAsync<object?>(database, async transaction =>
                {
                    await writer.EmitMessageAsync(
                        transaction, CreateMessage(1, TraceHeaders, partition: 2, topic: eventsTopic));
                    await writer.PublishMessageAsync(
                        transaction, CreateMessage(2, producerKey: "orders-primary", topic: eventsTopic));
                    await writer.EmitFrameAsync(transaction, frame);
                    return null;
                });

                await WaitForSentAsync(session, publisher, 4);
                var consumed = fixture.ConsumeTopic(eventsTopic, expected: 4, idleWindow: TimeSpan.FromSeconds(2));
                var byKey = consumed.ToDictionary(result => Encoding.UTF8.GetString(result.Message.Key));

                byKey.Count.ShouldBe(4);
                byKey["key-1"].Partition.Value.ShouldBe(2);
                UTF8(byKey["key-1"].Message.Value).ShouldBe("{\"order\":1}");
                UTF8(byKey["key-1"].Message.Headers.GetLastBytes("traceId")).ShouldBe("abc-123");
                UTF8(byKey["key-1"].Message.Headers.GetLastBytes("источник")).ShouldBe("заказы");
                byKey["key-2"].Partition.Value.ShouldBeInRange(0, EventsTopicPartitions - 1);
                UTF8(byKey["key-2"].Message.Value).ShouldBe("{\"order\":2}");
                byKey["key-2"].Message.Headers.Count.ShouldBe(0);
                byKey["key-3"].Partition.Value.ShouldBe(1);
                UTF8(byKey["key-3"].Message.Value).ShouldBe("{\"order\":3}");
                UTF8(byKey["key-3"].Message.Headers.GetLastBytes("traceId")).ShouldBe("abc-123");
                byKey["key-4"].Partition.Value.ShouldBeInRange(0, EventsTopicPartitions - 1);
                UTF8(byKey["key-4"].Message.Value).ShouldBe("{\"order\":4}");
            });
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    [Fact]
    public async Task Headers_AcceptedByHelper_AreExactlyHeadersServicePublishes()
    {
        var database = await CreateMigratedDatabaseAsync();
        try
        {
            var eventsTopic = IntegrationFixture.NewName();
            await fixture.CreateTopicAsync(eventsTopic);
            var checkpointTopic = IntegrationFixture.NewName();
            await fixture.CreateTopicAsync(checkpointTopic);
            var prefix = IntegrationFixture.NewName();
            await using var session = await StartReaderAsync(database, prefix);
            await WithPublisherAsync(session, StartPublisher(session, checkpointTopic), async publisher =>
            {
                string[] samples =
                [
                    "{}",
                    "{\"a\":\"b\"}",
                    "{\"a\":\"b\",\"a\":\"c\"}",
                    "{\"\":\"empty name\"}",
                    "{\"к\":\"值 🚀\"}",
                    "{ \"a\" : \"line\\nbreak \\\"quoted\\\" \\\\ back\" }",
                    "{\"a\":1}",
                    "{\"a\":true}",
                    "{\"a\":null}",
                    "{\"a\":{\"b\":\"c\"}}",
                    "{\"a\":[\"b\"]}",
                    "[]",
                    "null",
                    "\"text\"",
                    "{\"a\":",
                ];

                // заголовки — сырые строки: помощник не даёт построить некорректные
                var frames = samples.Select((json, index) => new ServiceMessage
                {
                    Id = index + 1,
                    Topic = eventsTopic,
                    Key = Encoding.UTF8.GetBytes($"h-{index}"),
                    Body = [],
                    Headers = json,
                    CreatedAt = DateTime.UtcNow,
                }).ToArray();
                await ExecuteAsync(
                    database.ConnectionString,
                    "SELECT pg_logical_emit_message(true, $1, $2)",
                    prefix,
                    WalOutboxFrameCodec.Encode(frames));

                // при повторе имени сервис публикует последнее значение — как и помощник
                var accepted = new Dictionary<string, OutboxHeaders>();
                for (var index = 0; index < samples.Length; index++)
                {
                    if (TryParseHeaders(samples[index]) is { } headers)
                    {
                        accepted.Add($"h-{index}", headers);
                    }
                }

                accepted.Count.ShouldBe(6);
                await WaitForSentAsync(session, publisher, accepted.Count);
                var consumed = fixture.ConsumeTopic(eventsTopic, expected: accepted.Count, idleWindow: TimeSpan.FromSeconds(2));

                consumed.Select(result => Encoding.UTF8.GetString(result.Message.Key))
                    .ShouldBe(accepted.Keys, ignoreOrder: true);
                foreach (var result in consumed)
                {
                    using var document = JsonDocument.Parse(accepted[Encoding.UTF8.GetString(result.Message.Key)].ToJson());
                    var expectedHeaders = document.RootElement.EnumerateObject()
                        .Select(property => (property.Name, property.Value.GetString()!))
                        .ToList();
                    result.Message.Headers
                        .Select(header => (header.Key, Encoding.UTF8.GetString(header.GetValueBytes())))
                        .ShouldBe(expectedHeaders);
                }

                var text = await MetricsExport.ExportAsync(session.Registry);
                MetricsExport.ReadValue(text, "outbox_skipped_messages_total", session.SlotName, "headers")
                    .ShouldBe(samples.Length - accepted.Count);
            });
        }
        finally
        {
            await DropDatabaseAsync(database);
        }
    }

    private async Task<TestDatabase> CreateMigratedDatabaseAsync()
    {
        var databaseName = $"it_writer_{Guid.NewGuid():N}";
        await fixture.ExecuteAsync($"CREATE DATABASE {databaseName}");
        var connectionString = new NpgsqlConnectionStringBuilder(ServerConnectionString) { Database = databaseName }
            .ConnectionString;
        await ExecuteAsync(connectionString, $"CREATE SCHEMA {SchemaName}");
        var migration = CdcOutboxMigrator.Upgrade(connectionString);
        migration.Successful.ShouldBeTrue(migration.Error?.ToString());
        return new TestDatabase(databaseName, connectionString);
    }

    private Task DropDatabaseAsync(TestDatabase database) =>
        fixture.ExecuteAsync($"DROP DATABASE {database.Name} WITH (FORCE)");

    private async Task GrantEmitFunctionsAsync(TestDatabase database, string role)
    {
        await fixture.ExecuteAsync($"GRANT CONNECT ON DATABASE {database.Name} TO {role}");
        await ExecuteAsync(database.ConnectionString, $"GRANT USAGE ON SCHEMA {SchemaName} TO {role}");
        foreach (var signature in EmitFunctionSignatures)
        {
            await ExecuteAsync(database.ConnectionString, $"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC");
            await ExecuteAsync(database.ConnectionString, $"GRANT EXECUTE ON FUNCTION {signature} TO {role}");
        }
    }

    private async Task<ReadingSession> StartReaderAsync(TestDatabase database, string prefix)
    {
        var slotName = IntegrationFixture.NewName();
        await ExecuteAsync(
            database.ConnectionString, "SELECT lsn FROM pg_create_logical_replication_slot($1, 'pgoutput')", slotName);

        var registry = new CollectorRegistry();
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = DisabledHeartbeatSeconds,
            RetryDelaySeconds = 1,
            FinalCheckpointWaitSeconds = 1,
        });
        var postgresOptions = Options.Create(new PostgresOptions { ConnectionString = database.ConnectionString });
        var replicationOptions = Options.Create(
            new ReplicationOptions { SlotName = slotName, PublicationName = PublicationName });
        var storageOptions = Options.Create(new OutboxStorageOptions { WalMessagePrefix = prefix });
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var reader = new OutboxSlotReader(
            postgresOptions,
            replicationOptions,
            storageOptions,
            processorOptions,
            new OutboxHeartbeatEmitter(
                postgresOptions,
                replicationOptions,
                storageOptions,
                processorOptions,
                TimeProvider.System,
                NullLogger<OutboxHeartbeatEmitter>.Instance),
            progress,
            TimeProvider.System,
            metrics,
            new MalformedMessageHandler(metrics, NullLogger<MalformedMessageHandler>.Instance),
            NullLogger<OutboxSlotReader>.Instance);
        var channel = Channel.CreateBounded<ServiceMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        return new ReadingSession(
            slotName, registry, metrics, progress, processorOptions, channel, cts, reader.ReadAsync(channel.Writer, cts.Token));
    }

    private PublisherSession StartPublisher(ReadingSession session, string checkpointTopic)
    {
        var logger = new ErrorLogger<OutboxPublisher>();
        var publisher = new OutboxPublisher(
            fixture.TransactionalProducer,
            session.ProcessorOptions,
            TimeProvider.System,
            session.Metrics,
            session.Progress,
            fixture.CreateCheckpointStore(session.SlotName, checkpointTopic),
            new MalformedMessageHandler(session.Metrics, NullLogger<MalformedMessageHandler>.Instance),
            logger);
        return new PublisherSession(publisher.PublishAsync(session.Channel.Reader, CancellationToken.None), logger);
    }

    // ожидание завершения ограничено: недоставленное сообщение публикатор повторяет бесконечно
    private static async Task WithPublisherAsync(
        ReadingSession session,
        PublisherSession publisher,
        Func<PublisherSession, Task> body)
    {
        string? problem;
        try
        {
            await body(publisher);
        }
        catch (Exception failure)
        {
            problem = await StopPublisherAsync(session, publisher);
            throw new XunitException($"{failure}\n--- публикатор ---\n{problem ?? "завершился штатно"}\n{Describe(publisher)}");
        }

        problem = await StopPublisherAsync(session, publisher);
        problem.ShouldBeNull();
    }

    // возвращает описание проблемы завершения (null — публикатор завершился штатно)
    private static async Task<string?> StopPublisherAsync(ReadingSession session, PublisherSession publisher)
    {
        session.Channel.Writer.TryComplete();
        if (await Task.WhenAny(publisher.Publishing, Task.Delay(TimeSpan.FromSeconds(15))) != publisher.Publishing)
        {
            return "публикатор не завершился после завершения канала";
        }

        try
        {
            await publisher.Publishing;
            return null;
        }
        catch (Exception exception)
        {
            return "публикатор завершился ошибкой: " + exception.Message;
        }
    }

    private static string Describe(PublisherSession publisher) =>
        publisher.Logger.Errors.IsEmpty
            ? "ошибок публикатор не журналировал"
            : string.Join("\n", publisher.Logger.Errors);

    private static async Task WaitForSentAsync(ReadingSession session, PublisherSession publisher, int expected)
    {
        var delivered = await Wait.UntilAsync(async () =>
        {
            var exported = await MetricsExport.ExportAsync(session.Registry);
            return MetricsExport.ReadValue(exported, "outbox_processor_sent_messages_total", session.SlotName) >= expected;
        }, TimeSpan.FromSeconds(30));
        delivered.ShouldBeTrue($"не доставлено {expected} сообщений за отведённый таймаут\n{Describe(publisher)}");
    }

    private static async Task<T> SendAsync<T>(TestDatabase database, Func<NpgsqlTransaction, Task<T>> send)
    {
        await using var connection = new NpgsqlConnection(database.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var result = await send(transaction);
        await transaction.CommitAsync();
        return result;
    }

    // бизнес-изменение и сообщения всех трёх способов — в одной ambient-транзакции на одном соединении
    private static async Task<(long EmittedId, long PublishedId)> SendAllThreeWaysAsync(
        OutboxWriter writer,
        NpgsqlConnection connection,
        long id)
    {
        var emittedId = await writer.EmitMessageAsync(connection, CreateMessage(id));
        var publishedId = await writer.PublishMessageAsync(connection, CreateMessage(id + 1, producerKey: "orders-primary"));
        await writer.EmitFrameAsync(connection, [CreateMessage(id + 2, messageId: FrameIdBase + id + 2)]);
        return (emittedId, publishedId);
    }

    private static async Task AssertAmbientMessagesAsync(ReadingSession session, long emittedId, long publishedId, long id)
    {
        var decoded = await ReadMessagesAsync(session.Channel, 3, session.Cts.Token);
        AssertSameMessage(decoded[0], emittedId, CreateMessage(id));
        AssertSameMessage(decoded[1], publishedId, CreateMessage(id + 1, producerKey: "orders-primary"));
        AssertSameMessage(decoded[2], FrameIdBase + id + 2, CreateMessage(id + 2, messageId: FrameIdBase + id + 2));
    }

    // до сообщения-маркера, отправленного обычной транзакцией, ничего не дошло
    private async Task AssertOnlyMarkerAsync(TestDatabase database, ReadingSession session, OutboxWriter writer, long markerId)
    {
        var sentId = await SendAsync(database, transaction => writer.EmitMessageAsync(transaction, CreateMessage(markerId)));
        var decoded = await ReadMessagesAsync(session.Channel, 1, session.Cts.Token);
        AssertSameMessage(decoded[0], sentId, CreateMessage(markerId));
    }

    private static async Task InsertOrderAsync(NpgsqlConnection connection, long id)
    {
        await using var command = new NpgsqlCommand("INSERT INTO orders (id, note) VALUES ($1, $2)", connection);
        command.Parameters.Add(new() { Value = id });
        command.Parameters.Add(new() { Value = $"order-{id}" });
        await command.ExecuteNonQueryAsync();
    }

    private static OutboxMessage CreateMessage(
        long id,
        OutboxHeaders? headers = null,
        int? partition = null,
        string? producerKey = null,
        long messageId = 0,
        string topic = "orders.events") =>
        new()
        {
            Id = messageId,
            Topic = topic,
            Key = Encoding.UTF8.GetBytes($"key-{id}"),
            Body = Encoding.UTF8.GetBytes($"{{\"order\":{id}}}"),
            Headers = headers ?? OutboxHeaders.Empty,
            Partition = partition,
            ProducerKey = producerKey,
        };

    private static void AssertSameMessage(ServiceMessage actual, long expectedId, OutboxMessage expected)
    {
        actual.Id.ShouldBe(expectedId);
        actual.Topic.ShouldBe(expected.Topic);
        actual.Key.ShouldBe(expected.Key);
        actual.Body.ShouldBe(expected.Body);
        actual.Headers.ShouldBe(expected.Headers.ToJson());
        actual.Partition.ShouldBe(expected.Partition);
        actual.ProducerKey.ShouldBe(expected.ProducerKey);
        actual.IsHeartbeat.ShouldBeFalse();
    }

    private static OutboxHeaders? TryParseHeaders(string json)
    {
        try
        {
            return OutboxHeaders.FromJson(json);
        }
        catch (FormatException)
        {
            return null;
        }
    }

    private static string UTF8(byte[] bytes) => Encoding.UTF8.GetString(bytes);

    private static async Task<List<T>> QueryAsync<T>(
        string connectionString,
        string sql,
        Func<NpgsqlDataReader, T> map,
        params object?[] values)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = CreateCommand(sql, connection, values);
        await using var reader = await command.ExecuteReaderAsync();
        var results = new List<T>();
        while (await reader.ReadAsync())
        {
            results.Add(map(reader));
        }

        return results;
    }

    private static async Task<T> ScalarAsync<T>(string connectionString, string sql, params object?[] values)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = CreateCommand(sql, connection, values);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteAsync(string connectionString, string sql, params object?[] values)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = CreateCommand(sql, connection, values);
        await command.ExecuteNonQueryAsync();
    }

    private static NpgsqlCommand CreateCommand(string sql, NpgsqlConnection connection, object?[] values)
    {
        var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.Add(new() { Value = value ?? DBNull.Value });
        }

        return command;
    }

    private static async Task<List<ServiceMessage>> ReadMessagesAsync(
        Channel<ServiceMessage> channel,
        int expected,
        CancellationToken cancellationToken)
    {
        var messages = new List<ServiceMessage>();
        while (messages.Count < expected)
        {
            while (messages.Count < expected && channel.Reader.TryRead(out var message))
            {
                messages.Add(message);
            }

            if (messages.Count < expected)
            {
                await channel.Reader.WaitToReadAsync(cancellationToken);
            }
        }

        return messages;
    }

    private sealed record TestDatabase(string Name, string ConnectionString);

    private sealed record BackupRow(
        long Id,
        string Topic,
        byte[] Key,
        byte[] Body,
        string Headers,
        int? Partition,
        string? ProducerKey,
        DateTime CreatedAt);

    private sealed record ReadingSession(
        string SlotName,
        CollectorRegistry Registry,
        OutboxMetrics Metrics,
        ReplicationProgress Progress,
        IOptions<ProcessorOptions> ProcessorOptions,
        Channel<ServiceMessage> Channel,
        CancellationTokenSource Cts,
        Task Reading) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Cts.CancelAsync();
            await Wait.SwallowAsync(Reading);
            Channel.Writer.TryComplete();
            Cts.Dispose();
        }
    }

    private sealed record PublisherSession(Task Publishing, ErrorLogger<OutboxPublisher> Logger);

    private sealed class ErrorLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<string> Errors { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
            {
                Errors.Enqueue($"{formatter(state, exception)} | {exception}");
            }
        }
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
