using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.IntegrationTests;

public sealed class IntegrationFixture : IDisposable
{
    private readonly IConfiguration _environmentConfiguration = new ConfigurationBuilder()
        .AddEnvironmentVariables()
        .Build();

    private readonly string _connectionString;

    public IntegrationFixture()
    {
        _connectionString = BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection)
            .Value.ConnectionString;
        var bootstrapServers = BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection)
            .Value.BootstrapServers;
        AdminClient = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers })
            .Build();
        Producer = new ProducerBuilder<byte[], byte[]>(new ProducerConfig { BootstrapServers = bootstrapServers })
            .Build();
        // конвейер публикует только транзакциями (Begin/Commit), обычный Producer
        // не подошёл; transactional.id уникален на прогон, чтобы не блокировать
        // продюсеров других прогонов
        TransactionalProducer = new ProducerBuilder<byte[], byte[]>(new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            TransactionalId = $"it-transactional-{Guid.NewGuid():N}",
        }).Build();
        TransactionalProducer.InitTransactions(TimeSpan.FromSeconds(30));
    }

    public IAdminClient AdminClient { get; }

    public IProducer<byte[], byte[]> Producer { get; }

    public IProducer<byte[], byte[]> TransactionalProducer { get; }

    public IOptions<TOptions> BuildOptions<TOptions>(string section, params (string Key, string? Value)[] overrides)
        where TOptions : class
    {
        var configuration = new ConfigurationBuilder()
            .AddConfiguration(_environmentConfiguration)
            .AddInMemoryCollection(overrides.Select(pair => KeyValuePair.Create(pair.Key, pair.Value)))
            .Build();

        var services = new ServiceCollection();
        services.AddOptions<TOptions>()
            .Bind(configuration.GetSection(section))
            .ValidateDataAnnotations();

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<TOptions>>();
        _ = options.Value;
        return options;
    }

    public async Task ExecuteAsync(string sql, params object?[] values)
    {
        await using var connection = await OpenConnectionAsync();
        await using var command = CreateCommand(sql, connection, values);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<IReadOnlyList<T>> QueryAsync<T>(string sql, Func<NpgsqlDataReader, T> map, params object?[] values)
    {
        await using var connection = await OpenConnectionAsync();
        await using var command = CreateCommand(sql, connection, values);
        await using var reader = await command.ExecuteReaderAsync();
        var results = new List<T>();
        while (await reader.ReadAsync())
        {
            results.Add(map(reader));
        }

        return results;
    }

    public Task<IReadOnlyList<SlotState>> GetSlotsAsync(string slotName) =>
        QueryAsync(
            "SELECT slot_name, plugin, failover, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            reader => new SlotState(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetString(3)),
            slotName);

    public static string NewName() => $"it_{Guid.NewGuid():N}";

    public static OutboxMessage SingleByteMessage(string topic, long id) =>
        CreateMessage(id, topic, [(byte)id], [(byte)id], DateTime.UtcNow);

    public static OutboxMessage CreateMessage(long id, string topic, byte[] key, byte[] body, DateTime createdAt) =>
        new()
        {
            Id = id,
            Topic = topic,
            Key = key,
            Body = body,
            Headers = "{}",
            CreatedAt = createdAt,
        };

    public Task CreateEmptyPublicationAsync(string publicationName) =>
        ExecuteAsync($"CREATE PUBLICATION {publicationName} WITH (publish = 'insert')");

    public Task EmitOutboxMessagesAsync(string prefix, params OutboxMessage[] messages) =>
        ExecuteAsync("SELECT pg_logical_emit_message(true, $1, $2)", prefix, WalOutboxFrameCodec.Encode(messages));

    public async Task<ulong> EmitOutboxMessagesAtAsync(string prefix, params OutboxMessage[] messages)
    {
        var lsn = await QueryAsync(
            "SELECT pg_logical_emit_message(true, $1, $2)::text",
            reader => LsnText.TryParse(reader.GetString(0))!.Value,
            prefix,
            WalOutboxFrameCodec.Encode(messages));
        return lsn.Single();
    }

    // кадры одной транзакции источника: в WAL они идут между общими BEGIN и COMMIT
    public async Task EmitFramesInTransactionAsync(string prefix, params byte[][] frames)
    {
        await using var connection = await OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        foreach (var frame in frames)
        {
            await using var command = new NpgsqlCommand(
                "SELECT pg_logical_emit_message(true, $1, $2)",
                connection,
                transaction);
            command.Parameters.Add(new() { Value = prefix });
            command.Parameters.Add(new() { Value = frame });
            await command.ExecuteNonQueryAsync();
        }

        await transaction.CommitAsync();
    }

    // идентичность кластера primary читается с сервера: ридер сверяет её с IDENTIFY_SYSTEM
    public async Task<ReplicationProgress> CreateReplicationProgressAsync()
    {
        var identity = (await QueryAsync(
            "SELECT system_identifier, " +
            "('x' || left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8))::bit(32)::integer " +
            "FROM pg_catalog.pg_control_system()",
            reader => new ClusterIdentity(reader.GetInt64(0), reader.GetInt32(1)))).Single();
        var progress = new ReplicationProgress();
        progress.SetIdentity(identity);
        return progress;
    }

    public OutboxSlotReader CreateReader(
        string publicationName,
        string prefix,
        string slotName,
        IOptions<ProcessorOptions> processorOptions,
        ReplicationProgress progress,
        OutboxMetrics metrics,
        ILogger<MalformedMessageHandler>? malformedLogger = null)
    {
        var postgresOptions = BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection);
        var storageOptions = Options.Create(new OutboxStorageOptions { WalMessagePrefix = prefix });
        return new OutboxSlotReader(
            postgresOptions,
            Options.Create(new ReplicationOptions { SlotName = slotName, PublicationName = publicationName }),
            storageOptions,
            processorOptions,
            CreateHeartbeat(slotName, storageOptions, processorOptions, postgresOptions),
            progress,
            TimeProvider.System,
            metrics,
            CreateMalformedMessageHandler(metrics, malformedLogger),
            NullLogger<OutboxSlotReader>.Instance);
    }

    public MalformedMessageHandler CreateMalformedMessageHandler(
        OutboxMetrics metrics,
        ILogger<MalformedMessageHandler>? logger = null) =>
        new(metrics, logger ?? NullLogger<MalformedMessageHandler>.Instance);

    public OutboxHeartbeatEmitter CreateHeartbeat(
        string slotName,
        IOptions<OutboxStorageOptions> storageOptions,
        IOptions<ProcessorOptions> processorOptions,
        IOptions<PostgresOptions> postgresOptions) =>
        new(
            postgresOptions,
            Options.Create(new ReplicationOptions { SlotName = slotName }),
            storageOptions,
            processorOptions,
            TimeProvider.System,
            NullLogger<OutboxHeartbeatEmitter>.Instance);

    public CheckpointStore CreateCheckpointStore(string slotName, string checkpointTopic) =>
        new(
            TransactionalProducer,
            BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                (KafkaOptions.ConfigurationSection + ":CheckpointTopic", checkpointTopic)),
            Options.Create(new ReplicationOptions { SlotName = slotName }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);

    public Task CreateLogicalSlotAsync(string slotName, string plugin = "pgoutput", bool? failover = null) =>
        failover is null
            ? ExecuteAsync("SELECT lsn FROM pg_create_logical_replication_slot($1, $2)", slotName, plugin)
            : ExecuteAsync(
                "SELECT lsn FROM pg_create_logical_replication_slot(slot_name => $1, plugin => $2, failover => $3)",
                slotName,
                plugin,
                failover);

    public async Task CreateTopicAsync(string topicName, int partitions = 1)
    {
        await AdminClient.CreateTopicsAsync(new[]
        {
            new TopicSpecification { Name = topicName, NumPartitions = partitions, ReplicationFactor = 1 },
        });
        for (var attempt = 0; attempt < 60; attempt++)
        {
            var metadata = AdminClient.GetMetadata(topicName, TimeSpan.FromSeconds(5));
            var topic = metadata.Topics.SingleOrDefault(candidate => candidate.Topic == topicName);
            if (topic is not null && topic.Partitions.All(partition => partition.Leader >= 0))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(500));
        }

        throw new TimeoutException($"Топик '{topicName}' не получил лидеров партиций за 30 с после создания.");
    }

    public List<ConsumeResult<byte[], byte[]>> ConsumeTopic(
        string topic,
        int expected,
        TimeSpan? idleWindow = null,
        int fetchMessageMaxBytes = 1_048_576)
    {
        var bootstrapServers = BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection)
            .Value.BootstrapServers;
        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = NewName(),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            // события публикуются транзакциями: читаем только зафиксированное
            IsolationLevel = IsolationLevel.ReadCommitted,
            MessageMaxBytes = fetchMessageMaxBytes,
        }).Build();
        consumer.Subscribe(topic);

        var results = new List<ConsumeResult<byte[], byte[]>>();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (results.Count < expected && DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromSeconds(2));
            if (result is not null)
            {
                results.Add(result);
            }
        }

        var idleUntil = DateTime.UtcNow + (idleWindow ?? TimeSpan.Zero);
        while (DateTime.UtcNow < idleUntil)
        {
            var extra = consumer.Consume(TimeSpan.FromSeconds(1));
            if (extra is not null)
            {
                results.Add(extra);
            }
        }

        return results;
    }

    public void Dispose()
    {
        Producer.Dispose();
        TransactionalProducer.Dispose();
        AdminClient.Dispose();
    }

    private async Task<NpgsqlConnection> OpenConnectionAsync()
    {
        var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(CancellationToken.None);
        return connection;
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
}
