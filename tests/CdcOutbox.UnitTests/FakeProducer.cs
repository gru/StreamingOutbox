using Confluent.Kafka;

namespace CdcOutbox.UnitTests;

internal sealed class FakeProducer(Func<Message<byte[], byte[]>, int, Task<DeliveryResult<byte[], byte[]>>>? deliver = null)
    : IProducer<byte[], byte[]>
{
    private readonly Func<Message<byte[], byte[]>, int, Task<DeliveryResult<byte[], byte[]>>> _deliver =
        deliver ?? (static (_, _) => Task.FromResult(new DeliveryResult<byte[], byte[]> { Status = PersistenceStatus.Persisted }));

    private readonly object _gate = new();
    private readonly List<string> _transactionCalls = [];
    private readonly List<(string Topic, Partition Partition, Message<byte[], byte[]> Message)> _produced = [];
    private int _attempts;
    private bool _initialized;

    /// <summary>
    /// Фабрика исключения CommitTransaction (имитация fencing или сбоя фиксации
    /// транзакции); вызывается на каждом commit.
    /// </summary>
    public Func<Exception?>? OnCommit { get; set; }

    /// <summary>
    /// Фабрика исключения BeginTransaction (имитация fencing при открытии транзакции).
    /// </summary>
    public Func<Exception?>? OnBegin { get; set; }

    /// <summary>
    /// Фабрика исключения AbortTransaction (имитация fencing при откате транзакции).
    /// </summary>
    public Func<Exception?>? OnAbort { get; set; }

    /// <summary>
    /// Фабрика исключения InitTransactions (имитация fencing при инициализации).
    /// </summary>
    public Func<Exception?>? OnInitTransactions { get; set; }

    /// <summary>
    /// Вызван ли Dispose (сервис периода лидерства освобождает продюсер скоупом).
    /// </summary>
    public bool Disposed { get; private set; }

    public List<string> TransactionCalls
    {
        get
        {
            lock (_gate)
            {
                return [.. _transactionCalls];
            }
        }
    }

    public List<(string Topic, Partition Partition, Message<byte[], byte[]> Message)> Produced
    {
        get
        {
            lock (_gate)
            {
                return [.. _produced];
            }
        }
    }

    string IClient.Name => "fake";

    Handle IClient.Handle => throw new NotSupportedException("Дескриптор нативного клиента у фейка недоступен.");

    int IClient.AddBrokers(string brokers) => 0;

    void IClient.SetSaslCredentials(string username, string password)
    {
    }

    int IProducer<byte[], byte[]>.Poll(TimeSpan timeout) => 0;

    int IProducer<byte[], byte[]>.Flush(TimeSpan timeout) => 0;

    void IProducer<byte[], byte[]>.Flush(CancellationToken cancellationToken)
    {
    }

    Task<DeliveryResult<byte[], byte[]>> IProducer<byte[], byte[]>.ProduceAsync(
        string topic,
        Message<byte[], byte[]> message,
        CancellationToken cancellationToken)
    {
        AddProduced(topic, Partition.Any, message);
        return _deliver(message, _attempts++);
    }

    Task<DeliveryResult<byte[], byte[]>> IProducer<byte[], byte[]>.ProduceAsync(
        TopicPartition topicPartition,
        Message<byte[], byte[]> message,
        CancellationToken cancellationToken)
    {
        AddProduced(topicPartition.Topic, topicPartition.Partition, message);
        return _deliver(message, _attempts++);
    }

    void IProducer<byte[], byte[]>.Produce(
        string topic,
        Message<byte[], byte[]> message,
        Action<DeliveryReport<byte[], byte[]>>? deliveryHandler) =>
        throw new NotSupportedException("Синхронная отправка публикатором не используется.");

    void IProducer<byte[], byte[]>.Produce(
        TopicPartition topicPartition,
        Message<byte[], byte[]> message,
        Action<DeliveryReport<byte[], byte[]>>? deliveryHandler) =>
        throw new NotSupportedException("Синхронная отправка публикатором не используется.");

    void IProducer<byte[], byte[]>.InitTransactions(TimeSpan timeout)
    {
        if (OnInitTransactions?.Invoke() is { } initFailure)
        {
            throw initFailure;
        }

        if (_initialized)
        {
            // как реальный клиент: повторный InitTransactions на готовом
            // продюсере невалиден — продюсер пересоздаётся на каждый период лидерства
            throw new KafkaException(new Error(ErrorCode.Local_State, "Operation not valid in state Ready"));
        }

        _initialized = true;
        RecordCall("init");
    }

    void IProducer<byte[], byte[]>.BeginTransaction()
    {
        if (OnBegin?.Invoke() is { } beginFailure)
        {
            throw beginFailure;
        }

        RecordCall("begin");
    }

    void IProducer<byte[], byte[]>.CommitTransaction(TimeSpan timeout)
    {
        RecordCall("commit");
        if (OnCommit?.Invoke() is { } failure)
        {
            throw failure;
        }
    }

    void IProducer<byte[], byte[]>.CommitTransaction()
    {
        RecordCall("commit");
        if (OnCommit?.Invoke() is { } failure)
        {
            throw failure;
        }
    }

    void IProducer<byte[], byte[]>.AbortTransaction(TimeSpan timeout)
    {
        RecordCall("abort");
        if (OnAbort?.Invoke() is { } abortFailure)
        {
            throw abortFailure;
        }
    }

    void IProducer<byte[], byte[]>.AbortTransaction()
    {
        RecordCall("abort");
        if (OnAbort?.Invoke() is { } abortFailure)
        {
            throw abortFailure;
        }
    }

    void IProducer<byte[], byte[]>.SendOffsetsToTransaction(
        IEnumerable<TopicPartitionOffset> offsets,
        IConsumerGroupMetadata groupMetadata,
        TimeSpan timeout)
    {
    }

    void IDisposable.Dispose()
    {
        Disposed = true;
    }

    private void AddProduced(string topic, Partition partition, Message<byte[], byte[]> message)
    {
        lock (_gate)
        {
            _produced.Add((Topic: topic, Partition: partition, Message: message));
        }
    }

    private void RecordCall(string call)
    {
        lock (_gate)
        {
            _transactionCalls.Add(call);
        }
    }
}
