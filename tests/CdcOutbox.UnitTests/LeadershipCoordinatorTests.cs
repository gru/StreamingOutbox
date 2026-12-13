using System.Text;
using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class LeadershipCoordinatorTests
{
    [Fact]
    public async Task Grant_RegistersFailover_InitsProducerBeforeChecks_RunsDelivery()
    {
        var harness = new Harness(messages: [CreateMessage(0x100)]);

        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var leading = await TestWait.WaitForAsync(
            () => harness.Coordinator.IsLeading && harness.Reader.Held.Task.IsCompleted,
            TimeSpan.FromSeconds(10));

        leading.ShouldBeTrue();
        harness.Checks.Invocations.ShouldBe(1);
        harness.Producer.TransactionCalls.First().ShouldBe("init");
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 1");
        // запись в канал и публикация — независимые асинхронные шаги:
        // ждём появления записей (событие + checkpoint той же транзакцией).
        // Поллинг по Count без перечисления: список пишет поток публикатора
        var delivered = await TestWait.WaitForAsync(
            () => harness.Producer.Produced.Count >= 2,
            TimeSpan.FromSeconds(10));
        delivered.ShouldBeTrue();
        harness.Producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        harness.Producer.Produced.Count(entry => entry.Topic == "cdc-checkpoints").ShouldBe(1);
    }

    [Fact]
    public async Task Revoke_StopsDelivery_Deactivates_WithoutReinit()
    {
        var harness = new Harness(messages: [CreateMessage(0x100)]);
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        await TestWait.WaitForAsync(() => harness.Coordinator.IsLeading, TimeSpan.FromSeconds(10));

        harness.Coordinator.HandlePartitionsRevoked();

        harness.Coordinator.IsLeading.ShouldBeFalse();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 0");
        harness.Producers.Count.ShouldBe(1);
        harness.Producer.TransactionCalls.Count(call => call == "init").ShouldBe(1);
    }

    [Fact]
    public async Task Grant_AfterRevoke_RecreatesProducer()
    {
        var harness = new Harness(messages: [CreateMessage(0x100)]);
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        await TestWait.WaitForAsync(() => harness.Coordinator.IsLeading, TimeSpan.FromSeconds(10));
        var firstTermProducer = harness.Producer;
        harness.Coordinator.HandlePartitionsRevoked();

        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var leading = await TestWait.WaitForAsync(() => harness.Coordinator.IsLeading, TimeSpan.FromSeconds(10));
        // подсчёт после остановки доставки: запись вызовов продюсера завершена
        harness.Coordinator.HandlePartitionsRevoked();

        leading.ShouldBeTrue();
        // второй период лидерства — свежий продюсер: повторный InitTransactions на готовом
        // экземпляре бросил бы KafkaException «Operation not valid in state Ready»
        harness.Producers.Count.ShouldBe(2);
        ReferenceEquals(harness.Producer, firstTermProducer).ShouldBeFalse();
        firstTermProducer.Disposed.ShouldBeTrue();
        foreach (var producer in harness.Producers)
        {
            producer.TransactionCalls.Count(call => call == "init").ShouldBe(1);
        }

        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task Grant_EmptyPartitions_Ignored()
    {
        var harness = new Harness();

        harness.Coordinator.HandlePartitionsAssigned([], CancellationToken.None);
        await Task.Delay(200);

        harness.Coordinator.IsLeading.ShouldBeFalse();
        harness.Producers.ShouldBeEmpty();
        harness.Checks.Invocations.ShouldBe(0);
    }

    [Fact]
    public async Task Revoke_InStandby_NoOp()
    {
        var harness = new Harness();

        harness.Coordinator.HandlePartitionsRevoked();
        await Task.Delay(50);

        harness.Coordinator.IsLeading.ShouldBeFalse();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task FencedDelivery_WhilePartitionHeld_RestartsTermWithFreshProducer(ErrorCode code)
    {
        // fencing в цикле доставки при удержании партиции: параллельный лидер этой эпохи
        // или таймаут транзакции — на заблокированном продюсере доставка не возобновить
        var commits = 0;
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            onCommit: () => Interlocked.Increment(ref commits) == 1
                ? new KafkaException(new Error(code))
                : null);
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        var restarted = await TestWait.WaitForAsync(
            () => harness.Checks.Invocations >= 2 && harness.Producers.Count == 2 && harness.Producer.Produced.Count >= 2,
            TimeSpan.FromSeconds(10));

        restarted.ShouldBeTrue();
        harness.Coordinator.IsLeading.ShouldBeTrue();
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        // перезапуск срока — не получение лидерства
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 1");

        // подсчёт после остановки доставки: запись вызовов продюсера завершена
        harness.Coordinator.HandlePartitionsRevoked();
        // заблокированный продюсер не опрашивается повторно; новый срок — свежий продюсер и стартовые проверки
        harness.Producers[0].TransactionCalls.ShouldBe(["init", "begin", "commit", "abort"]);
        harness.Producers[0].Disposed.ShouldBeTrue();
        harness.Producers[1].TransactionCalls.Count(call => call == "init").ShouldBe(1);
        harness.Producers[1].Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        harness.Producers[1].Produced.Count(entry => entry.Topic == "cdc-checkpoints").ShouldBe(1);
    }

    [Fact]
    public async Task FencedDelivery_AfterRevoke_StaysInStandby_WithoutRestart()
    {
        // fencing приходит, когда партиция уже отозвана: перезапуска срока быть не должно
        var commitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseCommit = new ManualResetEventSlim();
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            onCommit: () =>
            {
                commitEntered.TrySetResult();
                releaseCommit.Wait(TimeSpan.FromSeconds(10));
                return new KafkaException(new Error(ErrorCode.Local_Fenced));
            });
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        await commitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // отзыв блокируется до завершения цикла доставки (тот стоит в commit) — запускаем отдельно;
        // IsLeading сбрасывается остановкой срока — после очистки назначения партиций
        var revoke = Task.Run(() => harness.Coordinator.HandlePartitionsRevoked());
        var stopped = await TestWait.WaitForAsync(() => !harness.Coordinator.IsLeading, TimeSpan.FromSeconds(10));

        stopped.ShouldBeTrue();
        releaseCommit.Set();
        await revoke.WaitAsync(TimeSpan.FromSeconds(10));

        harness.Producers.Count.ShouldBe(1);
        harness.Checks.Invocations.ShouldBe(1);
        await Task.Delay(300);
        harness.Producers.Count.ShouldBe(1);
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task FencedDelivery_RepeatedRestarts_AppliesBackoffInsteadOfHotLoop()
    {
        // конкурирующий продюсер с тем же transactional.id (ошибка конфигурации):
        // каждый новый срок получает fencing — перезапуски идут с backoff, без горячего цикла
        var started = System.Diagnostics.Stopwatch.StartNew();
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            retryDelaySeconds: 1,
            onCommit: () => new KafkaException(new Error(ErrorCode.Local_Fenced)));
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var settled = await TestWait.WaitForAsync(
            () => harness.Checks.Invocations >= 3 && harness.Producers.Count >= 3,
            TimeSpan.FromSeconds(10));

        settled.ShouldBeTrue();
        // 1-й перезапуск мгновенный, 2-й подряд — через RetryBackoff (~1 с), без 0 мс hot-loop
        started.Elapsed.ShouldBeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(700));
        harness.Coordinator.HandlePartitionsRevoked();
    }

    [Fact]
    public async Task TerminalDeliveryFailure_FaultsForHost()
    {
        var harness = new Harness(
            failure: new PostgresException(
                "logical replication slot \"outbox_slot\" has been invalidated due to WAL removal",
                "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        await TestAssert.AssertThrowsAsync<InvalidOperationException>(harness.Coordinator.Fatal);

        harness.Coordinator.IsLeading.ShouldBeTrue();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task StartupChecksFailure_FaultsForHost()
    {
        var harness = new Harness();
        harness.Checks.FailureFactory = static () =>
            new StartupCheckException("Слот отсутствует, а checkpoint подтверждённо сохранён.");
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        await TestAssert.AssertThrowsAsync<InvalidOperationException>(harness.Coordinator.Fatal);

        harness.Coordinator.IsLeading.ShouldBeFalse();
        // терминальное нарушение — без повторов
        harness.Checks.Invocations.ShouldBe(1);
    }

    [Fact]
    public async Task StartupChecksTransientFailure_RetriesWithFreshProducer_ThenDelivers()
    {
        var harness = new Harness(messages: [CreateMessage(0x100)], retryDelaySeconds: 1);
        var attempts = 0;
        harness.Checks.FailureFactory = () => ++attempts == 1
            ? new NpgsqlException("Exception while reading from stream")
            : null;
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        var leading = await TestWait.WaitForAsync(
            () => harness.Coordinator.IsLeading && harness.Reader.Held.Task.IsCompleted,
            TimeSpan.FromSeconds(10));

        leading.ShouldBeTrue();
        harness.Checks.Invocations.ShouldBe(2);
        // каждая попытка — свежий скоуп: продюсер периода лидерства не течёт
        harness.Producers.Count.ShouldBe(2);
        harness.Producers[0].Disposed.ShouldBeTrue();
        foreach (var producer in harness.Producers)
        {
            producer.TransactionCalls.Count(call => call == "init").ShouldBe(1);
        }

        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task StartupChecksPersistentTransientFailure_KeepsRetrying_HostAlive()
    {
        var harness = new Harness(retryDelaySeconds: 1);
        harness.Checks.FailureFactory = static () => new NpgsqlException("Exception while reading from stream");
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        var retried = await TestWait.WaitForAsync(() => harness.Checks.Invocations >= 3, TimeSpan.FromSeconds(15));

        retried.ShouldBeTrue();
        harness.Coordinator.IsLeading.ShouldBeFalse();
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        harness.Producers.ShouldAllBe(producer => producer.Disposed);
        // останавливаем фоновый цикл повторов — тест не оставляет нагрузку
        harness.Coordinator.HandlePartitionsRevoked();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task InitTransactionsFenced_ReturnsToStandby_WithoutFatal(ErrorCode code)
    {
        var harness = new Harness(onInit: () => new KafkaException(new Error(code)));
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        // дольше паузы повтора: восстановления с новым продюсером быть не должно
        await Task.Delay(TimeSpan.FromSeconds(3));

        harness.Coordinator.IsLeading.ShouldBeFalse();
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        // fencing при инициализации — до стартовых проверок, повторов нет
        harness.Checks.Invocations.ShouldBe(0);
        harness.Producers.Count.ShouldBe(1);
    }

    [Fact]
    public async Task InitTransactions_TransactionTimeoutAboveEnvironmentLimit_FaultsForHost_WithoutRetries()
    {
        var harness = new Harness(onInit: () => new KafkaException(new Error(ErrorCode.InvalidTransactionTimeout)));
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        var error = await TestAssert.AssertThrowsAsync<StartupCheckException>(harness.Coordinator.Fatal);

        error.Message.ShouldContain("transaction.timeout.ms");
        error.Message.ShouldContain("transaction.max.timeout.ms");
        error.Message.ShouldContain("420000");
        harness.Coordinator.IsLeading.ShouldBeFalse();
        harness.Producers.ShouldHaveSingleItem().Disposed.ShouldBeTrue();
        await Task.Delay(TimeSpan.FromSeconds(3));

        harness.Producers.Count.ShouldBe(1);
        harness.Checks.Invocations.ShouldBe(0);
    }

    [Fact]
    public async Task ProducerRecoveryRequired_RestartsTermWithFreshProducerAndKeepsLeadership()
    {
        // последовательность реального клиента при недоступном координаторе: commit требует отката,
        // откат не завершается — продюсер непригоден, на месте не исправить
        var commits = 0;
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            onCommit: () => Interlocked.Increment(ref commits) == 1
                ? new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_TimedOut))
                : null,
            onAbort: () => new KafkaRetriableException(new Error(ErrorCode.Local_TimedOut)));
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);

        var restarted = await TestWait.WaitForAsync(
            () => harness.Checks.Invocations >= 2 && harness.Producers.Count == 2 && harness.Producer.Produced.Count >= 2,
            TimeSpan.FromSeconds(10));

        restarted.ShouldBeTrue();
        harness.Coordinator.IsLeading.ShouldBeTrue();
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        var text = await MetricsExport.ExportAsync(harness.Registry);
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 1");

        // подсчёт после остановки доставки: запись вызовов продюсера завершена
        harness.Coordinator.HandlePartitionsRevoked();
        // застрявший продюсер не опрашивается повторно; новый срок — свежий продюсер и стартовые проверки
        harness.Producers[0].TransactionCalls.ShouldBe(["init", "begin", "commit", "abort"]);
        harness.Producers[0].Disposed.ShouldBeTrue();
        harness.Producers[1].TransactionCalls.Count(call => call == "init").ShouldBe(1);
        harness.Producers[1].Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        harness.Producers[1].Produced.Count(entry => entry.Topic == "cdc-checkpoints").ShouldBe(1);
    }

    [Fact]
    public async Task SlotRecoveryRequired_RestartsTermWithFreshProducerAndRunsStartupChecksAgain()
    {
        var readerCalls = 0;
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            partitionsEnabled: true,
            failureFactory: () => ++readerCalls == 1
                ? new PostgresException(
                    "logical replication slot \"outbox_slot\" has been invalidated due to WAL removal",
                    "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState)
                : null);

        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var recovered = await TestWait.WaitForAsync(
            () => harness.Checks.Invocations >= 2 && harness.Reader.Held.Task.IsCompleted,
            TimeSpan.FromSeconds(10));

        recovered.ShouldBeTrue();
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
        harness.Coordinator.IsLeading.ShouldBeTrue();
        harness.Producers.Count.ShouldBe(2);
        harness.Producers[0].Disposed.ShouldBeTrue();
        var exported = await MetricsExport.ExportAsync(harness.Registry);
        exported.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 1");
        harness.Coordinator.HandlePartitionsRevoked();
    }

    [Fact]
    public async Task SlotRecoveryRequired_RepeatedFastRestarts_AppliesBackoffInsteadOfHotLoop()
    {
        var readerCalls = 0;
        var harness = new Harness(
            messages: [CreateMessage(0x100)],
            retryDelaySeconds: 1,
            partitionsEnabled: true,
            failureFactory: () => ++readerCalls <= 2
                ? new SlotRecoveryRequiredException("повторяющаяся смена timeline")
                : null);

        var started = System.Diagnostics.Stopwatch.StartNew();
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var settled = await TestWait.WaitForAsync(
            () => harness.Checks.Invocations >= 3 && harness.Reader.Held.Task.IsCompleted,
            TimeSpan.FromSeconds(10));

        settled.ShouldBeTrue();
        // 1-й перезапуск мгновенный, 2-й подряд — через RetryBackoff (~1 с), без 0 мс hot-loop
        started.Elapsed.ShouldBeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(700));
        harness.Producers.Count.ShouldBe(3);
        harness.Coordinator.HandlePartitionsRevoked();
    }

    [Fact]
    public async Task RevokeDuringStartupRetries_StopsAttempts_WithoutDeadlock()
    {
        var harness = new Harness(retryDelaySeconds: 1);
        harness.Checks.FailureFactory = static () => new NpgsqlException("Exception while reading from stream");
        harness.Coordinator.HandlePartitionsAssigned(Partitions(), CancellationToken.None);
        var spinning = await TestWait.WaitForAsync(() => harness.Checks.Invocations >= 3, TimeSpan.FromSeconds(15));
        spinning.ShouldBeTrue();

        harness.Coordinator.HandlePartitionsRevoked();

        harness.Coordinator.IsLeading.ShouldBeFalse();
        var stoppedAt = harness.Checks.Invocations;
        await Task.Delay(300);
        harness.Checks.Invocations.ShouldBe(stoppedAt);
        harness.Coordinator.Fatal.IsCompleted.ShouldBeFalse();
    }

    private static List<TopicPartition> Partitions() => [new TopicPartition("cdc-checkpoints", 0)];

    private static OutboxMessage CreateMessage(ulong transactionEndLsn) =>
        new()
        {
            Id = 1,
            Topic = "orders.events",
            Key = Encoding.UTF8.GetBytes("k"),
            Body = Encoding.UTF8.GetBytes("body"),
            Headers = "{}",
            CreatedAt = DateTime.UtcNow,
            TransactionEndLsn = transactionEndLsn,
        };

    private sealed class Harness
    {
        public Harness(
            OutboxMessage[]? messages = null,
            Func<Exception?>? onCommit = null,
            Func<Exception?>? onInit = null,
            int retryDelaySeconds = 1,
            Exception? failure = null,
            bool partitionsEnabled = false,
            Func<Exception?>? failureFactory = null,
            Func<Exception?>? onAbort = null)
        {
            Registry = new CollectorRegistry();
            Metrics = new OutboxMetrics(Registry, slotName: "it_slot");
            Reader = new FakeSlotReader(messages, failureFactory ?? (() => failure));
            Checks = new RecordingStartupChecks();

            var processorOptions = Options.Create(new ProcessorOptions { RetryDelaySeconds = retryDelaySeconds });
            var partitionOptions = Options.Create(new PartitionOptions { Enabled = partitionsEnabled });
            var slotCatalog = new FakeSlotCatalog();
            var registryClient = new NoOpPartitionRegistryClient();
            var services = new ServiceCollection();
            // продюсер — сервис периода лидерства, как в хосте: свежий экземпляр
            // на скоуп каждого периода лидерства (резолвят координатор и публикатор)
            services.AddScoped<IProducer<byte[], byte[]>>(_ =>
            {
                var producer = new FakeProducer { OnCommit = onCommit, OnInitTransactions = onInit, OnAbort = onAbort };
                Producers.Add(producer);
                return producer;
            });
            // идентичность кластера срока — как после стартовых проверок
            services.AddScoped(_ =>
            {
                var progress = new ReplicationProgress();
                progress.SetIdentity(new ClusterIdentity(741852963L, 1));
                return progress;
            });
            services.AddScoped(sp => new CheckpointStore(
                sp.GetRequiredService<IProducer<byte[], byte[]>>(),
                Options.Create(new KafkaOptions()),
                Options.Create(new ReplicationOptions { SlotName = "it_slot" }),
                TimeProvider.System,
                NullLogger<CheckpointStore>.Instance));
            services.AddScoped<IOutboxStartupChecks>(_ => Checks);
            services.AddScoped(sp => new OutboxPublisher(
                sp.GetRequiredService<IProducer<byte[], byte[]>>(),
                processorOptions,
                TimeProvider.System,
                Metrics,
                sp.GetRequiredService<ReplicationProgress>(),
                sp.GetRequiredService<CheckpointStore>(),
                new MalformedMessageHandler(Metrics, NullLogger<MalformedMessageHandler>.Instance),
                NullLogger<OutboxPublisher>.Instance));
            services.AddScoped(sp => new OutboxPartitionMaintenanceWorker(
                registryClient,
                slotCatalog,
                sp.GetRequiredService<ReplicationProgress>(),
                partitionOptions,
                TimeProvider.System,
                Metrics,
                NullLogger<OutboxPartitionMaintenanceWorker>.Instance));
            services.AddScoped(sp => new OutboxProcessor(
                Reader,
                sp.GetRequiredService<OutboxPublisher>(),
                slotCatalog,
                sp.GetRequiredService<OutboxPartitionMaintenanceWorker>(),
                processorOptions,
                partitionOptions,
                Metrics,
                NullLogger<OutboxProcessor>.Instance));
            var provider = services.BuildServiceProvider();
            Coordinator = new LeadershipCoordinator(
                provider.GetRequiredService<IServiceScopeFactory>(),
                processorOptions,
                Options.Create(new KafkaOptions()),
                Metrics,
                NullLogger<LeadershipCoordinator>.Instance);
        }

        public List<FakeProducer> Producers { get; } = [];

        /// <summary>
        /// Продюсер последнего периода лидерства.
        /// </summary>
        public FakeProducer Producer => Producers[^1];

        public CollectorRegistry Registry { get; }

        public OutboxMetrics Metrics { get; }

        public FakeSlotReader Reader { get; }

        public RecordingStartupChecks Checks { get; }

        public LeadershipCoordinator Coordinator { get; }
    }

    private sealed class RecordingStartupChecks : IOutboxStartupChecks
    {
        public Func<Exception?>? FailureFactory { get; set; }

        public int Invocations { get; private set; }

        public Task RunAllAsync(CancellationToken cancellationToken)
        {
            Invocations++;
            return FailureFactory?.Invoke() is { } failure ? Task.FromException(failure) : Task.CompletedTask;
        }
    }

    private sealed class FakeSlotReader(OutboxMessage[]? messages = null, Func<Exception?>? failureFactory = null)
        : IOutboxSlotReader
    {
        public TaskCompletionSource Held { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Sessions { get; private set; }

        public async Task ReadAsync(ChannelWriter<OutboxMessage> output, CancellationToken cancellationToken)
        {
            Sessions++;
            if (failureFactory?.Invoke() is { } failure)
            {
                throw failure;
            }

            foreach (var message in messages ?? [])
            {
                await output.WriteAsync(message, cancellationToken);
            }

            Held.TrySetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
    }

    private sealed class FakeSlotCatalog : IOutboxSlotCatalog
    {
        public Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken) =>
            Task.FromResult<SlotCatalogEntry?>(new SlotCatalogEntry("pgoutput", true, "reserved"));

        public Task<bool> IsInRecoveryAsync(CancellationToken cancellationToken) => Task.FromResult(false);
    }

    private sealed class NoOpPartitionRegistryClient : IPartitionRegistryClient
    {
        public Task<PartitionEnsureResult> EnsurePartitionsAsync(int precreateHours, CancellationToken cancellationToken) =>
            Task.FromResult(new PartitionEnsureResult(0, precreateHours));

        public Task<int> SealClosedPartitionsAsync(int sealGraceMinutes, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task<int> DropDeliveredPartitionsAsync(
            ulong checkpointLsn,
            long expectedSystemIdentifier,
            int expectedTimeline,
            int retentionHours,
            CancellationToken cancellationToken) =>
            Task.FromResult(0);
    }
}
