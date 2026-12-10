using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxMetricsTests
{
    [Fact]
    public async Task Metrics_ExposeNamesAndSlotLabel()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.SetActive(true);
        metrics.TouchIteration();
        metrics.RegisterError();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_processor_is_active");
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_last_iteration_timestamp_seconds{slot=\"it_slot\"}");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task SetActive_False_ExportsZero()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.SetActive(true);
        metrics.SetActive(false);

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_is_active{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task RegisterError_Increments()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterError();
        metrics.RegisterError();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task RegisterSkippedMessage_IncreasesPerReason()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterSkippedMessage(MalformedMessageKind.Frame);
        metrics.RegisterSkippedMessage(MalformedMessageKind.Frame);
        metrics.RegisterSkippedMessage(MalformedMessageKind.Headers);

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_skipped_messages_total");
        text.ShouldContain("outbox_skipped_messages_total{slot=\"it_slot\",reason=\"frame\"} 2");
        text.ShouldContain("outbox_skipped_messages_total{slot=\"it_slot\",reason=\"headers\"} 1");
    }

    [Fact]
    public async Task RegisterReadMessage_IncrementsGauge()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterReadMessage();
        metrics.RegisterReadMessage();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_processor_read_messages_current");
        text.ShouldContain("outbox_processor_read_messages_current{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task RegisterHeartbeat_Increments()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterHeartbeat();
        metrics.RegisterHeartbeat();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_heartbeats_total");
        text.ShouldContain("outbox_heartbeats_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task PublicationMetrics_ExposeSamples()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterSentMessage();
        metrics.RegisterSentMessage();
        metrics.ObservePublishLatency(0.05);
        metrics.ObserveMessageAge(1.5);
        metrics.AdjustPendingEvents(1);
        metrics.AdjustPendingEvents(1);
        metrics.AdjustPendingEvents(-2);

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_processor_publish_latency_seconds_count{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_message_age_seconds_count{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task CheckpointMetrics_ExposeSamples()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterCheckpointSaved();
        metrics.SetCheckpointAge(TimeSpan.FromSeconds(5));
        metrics.SetCheckpointLagBytes(-1);
        metrics.SetCheckpointLagBytes(123);
        metrics.RegisterCheckpointError();
        metrics.RegisterCheckpointError();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_checkpoint_age_seconds");
        text.ShouldContain("outbox_checkpoint_age_seconds{slot=\"it_slot\"} 5");
        text.ShouldContain("outbox_checkpoint_lag_bytes{slot=\"it_slot\"} 123");
        text.ShouldContain("outbox_checkpoint_errors_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task RegisterCheckpointSkip_Increments()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterCheckpointSkip();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_checkpoint_skips_total");
        text.ShouldContain("outbox_checkpoint_skips_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task RegisterSlotReconnect_Increments()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterSlotReconnect();
        metrics.RegisterSlotReconnect();
        metrics.RegisterSlotReconnect();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_slot_reconnects_total");
        text.ShouldContain("outbox_slot_reconnects_total{slot=\"it_slot\"} 3");
    }

    [Fact]
    public async Task RegisterFailover_Increments()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.RegisterFailover();
        metrics.RegisterFailover();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("# HELP outbox_failovers_total");
        text.ShouldContain("outbox_failovers_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task PartitionAndRecoveryMetrics_ExposeSamples()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");

        metrics.SetFuturePartitionsCount(48);
        metrics.RegisterPartitionsCreated(49);
        metrics.RegisterPartitionsDropped(2);
        metrics.RegisterPartitionAutoRecovery();
        metrics.RegisterPartitionRecoveredMessages(150);

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_future_partitions_count{slot=\"it_slot\"} 48");
        text.ShouldContain("outbox_partitions_created_total{slot=\"it_slot\"} 49");
        text.ShouldContain("outbox_partitions_dropped_total{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_partition_auto_recoveries_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_partition_recovered_messages_total{slot=\"it_slot\"} 150");
    }
}
