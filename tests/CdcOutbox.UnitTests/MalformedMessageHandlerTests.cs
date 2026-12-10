using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using Microsoft.Extensions.Logging;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class MalformedMessageHandlerTests
{
    [Theory]
    [InlineData(MalformedMessageKind.Frame, "frame")]
    [InlineData(MalformedMessageKind.Headers, "headers")]
    public async Task Skip_LogsErrorAndCountsBothMetrics(MalformedMessageKind kind, string reason)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var logger = new RecordingLogger<MalformedMessageHandler>();
        var handler = new MalformedMessageHandler(metrics, logger);

        handler.Skip(kind, new FormatException("дефект формата"), "источник №1");

        var entry = logger.Entries.ShouldHaveSingleItem();
        entry.Level.ShouldBe(LogLevel.Error);
        entry.Message.ShouldContain(kind.ToString());
        entry.Message.ShouldContain("источник №1");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain($"outbox_skipped_messages_total{{slot=\"it_slot\",reason=\"{reason}\"}} 1");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }
}
