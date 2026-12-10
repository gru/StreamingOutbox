using System.Text;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Processing;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class CheckpointStoreCodecTests
{
    [Fact]
    public void State_RoundTripsLsnSystemIdentifierAndTimeline()
    {
        var record = new CheckpointStore.CheckpointRecord(
            "outbox_slot",
            "0/2CD",
            new DateTime(2026, 12, 8, 12, 35, 0, DateTimeKind.Utc),
            741852963987654321L,
            3);

        var value = CheckpointStore.EncodeValue(record);

        CheckpointStore.DecodeValue(value, offset: 11).ShouldBe(new CheckpointState(0x2CDUL, 741852963987654321L, 3));
        Encoding.UTF8.GetString(value).ShouldContain("\"systemIdentifier\":741852963987654321");
        Encoding.UTF8.GetString(value).ShouldContain("\"timeline\":3");
    }

    [Theory]
    [InlineData("{\"slotName\":\"outbox_slot\",\"lsn\":\"0/1AB\",\"savedAtUtc\":\"2026-11-01T07:30:00Z\"}")]
    [InlineData("{\"slotName\":\"outbox_slot\",\"lsn\":\"0/1AB\",\"savedAtUtc\":\"2026-11-01T07:30:00Z\",\"timeline\":1}")]
    [InlineData("{\"slotName\":\"outbox_slot\",\"lsn\":\"0/1AB\",\"savedAtUtc\":\"2026-11-01T07:30:00Z\",\"systemIdentifier\":741852963}")]
    public void MissingSystemIdentifierOrTimeline_Fails(string json)
    {
        var error = Should.Throw<StartupCheckException>(
            () => CheckpointStore.DecodeValue(Encoding.UTF8.GetBytes(json), offset: 3));

        error.Message.ShouldContain("offset 3");
        error.Message.ShouldContain("system_identifier");
    }

    [Fact]
    public void BrokenJson_FailsWithOffsetInMessage()
    {
        var error = Should.Throw<StartupCheckException>(
            () => CheckpointStore.DecodeValue(Encoding.UTF8.GetBytes("не json"), offset: 42));

        error.Message.ShouldContain("42");
    }

    [Fact]
    public void MissingLsn_Fails()
    {
        var error = Should.Throw<StartupCheckException>(
            () => CheckpointStore.DecodeValue(Encoding.UTF8.GetBytes("{\"slotName\":\"outbox_slot\"}"), offset: 1));

        error.Message.ShouldContain("не содержит корректный LSN");
    }

    [Fact]
    public void MalformedLsn_Fails()
    {
        var error = Should.Throw<StartupCheckException>(
            () => CheckpointStore.DecodeValue(Encoding.UTF8.GetBytes("{\"slotName\":\"outbox_slot\",\"lsn\":\"zzz\"}"), offset: 1));

        error.Message.ShouldContain("не содержит корректный LSN");
    }
}
