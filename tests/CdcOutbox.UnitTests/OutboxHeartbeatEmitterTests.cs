using CdcOutbox.Core.Replication;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxHeartbeatEmitterTests
{
    [Fact]
    public void Prefix_CombinesFramePrefixAndSlotName()
    {
        OutboxHeartbeatEmitter.Prefix("outbox", "outbox_slot").ShouldBe("outbox-heartbeat-outbox_slot");
    }

    [Fact]
    public void Prefix_TrimsFramePrefix()
    {
        OutboxHeartbeatEmitter.Prefix(" outbox ", "outbox_slot").ShouldBe("outbox-heartbeat-outbox_slot");
    }

    [Fact]
    public void CreateMessage_IsHeartbeatWithoutPublishFields()
    {
        var message = OutboxHeartbeatEmitter.CreateMessage();

        message.IsHeartbeat.ShouldBeTrue();
        message.TransactionEndLsn.ShouldBeNull();
        message.Topic.ShouldBe(string.Empty);
        message.Key.ShouldBeEmpty();
        message.Body.ShouldBeEmpty();
    }
}
