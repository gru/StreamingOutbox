using CdcOutbox.Core.Redundancy;
using Confluent.Kafka;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class FencingTests
{
    // Local_Fenced — код реального клиента (простой, открытая транзакция, прерывание брокером);
    // остальные — брокерские коды fencing
    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    [InlineData(ErrorCode.InvalidProducerEpoch)]
    [InlineData(ErrorCode.InvalidProducerIdMapping)]
    public void IsFenced_RecognizesFencingCodes(ErrorCode code)
    {
        Fencing.IsFenced(new KafkaException(new Error(code))).ShouldBeTrue();
    }

    [Fact]
    public void IsFenced_RecognizesFencedDeliveryReport()
    {
        // отчёт о доставке заблокированного продюсера приходит исключением ProduceException
        var exception = new ProduceException<byte[], byte[]>(
            new Error(ErrorCode.Local_Fenced),
            new DeliveryResult<byte[], byte[]>());

        Fencing.IsFenced(exception).ShouldBeTrue();
    }

    [Theory]
    [InlineData(ErrorCode.Local_PurgeQueue)]
    [InlineData(ErrorCode.Local_Inconsistent)]
    [InlineData(ErrorCode.Local_TimedOut)]
    [InlineData(ErrorCode.Local_State)]
    [InlineData(ErrorCode.Local_Conflict)]
    [InlineData(ErrorCode.Local_MsgTimedOut)]
    [InlineData(ErrorCode.InvalidTxnState)]
    [InlineData(ErrorCode.UnknownTopicOrPart)]
    public void IsFenced_OtherErrorsAreNotFencing(ErrorCode code)
    {
        Fencing.IsFenced(new KafkaException(new Error(code))).ShouldBeFalse();
    }

    [Fact]
    public void IsFenced_NonKafkaException_IsNotFencing()
    {
        Fencing.IsFenced(new IOException("координатор транзакций недоступен")).ShouldBeFalse();
    }
}
