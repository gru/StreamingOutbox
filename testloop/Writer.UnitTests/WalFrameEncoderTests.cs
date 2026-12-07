using System.Buffers.Binary;
using System.Text;
using Shouldly;
using Writer.Configuration;
using Writer.Contracts;
using Writer.Generation;
using Xunit;

namespace Writer.UnitTests;

public sealed class WalFrameEncoderTests
{
    [Fact]
    public void Encode_Batch_WritesObxV1HeaderAndFieldsInBigEndian()
    {
        var created = new DateTimeOffset(2026, 11, 24, 15, 0, 0, TimeSpan.Zero);
        var body1 = Encoding.UTF8.GetBytes("{\"v\":1}");
        var body2 = Encoding.UTF8.GetBytes("{\"v\":2}");
        var batch = new[]
        {
            new GeneratedMessage(
                Id: 101,
                Topic: "outbox-events",
                Key: Encoding.UTF8.GetBytes("k1"),
                Body: body1,
                Headers: "{\"h\":\"1\"}",
                CreatedAt: created,
                BodyBytes: body1.Length),
            new GeneratedMessage(
                Id: 102,
                Topic: "outbox-events",
                Key: Encoding.UTF8.GetBytes("k2"),
                Body: body2,
                Headers: "{}",
                CreatedAt: created.AddSeconds(1),
                BodyBytes: body2.Length),
        };

        var frame = WalFrameEncoder.Encode(batch);

        frame[0].ShouldBe((byte)'O');
        frame[1].ShouldBe((byte)'B');
        frame[2].ShouldBe((byte)'X');
        frame[3].ShouldBe(WalFrameEncoder.FormatVersion);
        BinaryPrimitives.ReadInt32BigEndian(frame.AsSpan(4, 4)).ShouldBe(2);
        BinaryPrimitives.ReadInt64BigEndian(frame.AsSpan(8, 8)).ShouldBe(101L);
    }

    [Fact]
    public void Encode_EmptyBatch_Throws()
    {
        Should.Throw<ArgumentException>(() => WalFrameEncoder.Encode(Array.Empty<GeneratedMessage>()));
    }

    [Fact]
    public void LoadProfile_ResolvesPrefixAndRejectsEmptyPrefix()
    {
        var options = new WriterOptions
        {
            Defaults = new LoadProfileDefaults
            {
                TotalMessages = 10,
                WalMessagePrefix = "custom_prefix",
            },
        };

        var errors = new List<string>();
        var valid = LoadProfile.Resolve(options, null, errors);
        valid.ShouldNotBeNull();
        valid.WalMessagePrefix.ShouldBe("custom_prefix");
        errors.ShouldBeEmpty();

        var overridden = LoadProfile.Resolve(options, new RunSpec { WalMessagePrefix = " request_prefix " }, new List<string>());
        overridden.ShouldNotBeNull();
        overridden!.WalMessagePrefix.ShouldBe("request_prefix");

        options.Defaults.WalMessagePrefix = "   ";
        var invalid = LoadProfile.Resolve(options, null, errors);
        invalid.ShouldBeNull();
        errors.ShouldContain(e => e.Contains("walMessagePrefix", StringComparison.OrdinalIgnoreCase));
    }
}
