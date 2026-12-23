using System.Text.Json;
using CdcOutbox.Writer;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxHeadersTests
{
    [Fact]
    public void Empty_IsEmptyJsonObject()
    {
        OutboxHeaders.Empty.ToJson().ShouldBe("{}");
    }

    [Fact]
    public void Add_BuildsJsonObjectOfStringValues()
    {
        new OutboxHeaders().Add("traceId", "abc-123").Add("retry", "0").ToJson()
            .ShouldBe("{\"traceId\":\"abc-123\",\"retry\":\"0\"}");
    }

    [Fact]
    public void Add_SameNameAgain_LastValueWins()
    {
        new OutboxHeaders().Add("attempt", "1").Add("attempt", "2").ToJson().ShouldBe("{\"attempt\":\"2\"}");
    }

    [Fact]
    public void Add_LeavesOriginalSetUnchanged()
    {
        var original = new OutboxHeaders().Add("a", "1");

        var extended = original.Add("b", "2");

        extended.ShouldNotBeSameAs(original);
        original.ToJson().ShouldBe("{\"a\":\"1\"}");
        extended.ToJson().ShouldBe("{\"a\":\"1\",\"b\":\"2\"}");
    }

    [Fact]
    public void ToJson_EscapesSpecialCharactersAndKeepsValues()
    {
        const string value = "quote \" backslash \\ newline \n tab \t Cyrillic привет emoji 🚀";
        var json = new OutboxHeaders().Add("special", value).ToJson();

        using var document = JsonDocument.Parse(json);
        document.RootElement.GetProperty("special").GetString().ShouldBe(value);
        json.ShouldNotContain("\n");
    }

    [Fact]
    public void Add_NullNameOrValue_ThrowsArgumentNullException()
    {
        var headers = new OutboxHeaders();

        Should.Throw<ArgumentNullException>(() => headers.Add(null!, "value"));
        Should.Throw<ArgumentNullException>(() => headers.Add("name", null!));
    }

    [Fact]
    public void FromJson_EmptyObject_ReturnsEmptyHeaders()
    {
        OutboxHeaders.FromJson("{}").ToJson().ShouldBe("{}");
    }

    [Fact]
    public void FromJson_ObjectOfStrings_ReturnsSameHeaders()
    {
        OutboxHeaders.FromJson("{\"b\":\"2\",\"a\":\"1\"}").ToJson().ShouldBe("{\"b\":\"2\",\"a\":\"1\"}");
    }

    [Fact]
    public void FromJson_SameNameAgain_LastValueWins()
    {
        OutboxHeaders.FromJson("{\"a\":\"1\",\"a\":\"2\"}").ToJson().ShouldBe("{\"a\":\"2\"}");
    }

    [Theory]
    [InlineData("{\"a\":1}")]
    [InlineData("{\"a\":true}")]
    [InlineData("{\"a\":null}")]
    [InlineData("{\"a\":{\"b\":\"c\"}}")]
    [InlineData("{\"a\":[\"b\"]}")]
    public void FromJson_NonStringValue_ThrowsFormatException(string json)
    {
        Should.Throw<FormatException>(() => OutboxHeaders.FromJson(json));
    }

    [Theory]
    [InlineData("[]")]
    [InlineData("null")]
    [InlineData("\"text\"")]
    [InlineData("1")]
    [InlineData("{")]
    [InlineData("")]
    [InlineData("{,}")]
    public void FromJson_NotAnObjectOrInvalidJson_ThrowsFormatException(string json)
    {
        Should.Throw<FormatException>(() => OutboxHeaders.FromJson(json));
    }

    [Fact]
    public void FromJson_Null_ThrowsArgumentNullException()
    {
        Should.Throw<ArgumentNullException>(() => OutboxHeaders.FromJson(null!));
    }
}
