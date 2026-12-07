namespace Writer.Generation;

/// <summary>
/// Сообщение тестовой нагрузки — сообщение кадра OBX v1.
/// </summary>
public sealed record GeneratedMessage(
    long Id,
    string Topic,
    byte[] Key,
    byte[] Body,
    string Headers,
    DateTimeOffset CreatedAt,
    int BodyBytes);
