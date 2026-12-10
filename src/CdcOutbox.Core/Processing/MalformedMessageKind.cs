namespace CdcOutbox.Core.Processing;

/// <summary>
/// Вид некорректных данных конвейера доставки.
/// </summary>
public enum MalformedMessageKind
{
    /// <summary>
    /// Кадр OBX из WAL с дефектом формата.
    /// </summary>
    Frame,

    /// <summary>
    /// Заголовки сообщения — не JSON-объект строк.
    /// </summary>
    Headers,
}
