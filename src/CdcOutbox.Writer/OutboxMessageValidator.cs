namespace CdcOutbox.Writer;

/// <summary>
/// Проверки сообщения и кадра до отправки.
/// </summary>
public static class OutboxMessageValidator
{
    private const long DatabaseAssignedId = 0;

    /// <summary>
    /// Найти проблему сообщения.
    /// </summary>
    /// <param name="message">Сообщение.</param>
    /// <param name="clientAssignedId">Идентификатор задаёт отправитель; иначе — база данных.</param>
    /// <returns>Описание проблемы; null, если сообщение корректно.</returns>
    public static string? FindIssue(OutboxMessage? message, bool clientAssignedId)
    {
        if (message is null)
        {
            return "Сообщение не задано.";
        }

        if (string.IsNullOrWhiteSpace(message.Topic))
        {
            return "Топик сообщения не задан.";
        }

        if (message.Key is null)
        {
            return "Ключ сообщения не задан.";
        }

        if (message.Body is null)
        {
            return "Тело сообщения не задано.";
        }

        if (message.Headers is null)
        {
            return "Заголовки сообщения не заданы.";
        }

        if (clientAssignedId)
        {
            return message.Id > 0 ? null : "Идентификатор сообщения должен быть положительным: его задаёт отправитель.";
        }

        return message.Id == DatabaseAssignedId ? null : "Идентификатор сообщения присваивает база данных: свойство Id должно быть равно 0.";
    }

    /// <summary>
    /// Найти проблему кадра: сообщения корректны, идентификаторы задаёт отправитель и они уникальны.
    /// </summary>
    /// <param name="messages">Сообщения кадра.</param>
    /// <returns>Описание проблемы; null, если кадр корректен.</returns>
    public static string? FindFrameIssue(IReadOnlyList<OutboxMessage>? messages)
    {
        if (messages is null)
        {
            return "Сообщения кадра не заданы.";
        }

        if (messages.Count == 0)
        {
            return "Кадр не может быть пустым.";
        }

        var ids = new HashSet<long>();
        for (var i = 0; i < messages.Count; i++)
        {
            var message = messages[i];
            if (FindIssue(message, clientAssignedId: true) is { } issue)
            {
                return issue;
            }

            if (!ids.Add(message.Id))
            {
                return $"Идентификатор сообщения повторяется в кадре: {message.Id}.";
            }
        }

        return null;
    }
}
