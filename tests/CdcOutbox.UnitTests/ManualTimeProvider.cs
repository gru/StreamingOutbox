namespace CdcOutbox.UnitTests;

/// <summary>
/// Минимальный детерминированный <see cref="TimeProvider"/> с поддержкой <see cref="PeriodicTimer"/>.
/// </summary>
internal sealed class ManualTimeProvider(DateTimeOffset initialUtc) : TimeProvider
{
    private readonly object _gate = new();
    private readonly List<TimerEntry> _timers = [];
    private DateTimeOffset _now = initialUtc.ToUniversalTime();

    public bool HasActiveTimers
    {
        get
        {
            lock (_gate)
            {
                return _timers.Count > 0;
            }
        }
    }

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
        {
            return _now;
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var entry = new TimerEntry(this, callback, state, dueTime, period);
        lock (_gate)
        {
            _timers.Add(entry);
        }

        return entry;
    }

    public void Advance(TimeSpan delta)
    {
        List<(TimerCallback Callback, object? State)> due = [];
        lock (_gate)
        {
            _now += delta;
            foreach (var timer in _timers)
            {
                if (timer.TryFire(_now))
                {
                    due.Add((timer.Callback, timer.State));
                }
            }
        }

        foreach (var (callback, state) in due)
        {
            callback(state);
        }
    }

    private sealed class TimerEntry : ITimer
    {
        private readonly ManualTimeProvider _owner;
        private DateTimeOffset? _due;
        private TimeSpan _period;

        public TimerEntry(ManualTimeProvider owner, TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            _owner = owner;
            Callback = callback;
            State = state;
            Change(dueTime, period);
        }

        public TimerCallback Callback { get; }

        public object? State { get; }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (_owner._gate)
            {
                _period = period;
                _due = dueTime == Timeout.InfiniteTimeSpan ? null : _owner._now + dueTime;
                return true;
            }
        }

        public bool TryFire(DateTimeOffset now)
        {
            if (_due is not { } due || due > now)
            {
                return false;
            }

            _due = _period == Timeout.InfiniteTimeSpan || _period <= TimeSpan.Zero ? null : now + _period;
            return true;
        }

        public void Dispose()
        {
            lock (_owner._gate)
            {
                _due = null;
                _owner._timers.Remove(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
