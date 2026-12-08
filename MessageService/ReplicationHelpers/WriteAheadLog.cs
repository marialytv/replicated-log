namespace MasterService.ReplicationHelpers;

public class WriteAheadLog
{
    private long _expectedSequence = 1;
    private readonly Dictionary<long, PendingMessage> _buffer = new();
    private readonly List<string> _committedMessages = [];
    private readonly Lock _lock = new();

    public Task<bool> AppendAsync(long sequenceId, string message)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(sequenceId);
        var ready = new List<PendingMessage>();
        PendingMessage pending;

        lock (_lock)
        {
            if (sequenceId < _expectedSequence)
                return Task.FromResult(_committedMessages[(int)(sequenceId - 1)] == message);

            if (_buffer.TryGetValue(sequenceId, out var buffered))
                return buffered.Message == message ? buffered.Commit.Task : Task.FromResult(false);

            pending = new PendingMessage(message);
            _buffer.Add(sequenceId, pending);
            while (_buffer.Remove(_expectedSequence, out var next))
            {
                _committedMessages.Add(next.Message);
                ready.Add(next);
                _expectedSequence++;
            }
        }

        foreach (var item in ready)
            item.Commit.SetResult(true);

        return pending.Commit.Task;
    }

    public IReadOnlyList<string> GetCommittedMessages()
    {
        lock (_lock)
        {
            return new List<string>(_committedMessages);
        }
    }

    private sealed record PendingMessage(string Message)
    {
        public TaskCompletionSource<bool> Commit { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
