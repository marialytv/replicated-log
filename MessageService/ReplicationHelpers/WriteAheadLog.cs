namespace MasterService.ReplicationHelpers;

public sealed class WriteAheadLog
{
    private long _expectedSequence = 1;
    private readonly Dictionary<long, string> _buffer = new();
    private readonly List<string> _committedMessages = [];
    private readonly Lock _lock = new();

    public string InstanceId { get; } = Guid.NewGuid().ToString("N");

    public bool Append(long sequenceId, string message)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(sequenceId);
        lock (_lock)
        {
            if (sequenceId < _expectedSequence)
                return _committedMessages[(int)(sequenceId - 1)] == message;

            if (_buffer.TryGetValue(sequenceId, out var buffered))
                return buffered == message;

            _buffer.Add(sequenceId, message);
            while (_buffer.Remove(_expectedSequence, out var next))
            {
                _committedMessages.Add(next);
                _expectedSequence++;
            }

            return true;
        }
    }

    public IReadOnlyList<string> GetCommittedMessages()
    {
        lock (_lock)
            return new List<string>(_committedMessages);
    }
}
