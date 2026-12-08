using GrpcServices;

public sealed class MessageLog
{
    private readonly List<string> _messages = new();
    private readonly object _sync = new();

    public void Append(string message)
    {
        lock (_sync)
        {
            _messages.Add(message);
        }
    }

    public MessageList Snapshot()
    {
        var result = new MessageList();
        lock (_sync)
        {
            foreach (var message in _messages)
                result.Items.Add(new MessageResponse { Message = message });
        }
        return result;
    }
}
