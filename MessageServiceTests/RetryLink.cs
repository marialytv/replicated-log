using System.Collections.Concurrent;
using GrpcServices;

namespace MessageServiceTests;

internal sealed class RetryLink : DelegatingHandler
{
    private readonly ConcurrentDictionary<long, int> _attempts = new();
    private readonly ConcurrentDictionary<long, int> _delivered = new();
    private volatile bool _online = true;
    private volatile int _delaySeconds;

    public bool Online { get => _online; set => _online = value; }
    public int DelaySeconds { get => _delaySeconds; set => _delaySeconds = value; }
    public Func<long, int, CancellationToken, Task>? BeforeSend { get; init; }
    public Func<long, CancellationToken, Task>? BeforeAck { get; init; }

    public int Attempts(long sequence) => _attempts.GetValueOrDefault(sequence);
    public int Delivered(long sequence) => _delivered.GetValueOrDefault(sequence);

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        if (!request.RequestUri!.AbsolutePath.EndsWith("/ProcessMessage", StringComparison.Ordinal))
        {
            if (!Online)
                throw new HttpRequestException("Secondary is offline.");

            return await base.SendAsync(request, cancellationToken);
        }

        // TestServer receives the same uncompressed gRPC frame after the test link inspects its payload.
        var body = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
        var sequence = DataRequest.Parser.ParseFrom(body, 5, body.Length - 5).SequenceID;
        var attempt = _attempts.AddOrUpdate(sequence, 1, (_, value) => value + 1);
        if (!Online)
            throw new HttpRequestException("Secondary is offline.");

        var delay = DelaySeconds;
        if (delay > 0)
            await Task.Delay(TimeSpan.FromSeconds(delay), cancellationToken);

        if (BeforeSend is not null)
            await BeforeSend(sequence, attempt, cancellationToken);

        var response = await base.SendAsync(request, cancellationToken);
        _delivered.AddOrUpdate(sequence, 1, (_, value) => value + 1);
        try
        {
            if (BeforeAck is not null)
                await BeforeAck(sequence, cancellationToken);
            return response;
        }
        catch
        {
            response.Dispose();
            throw;
        }
    }
}
