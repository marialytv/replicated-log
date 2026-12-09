using System.Collections.Concurrent;
using System.Globalization;
using Grpc.Core;
using Grpc.Core.Interceptors;
using GrpcServices;
using Microsoft.Extensions.DependencyInjection;

namespace MessageServiceTests;

internal sealed class ReorderingLink : DelegatingHandler
{
    private const string SlotHeader = "x-test-reorder-slot";
    private readonly TaskCompletionSource[] _turns;
    private readonly TaskCompletionSource _firstBuffered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<long> _arrivals = new();
    private int _requestCount;

    public ReorderingLink(int batchSize = 2)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 2);
        _turns = Enumerable.Range(0, batchSize)
            .Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
    }

    public Task FirstBuffered => _firstBuffered.Task;
    public long[] ArrivalOrder => _arrivals.ToArray();

    public void ObserveArrivals(IServiceCollection services)
    {
        services.AddSingleton(new ArrivalObserver(this));
        services.AddGrpc(options => options.Interceptors.Add<ArrivalObserver>());
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        if (!request.RequestUri!.AbsolutePath.EndsWith("/ProcessMessage", StringComparison.Ordinal))
            return await base.SendAsync(request, cancellationToken);

        var slot = Interlocked.Increment(ref _requestCount) - 1;
        if (slot < _turns.Length)
        {
            if (slot == 0)
                _firstBuffered.TrySetResult();
            if (slot == _turns.Length - 1)
                _turns[slot].TrySetResult();

            await _turns[slot].Task.WaitAsync(cancellationToken);
            request.Headers.Add(SlotHeader, slot.ToString(CultureInfo.InvariantCulture));
        }

        return await base.SendAsync(request, cancellationToken);
    }

    private void Arrived(int slot, long sequence)
    {
        _arrivals.Enqueue(sequence);
        if (slot > 0)
            _turns[slot - 1].TrySetResult();
    }

    private sealed class ArrivalObserver(ReorderingLink link) : Interceptor
    {
        public override Task<TResponse> UnaryServerHandler<TRequest, TResponse>(TRequest request,
            ServerCallContext context, UnaryServerMethod<TRequest, TResponse> continuation)
        {
            var response = continuation(request, context);
            // Release the next request after delivery, while this request can still be waiting for its ACK.
            if (request is DataRequest data && int.TryParse(context.RequestHeaders.GetValue(SlotHeader), out var slot))
                link.Arrived(slot, data.SequenceID);

            return response;
        }
    }
}
