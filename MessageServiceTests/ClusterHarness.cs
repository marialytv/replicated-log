using System.Globalization;
using System.Net.Http.Json;
using Grpc.Net.Client;
using GrpcServices;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MessageServiceTests;

internal sealed class ClusterHarness : IAsyncDisposable
{
    private static readonly Uri MasterAddress = new("http://master");
    private readonly List<GrpcChannel> _channels = new();
    private readonly WebApplication _master;
    private readonly (Uri Address, WebApplication App)[] _secondaries;

    private readonly MessageService.MessageServiceClient[] _replicaClients;

    public IReadOnlyList<MessageService.MessageServiceClient> Secondaries => _replicaClients;
    public MessageService.MessageServiceClient Secondary1 => Secondaries[0];
    public MessageService.MessageServiceClient Secondary2 => Secondaries[1];

    private ClusterHarness(int secondaryCount, DelegatingHandler?[] links,
        double retrySeconds, double attemptTimeoutSeconds)
    {
        var builder = CreateBuilder();
        builder.Configuration["ServiceConfig:IsMaster"] = "true";
        builder.Configuration["ServiceConfig:RetryIntervalInSec"] = retrySeconds.ToString(CultureInfo.InvariantCulture);
        builder.Configuration["ServiceConfig:TimeoutInSec"] = attemptTimeoutSeconds.ToString(CultureInfo.InvariantCulture);
        _secondaries = new (Uri, WebApplication)[secondaryCount];
        _replicaClients = new MessageService.MessageServiceClient[secondaryCount];
        for (var index = 0; index < secondaryCount; index++)
        {
            var address = new Uri($"http://secondary{index + 1}");
            var link = index < links.Length ? links[index] : null;
            var replicaBuilder = CreateBuilder();
            if (link is ReorderingLink reordering)
                reordering.ObserveArrivals(replicaBuilder.Services);

            var replica = Program.BuildApplication(replicaBuilder);
            _secondaries[index] = (address, replica);
            builder.Configuration[$"ServiceConfig:SecondariesEndpoints:{index}"] = address.AbsoluteUri;
            ConfigureLink(builder.Services, address, replica, link);
        }
        _master = Program.BuildApplication(builder);
    }

    public static Task<ClusterHarness> StartAsync(DelegatingHandler? secondary1Link = null,
        DelegatingHandler? secondary2Link = null) => StartAsync(2, secondary1Link, secondary2Link);

    public static Task<ClusterHarness> StartAsync(int secondaryCount, params DelegatingHandler?[] links) =>
        StartAsync(secondaryCount, retrySeconds: 2, attemptTimeoutSeconds: 15, false, links);

    public static Task<ClusterHarness> StartWithRetriesAsync(double retrySeconds, double attemptTimeoutSeconds,
        params DelegatingHandler?[] links) => StartAsync(2, retrySeconds, attemptTimeoutSeconds, false, links);

    public static Task<ClusterHarness> StartWithLateSecondaryAsync(double retrySeconds, double attemptTimeoutSeconds,
        params DelegatingHandler?[] links) => StartAsync(2, retrySeconds, attemptTimeoutSeconds, true, links);

    private static async Task<ClusterHarness> StartAsync(int secondaryCount, double retrySeconds,
        double attemptTimeoutSeconds, bool deferSecondary2, DelegatingHandler?[] links)
    {
        var cluster = new ClusterHarness(secondaryCount, links, retrySeconds, attemptTimeoutSeconds);
        try
        {
            for (var index = 0; index < secondaryCount; index++)
            {
                if (index != 1 || !deferSecondary2)
                    await cluster.StartReplicaAsync(index);
            }

            await cluster._master.StartAsync();
            return cluster;
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    public Task StartSecondary2Async() => StartReplicaAsync(1);

    private async Task StartReplicaAsync(int index)
    {
        var node = _secondaries[index];
        await node.App.StartAsync();
        _replicaClients[index] = Connect(node.App, node.Address);
    }

    public MessageService.MessageServiceClient ConnectToMaster() => Connect(_master, MasterAddress);

    public async Task<Dictionary<string, string>> ReadHealthAsync(CancellationToken cancellationToken)
    {
        using var client = _master.GetTestClient();
        return (await client.GetFromJsonAsync<Dictionary<string, string>>("/health", cancellationToken))!;
    }

    public void SetSecondary1Delay(int seconds) => SetDelay(_secondaries[0].App, seconds);

    public void SetSecondary2Delay(int seconds) => SetDelay(_secondaries[1].App, seconds);

    private static WebApplicationBuilder CreateBuilder()
    {
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions
        {
            ApplicationName = typeof(Program).Assembly.GetName().Name
        });
        builder.WebHost.UseTestServer();
        return builder;
    }

    private static void SetDelay(WebApplication secondary, int seconds)
    {
        secondary.Configuration["ServiceConfig:DelayInSec"] = seconds.ToString(CultureInfo.InvariantCulture);
        ((IConfigurationRoot)secondary.Configuration).Reload();
    }

    private static void ConfigureLink(IServiceCollection services, Uri address, WebApplication secondary,
        DelegatingHandler? handler)
    {
        var link = services.AddHttpClient(address.AbsoluteUri)
            .ConfigurePrimaryHttpMessageHandler(() => new ReplicaTransport(secondary));
        if (handler is not null)
            link.AddHttpMessageHandler(() => handler);
    }

    private MessageService.MessageServiceClient Connect(WebApplication node, Uri address)
    {
        var channel = GrpcChannel.ForAddress(address, new GrpcChannelOptions
        {
            HttpClient = node.GetTestClient(),
            DisposeHttpClient = true
        });
        _channels.Add(channel);
        return new MessageService.MessageServiceClient(channel);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var channel in _channels)
            channel.Dispose();

        _master.Lifetime.StopApplication();
        if (_master.Lifetime.ApplicationStarted.IsCancellationRequested)
            await _master.StopAsync();
        await _master.DisposeAsync();
        foreach (var secondary in _secondaries.Reverse())
            await secondary.App.DisposeAsync();
    }

    private sealed class ReplicaTransport(WebApplication secondary) : HttpMessageHandler
    {
        private readonly Lazy<HttpMessageInvoker> _downstream = new(
            () => new HttpMessageInvoker(secondary.GetTestServer().CreateHandler()));

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken) => _downstream.Value.SendAsync(request, cancellationToken);

        protected override void Dispose(bool disposing)
        {
            if (disposing && _downstream.IsValueCreated)
                _downstream.Value.Dispose();

            base.Dispose(disposing);
        }
    }
}

internal sealed class ReplicationGate(bool passFirstRequest = false) : DelegatingHandler
{
    private readonly TaskCompletionSource _requestSent = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> _allowRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ackReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allowAck = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ackForwarded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _requestCount;

    public int RequestCount => Volatile.Read(ref _requestCount);
    public Task RequestSent => _requestSent.Task;
    public Task AckReceived => _ackReceived.Task;

    public void AllowRequest() => _allowRequest.TrySetResult(true);

    public void FailRequest() => _allowRequest.TrySetResult(false);

    public Task AllowAcknowledgement()
    {
        _allowAck.TrySetResult();
        return _ackForwarded.Task;
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        if (!request.RequestUri!.AbsolutePath.EndsWith("/ProcessMessage", StringComparison.Ordinal))
            return await base.SendAsync(request, cancellationToken);

        var count = Interlocked.Increment(ref _requestCount);
        if (passFirstRequest && count == 1)
            return await base.SendAsync(request, cancellationToken);

        _requestSent.TrySetResult();
        if (!await _allowRequest.Task.WaitAsync(cancellationToken))
            throw new HttpRequestException("Replication link unavailable.");

        var response = await base.SendAsync(request, cancellationToken);
        _ackReceived.TrySetResult();
        try
        {
            await _allowAck.Task.WaitAsync(cancellationToken);
            _ackForwarded.TrySetResult();
            return response;
        }
        catch
        {
            response.Dispose();
            throw;
        }
    }
}
