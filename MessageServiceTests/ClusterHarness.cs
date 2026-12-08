using System.Globalization;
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
    private static readonly Uri Secondary1Address = new("http://secondary1");
    private static readonly Uri Secondary2Address = new("http://secondary2");
    private readonly List<GrpcChannel> _channels = new();
    private readonly WebApplication _master;
    private readonly WebApplication _secondary1 = Program.BuildApplication(CreateBuilder());
    private readonly WebApplication _secondary2 = Program.BuildApplication(CreateBuilder());

    public MessageService.MessageServiceClient Secondary1 { get; private set; } = null!;
    public MessageService.MessageServiceClient Secondary2 { get; private set; } = null!;

    private ClusterHarness(ReplicationGate? secondary1Gate, ReplicationGate? secondary2Gate)
    {
        var builder = CreateBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ServiceConfig:IsMaster"] = "true",
            ["ServiceConfig:SecondariesEndpoints:0"] = Secondary1Address.AbsoluteUri,
            ["ServiceConfig:SecondariesEndpoints:1"] = Secondary2Address.AbsoluteUri
        });
        ConfigureLink(builder.Services, Secondary1Address, _secondary1, secondary1Gate);
        ConfigureLink(builder.Services, Secondary2Address, _secondary2, secondary2Gate);
        _master = Program.BuildApplication(builder);
    }

    public static async Task<ClusterHarness> StartAsync(ReplicationGate? secondary1Gate = null,
        ReplicationGate? secondary2Gate = null)
    {
        var cluster = new ClusterHarness(secondary1Gate, secondary2Gate);
        try
        {
            await cluster._secondary1.StartAsync();
            await cluster._secondary2.StartAsync();
            await cluster._master.StartAsync();
            cluster.Secondary1 = cluster.Connect(cluster._secondary1, Secondary1Address);
            cluster.Secondary2 = cluster.Connect(cluster._secondary2, Secondary2Address);
            return cluster;
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    public MessageService.MessageServiceClient ConnectToMaster() => Connect(_master, MasterAddress);

    public void SetSecondary1Delay(int seconds) => SetDelay(_secondary1, seconds);

    public void SetSecondary2Delay(int seconds) => SetDelay(_secondary2, seconds);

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
        ReplicationGate? gate)
    {
        var link = services.AddHttpClient(address.AbsoluteUri)
            .ConfigurePrimaryHttpMessageHandler(() => secondary.GetTestServer().CreateHandler());
        if (gate is not null)
            link.AddHttpMessageHandler(() => gate);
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

        await _master.DisposeAsync();
        await _secondary2.DisposeAsync();
        await _secondary1.DisposeAsync();
    }
}

internal sealed class ReplicationGate : DelegatingHandler
{
    private readonly TaskCompletionSource _requestSent = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allowRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ackReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allowAck = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ackForwarded = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task RequestSent => _requestSent.Task;
    public Task AckReceived => _ackReceived.Task;

    public void AllowRequest() => _allowRequest.TrySetResult();

    public Task AllowAcknowledgement()
    {
        _allowAck.TrySetResult();
        return _ackForwarded.Task;
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        _requestSent.TrySetResult();
        await _allowRequest.Task.WaitAsync(cancellationToken);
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
