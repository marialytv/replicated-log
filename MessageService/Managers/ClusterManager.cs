using Grpc.Net.Client;
using GrpcServices;
using MasterService.Settings;
using Microsoft.Extensions.Options;

namespace MasterService.Managers;

public sealed class ClusterManager : IDisposable
{
    private readonly List<GrpcChannel> _channels = new();
    public IReadOnlyDictionary<string, MessageService.MessageServiceClient> Clients { get; }

    public ClusterManager(IOptions<ServiceSetting> settings, IHttpMessageHandlerFactory handlers)
    {
        var clients = new Dictionary<string, MessageService.MessageServiceClient>();
        foreach (var url in settings.Value.SecondariesEndpoints ?? [])
        {
            if (clients.ContainsKey(url))
                continue;

            var channel = GrpcChannel.ForAddress(url, new GrpcChannelOptions
            {
                HttpHandler = handlers.CreateHandler(url)
            });
            _channels.Add(channel);
            clients.Add(url, new MessageService.MessageServiceClient(channel));
        }
        Clients = clients;
    }

    public void Dispose()
    {
        foreach (var channel in _channels)
            channel.Dispose();
    }
}
