using Grpc.Net.Client;
using GrpcServices;
using MasterService.Settings;
using Microsoft.Extensions.Options;

namespace MasterService.Managers;

public sealed class ClusterManager : IDisposable
{
    private readonly List<GrpcChannel> _channels = new();
    public bool IsMaster { get; }
    public IReadOnlyList<MessageService.MessageServiceClient> Clients { get; }

    public ClusterManager(IOptions<ServiceSetting> settings, IHttpMessageHandlerFactory handlers)
    {
        IsMaster = settings.Value.IsMaster;
        var clients = new List<MessageService.MessageServiceClient>();
        if (IsMaster)
        {
            foreach (var url in settings.Value.SecondariesEndpoints ?? [])
            {
                var channel = GrpcChannel.ForAddress(url, new GrpcChannelOptions
                {
                    HttpHandler = handlers.CreateHandler(url)
                });
                _channels.Add(channel);
                clients.Add(new MessageService.MessageServiceClient(channel));
            }
        }
        Clients = clients;
    }

    public void Dispose()
    {
        foreach (var channel in _channels)
            channel.Dispose();
    }
}
