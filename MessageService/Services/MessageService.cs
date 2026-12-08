using Grpc.Core;
using GrpcServices;
using MasterService.Managers;
using MasterService.Settings;
using Microsoft.Extensions.Options;

public sealed class MessageServiceImpl(
    ClusterManager cluster, MessageLog log, IOptionsMonitor<ServiceSetting> settings,
    ILogger<MessageServiceImpl> logger) : MessageService.MessageServiceBase
{
    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context)
    {
        logger.LogInformation("Reading local messages");
        return Task.FromResult(log.Snapshot());
    }

    public override async Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context)
    {
        if (!cluster.IsMaster)
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Send client writes to the master."));

        log.Append(request.Message);
        logger.LogInformation("Master appended {Message}. Waiting for {ReplicaCount} ACKs",
            request.Message, cluster.Clients.Count);

        await Task.WhenAll(cluster.Clients.Select(client =>
            client.ReplicateMessageAsync(request, cancellationToken: context.CancellationToken).ResponseAsync));

        logger.LogInformation("All replicas acknowledged {Message}", request.Message);
        return new MessageResponse { Message = request.Message };
    }

    public override async Task<Empty> ReplicateMessage(MessageRequest request, ServerCallContext context)
    {
        if (cluster.IsMaster)
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Replication targets a secondary."));

        await Task.Delay(settings.CurrentValue.Delay, context.CancellationToken);
        log.Append(request.Message);
        logger.LogInformation("Secondary appended {Message}. Returning ACK", request.Message);
        return new Empty();
    }
}
