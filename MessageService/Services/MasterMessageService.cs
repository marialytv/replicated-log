using Grpc.Core;
using GrpcServices;
using MasterService.Managers;
using MasterService.ReplicationHelpers;
using Microsoft.Extensions.Diagnostics.HealthChecks;

public sealed class MasterMessageService(
    ClusterManager cluster, MessageLog log, ReplicaDelivery delivery,
    ILogger<MasterMessageService> logger) : MessageService.MessageServiceBase
{
    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context) =>
        Task.FromResult(log.Snapshot());

    public override Task<HealthResponse> CheckHealth(Empty request, ServerCallContext context) =>
        Task.FromResult(new HealthResponse { Status = (int)HealthStatus.Healthy });

    public override async Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context)
    {
        var nodeCount = cluster.Clients.Count + 1;
        var writeConcern = request.WriteConcern == 0 ? nodeCount : request.WriteConcern;
        if (writeConcern < 1 || writeConcern > nodeCount)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                $"Write concern must be between 1 and {nodeCount}."));
        }

        var sequence = log.Append(request.Message);
        logger.LogInformation("Master appended {Message} with write concern {WriteConcern}", request.Message, writeConcern);

        var pending = delivery.Replicate(new DataRequest { Message = request.Message, SequenceID = sequence });
        for (var acknowledged = 1; acknowledged < writeConcern; acknowledged++)
        {
            var completed = await Task.WhenAny(pending).WaitAsync(context.CancellationToken);
            await completed;
            pending.Remove(completed);
        }

        return new MessageResponse { Message = request.Message };
    }

    public override Task<DataResponse> ProcessMessage(DataRequest request, ServerCallContext context) =>
        throw new RpcException(new Status(StatusCode.FailedPrecondition, "Replication targets a secondary."));
}
