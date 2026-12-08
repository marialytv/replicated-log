using Grpc.Core;
using GrpcServices;
using MasterService.Managers;

public sealed class MasterMessageService(
    ClusterManager cluster, MessageLog log, IHostApplicationLifetime lifetime,
    ILogger<MasterMessageService> logger) : MessageService.MessageServiceBase
{
    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context) =>
        Task.FromResult(log.Snapshot());

    public override async Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context)
    {
        var nodeCount = cluster.Clients.Count + 1;
        // The proto3 default preserves the original wait-for-all behavior for older clients.
        var writeConcern = request.WriteConcern == 0 ? nodeCount : request.WriteConcern;
        if (writeConcern < 1 || writeConcern > nodeCount)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                $"Write concern must be between 1 and {nodeCount}."));
        }

        var sequence = log.Append(request.Message);
        logger.LogInformation("Master appended {Message} with write concern {WriteConcern}", request.Message, writeConcern);

        var data = new DataRequest { Message = request.Message, SequenceID = sequence };
        var pending = cluster.Clients.Select(client => ReplicateAsync(client, data)).ToList();
        var needed = writeConcern - 1;
        while (needed > 0 && pending.Count >= needed)
        {
            var completed = await Task.WhenAny(pending).WaitAsync(context.CancellationToken);
            pending.Remove(completed);
            if (await completed)
                needed--;
        }

        if (needed > 0)
        {
            throw new RpcException(new Status(StatusCode.Unavailable,
                $"Could not receive {writeConcern - 1} successful replica acknowledgements."));
        }

        return new MessageResponse { Message = request.Message };
    }

    public override Task<DataResponse> ProcessMessage(DataRequest request, ServerCallContext context) =>
        throw new RpcException(new Status(StatusCode.FailedPrecondition, "Replication targets a secondary."));

    private async Task<bool> ReplicateAsync(MessageService.MessageServiceClient replica, DataRequest data)
    {
        try
        {
            // Once appended, replication continues even when the client has enough ACKs or stops waiting.
            using var call = replica.ProcessMessageAsync(data, cancellationToken: lifetime.ApplicationStopping);
            await call.ResponseAsync;
            return true;
        }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Replication of sequence {Sequence} failed", data.SequenceID);
            return false;
        }
    }
}
