using Grpc.Core;
using GrpcServices;
using MasterService.Managers;
using MasterService.ReplicationHelpers;
using MasterService.Settings;
using Microsoft.Extensions.Options;

public sealed class MessageServiceImpl(
    ClusterManager cluster, MessageLog log, WriteAheadLog orderedReplicaLog, IOptionsMonitor<ServiceSetting> settings,
    ILogger<MessageServiceImpl> logger) : MessageService.MessageServiceBase
{
    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context)
    {
        if (cluster.IsMaster)
            return Task.FromResult(log.Snapshot());

        var snapshot = new MessageList();
        snapshot.Items.AddRange(orderedReplicaLog.GetCommittedMessages()
            .Select(message => new MessageResponse { Message = message }));
        return Task.FromResult(snapshot);
    }

    public override async Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context)
    {
        if (!cluster.IsMaster)
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Send client writes to the master."));

        var sequence = log.Append(request.Message);
        var writeConcern = request.WriteConcern == 0 ? WriteConcern.All : (WriteConcern)request.WriteConcern;
        logger.LogInformation("Master appended {Message} with write concern {WriteConcern}", request.Message, writeConcern);

        var data = new DataRequest { Message = request.Message, SequenceID = sequence };
        var replications = cluster.Clients.Select(client =>
            client.ProcessMessageAsync(data).ResponseAsync).ToArray();
        if (writeConcern == WriteConcern.All)
            await Task.WhenAll(replications);
        else if (writeConcern == WriteConcern.MasterAndSecondary && replications.Length > 0)
            await await Task.WhenAny(replications);

        return new MessageResponse { Message = request.Message };
    }

    public override async Task<DataResponse> ProcessMessage(DataRequest request, ServerCallContext context)
    {
        if (cluster.IsMaster)
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Replication targets a secondary."));

        var config = settings.CurrentValue;
        if (config.IsReorderingEnabled)
            await Task.Delay(Random.Shared.Next(10, 500), context.CancellationToken);

        await Task.Delay(config.Delay, context.CancellationToken);
        var result = await orderedReplicaLog.AppendAsync(request.SequenceID, request.Message);
        logger.LogInformation("Secondary appended {Message} at sequence {Sequence}. Returning ACK",
            request.Message, request.SequenceID);
        return new DataResponse { Output = result };
    }
}
