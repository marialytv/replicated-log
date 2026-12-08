using Grpc.Core;
using GrpcServices;
using MasterService.ReplicationHelpers;
using MasterService.Settings;
using Microsoft.Extensions.Options;

public sealed class SecondaryMessageService(
    WriteAheadLog log, IOptionsMonitor<ServiceSetting> settings,
    ILogger<SecondaryMessageService> logger) : MessageService.MessageServiceBase
{
    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context)
    {
        var snapshot = new MessageList();
        snapshot.Items.AddRange(log.GetCommittedMessages()
            .Select(message => new MessageResponse { Message = message }));
        return Task.FromResult(snapshot);
    }

    public override Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context) =>
        throw new RpcException(new Status(StatusCode.FailedPrecondition, "Send client writes to the master."));

    public override async Task<DataResponse> ProcessMessage(DataRequest request, ServerCallContext context)
    {
        if (request.SequenceID < 1)
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Sequence ID must be positive."));

        var config = settings.CurrentValue;
        if (config.IsReorderingEnabled)
            await Task.Delay(Random.Shared.Next(10, 500), context.CancellationToken);

        await Task.Delay(config.Delay, context.CancellationToken);
        var committed = await log.AppendAsync(request.SequenceID, request.Message).WaitAsync(context.CancellationToken);
        if (!committed)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition,
                $"A different message already exists at sequence {request.SequenceID}."));
        }

        logger.LogInformation("Secondary acknowledged {Message} at sequence {Sequence}",
            request.Message, request.SequenceID);
        return new DataResponse { Output = $"Committed Sequence {request.SequenceID} to memory" };
    }
}
