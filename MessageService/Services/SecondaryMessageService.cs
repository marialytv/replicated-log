using Grpc.Core;
using GrpcServices;
using MasterService.ReplicationHelpers;
using Microsoft.Extensions.Diagnostics.HealthChecks;

public sealed class SecondaryMessageService(
    WriteAheadLog log, ILogger<SecondaryMessageService> logger) : MessageService.MessageServiceBase
{
    public override Task<HealthResponse> CheckHealth(Empty request, ServerCallContext context) =>
        Task.FromResult(new HealthResponse
        {
            Status = (int)HealthStatus.Healthy,
            InstanceId = log.InstanceId
        });

    public override Task<MessageList> GetMessages(Empty request, ServerCallContext context)
    {
        var snapshot = new MessageList();
        snapshot.Items.AddRange(log.GetCommittedMessages()
            .Select(message => new MessageResponse { Message = message }));
        return Task.FromResult(snapshot);
    }

    public override Task<MessageResponse> AddMessage(MessageRequest request, ServerCallContext context) =>
        throw new RpcException(new Status(StatusCode.FailedPrecondition, "Send client writes to the master."));

    public override Task<DataResponse> ProcessMessage(DataRequest request, ServerCallContext context)
    {
        if (request.SequenceID < 1)
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Sequence ID must be positive."));

        context.CancellationToken.ThrowIfCancellationRequested();
        if (!log.Append(request.SequenceID, request.Message))
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition,
                $"A different message already exists at sequence {request.SequenceID}."));
        }

        logger.LogInformation("Secondary acknowledged {Message} at sequence {Sequence}",
            request.Message, request.SequenceID);
        return Task.FromResult(new DataResponse { Output = "Accepted", InstanceId = log.InstanceId });
    }
}
