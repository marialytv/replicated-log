using Grpc.Core;
using GrpcServices;
using MasterService.Managers;
using MasterService.Settings;
using Microsoft.Extensions.Options;

namespace MasterService.ReplicationHelpers;

public sealed class ReplicaDelivery(
    ClusterManager cluster,
    MessageLog journal,
    IOptionsMonitor<ServiceSetting> settings,
    IHostApplicationLifetime lifetime,
    ILogger<ReplicaDelivery> logger)
{
    private readonly Dictionary<string, Replica> _replicas = cluster.Clients.ToDictionary(
        replica => replica.Key, replica => new Replica(replica.Key, replica.Value));

    public List<Task> Replicate(DataRequest request) =>
        _replicas.Values.Select(replica => EnsureDelivery(replica, request)).ToList();

    public void ObserveInstance(string endpoint, string instanceId)
    {
        if (string.IsNullOrEmpty(instanceId))
            return;

        var replica = _replicas[endpoint];
        lock (replica.Sync)
        {
            var previousInstance = replica.InstanceId;
            replica.InstanceId = instanceId;
            if (previousInstance is null || previousInstance == instanceId)
                return;

            var messages = journal.ReplicationSnapshot();
            for (var index = 0; index < messages.Length; index++)
            {
                var sequence = index + 1L;
                if (replica.Deliveries.TryGetValue(sequence, out var pending) && pending.Task.IsCompletedSuccessfully)
                    replica.Deliveries.Remove(sequence);

                _ = EnsureDelivery(replica, new DataRequest { SequenceID = sequence, Message = messages[index] });
            }
        }
    }

    private Task EnsureDelivery(Replica replica, DataRequest request)
    {
        lock (replica.Sync)
        {
            if (replica.Deliveries.TryGetValue(request.SequenceID, out var delivery))
                return delivery.Task;

            delivery = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            replica.Deliveries.Add(request.SequenceID, delivery);
            _ = RetryAsync(replica, request, delivery);
            return delivery.Task;
        }
    }

    private async Task RetryAsync(Replica replica, DataRequest request, TaskCompletionSource delivery)
    {
        var stopping = lifetime.ApplicationStopping;
        try
        {
            while (true)
            {
                stopping.ThrowIfCancellationRequested();
                try
                {
                    using var call = replica.Client.ProcessMessageAsync(request,
                        deadline: DateTime.UtcNow.AddSeconds(settings.CurrentValue.TimeoutInSec),
                        cancellationToken: stopping);
                    var ack = await call.ResponseAsync;

                    lock (replica.Sync)
                    {
                        // An ACK from a process that has since restarted cannot finish this delivery.
                        if (replica.InstanceId is null && !string.IsNullOrEmpty(ack.InstanceId))
                            replica.InstanceId = ack.InstanceId;

                        if (replica.InstanceId is null || replica.InstanceId == ack.InstanceId)
                        {
                            delivery.TrySetResult();
                            return;
                        }
                    }
                }
                catch (RpcException error) when (!stopping.IsCancellationRequested)
                {
                    logger.LogDebug("Sequence {Sequence} to {Endpoint} will retry after {Status}",
                        request.SequenceID, replica.Endpoint, error.StatusCode);
                }

                await Task.Delay(TimeSpan.FromSeconds(settings.CurrentValue.RetryIntervalInSec), stopping);
            }
        }
        catch (Exception) when (stopping.IsCancellationRequested)
        {
            delivery.TrySetCanceled(stopping);
        }
        catch (Exception error)
        {
            logger.LogError(error, "Delivery of sequence {Sequence} to {Endpoint} stopped",
                request.SequenceID, replica.Endpoint);
            delivery.TrySetException(error);
        }
    }

    private sealed class Replica(string endpoint, MessageService.MessageServiceClient client)
    {
        public string Endpoint { get; } = endpoint;
        public MessageService.MessageServiceClient Client { get; } = client;
        public Lock Sync { get; } = new();
        public Dictionary<long, TaskCompletionSource> Deliveries { get; } = new();
        public string? InstanceId { get; set; }
    }
}
