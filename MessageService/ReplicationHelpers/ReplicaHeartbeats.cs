using System.Collections.Concurrent;
using Grpc.Core;
using GrpcServices;
using MasterService.Managers;
using MasterService.Settings;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace MasterService.ReplicationHelpers;

public sealed class ReplicaHeartbeats(
    ClusterManager cluster, ReplicaDelivery delivery, IOptionsMonitor<ServiceSetting> settings) : BackgroundService
{
    private readonly ConcurrentDictionary<string, string> _status = new(
        cluster.Clients.Keys.ToDictionary(endpoint => endpoint, _ => "Suspected"));

    public Dictionary<string, string> Snapshot() => new(_status);

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(cluster.Clients.Select(replica => ProbeAsync(replica.Key, replica.Value, stoppingToken)));

    private async Task ProbeAsync(string endpoint, MessageService.MessageServiceClient replica, CancellationToken stoppingToken)
    {
        var consecutiveFailures = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            HealthResponse? response = null;
            try
            {
                using var call = replica.CheckHealthAsync(new Empty(),
                    deadline: DateTime.UtcNow.AddSeconds(Math.Min(settings.CurrentValue.TimeoutInSec, 2)),
                    cancellationToken: stoppingToken);
                response = await call.ResponseAsync;
            }
            catch (RpcException) when (!stoppingToken.IsCancellationRequested)
            {
            }
            catch (RpcException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            if (response?.Status == (int)HealthStatus.Healthy)
            {
                consecutiveFailures = 0;
                delivery.ObserveInstance(endpoint, response.InstanceId);
                _status[endpoint] = "Healthy";
            }
            else
            {
                consecutiveFailures = Math.Min(consecutiveFailures + 1, 2);
                _status[endpoint] = consecutiveFailures == 1 ? "Suspected" : "Unhealthy";
            }

            await Task.Delay(TimeSpan.FromSeconds(settings.CurrentValue.RetryIntervalInSec), stoppingToken);
        }
    }
}
