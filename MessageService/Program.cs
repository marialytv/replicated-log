using MasterService.Managers;
using MasterService.ReplicationHelpers;
using MasterService.Settings;
using Serilog;

var app = Program.BuildApplication(WebApplication.CreateBuilder(args));
app.Run(app.Configuration["ServiceConfig:SelfUrl"]);

public partial class Program
{
    public static WebApplication BuildApplication(WebApplicationBuilder builder)
    {
        builder.Services.AddGrpc();
        var serviceConfig = builder.Configuration.GetSection("ServiceConfig");
        var isMaster = serviceConfig.GetValue<bool>(nameof(ServiceSetting.IsMaster));
        builder.Services.AddOptions<ServiceSetting>().Bind(serviceConfig)
            .Validate(settings => settings.TimeoutInSec is > 0 and <= int.MaxValue / 1000.0 &&
                settings.RetryIntervalInSec is > 0 and <= int.MaxValue / 1000.0,
                "Retry interval and attempt timeout must be positive and within the supported timer range.")
            .ValidateOnStart();
        if (isMaster)
        {
            builder.Services.ConfigureHttpClientDefaults(client =>
                client.UseSocketsHttpHandler((handler, _) => handler.EnableMultipleHttp2Connections = true));
            builder.Services.AddSingleton<ClusterManager>();
            builder.Services.AddSingleton<MessageLog>();
            builder.Services.AddSingleton<ReplicaDelivery>();
            builder.Services.AddSingleton<ReplicaHeartbeats>();
            builder.Services.AddHostedService(services => services.GetRequiredService<ReplicaHeartbeats>());
        }
        else
        {
            builder.Services.AddSingleton<WriteAheadLog>();
        }
        builder.Services.AddSerilog((services, loggerConfiguration) => loggerConfiguration
            .ReadFrom.Configuration(builder.Configuration)
            .ReadFrom.Services(services));

        var application = builder.Build();
        if (isMaster)
        {
            application.MapGrpcService<MasterMessageService>();
            application.MapGet("/health", (ReplicaHeartbeats heartbeats) => heartbeats.Snapshot());
        }
        else
            application.MapGrpcService<SecondaryMessageService>();
        return application;
    }
}
