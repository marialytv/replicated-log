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
        builder.Services.Configure<ServiceSetting>(serviceConfig);
        if (isMaster)
        {
            builder.Services.AddHttpClient();
            builder.Services.AddSingleton<ClusterManager>();
            builder.Services.AddSingleton<MessageLog>();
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
            application.MapGrpcService<MasterMessageService>();
        else
            application.MapGrpcService<SecondaryMessageService>();
        return application;
    }
}
