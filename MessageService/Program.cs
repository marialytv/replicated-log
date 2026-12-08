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
        builder.Services.Configure<ServiceSetting>(builder.Configuration.GetSection("ServiceConfig"));
        builder.Services.AddHttpClient();
        builder.Services.AddSingleton<ClusterManager>();
        builder.Services.AddSingleton<MessageLog>();
        builder.Services.AddSingleton<WriteAheadLog>();
        builder.Services.AddSerilog((services, loggerConfiguration) => loggerConfiguration
            .ReadFrom.Configuration(builder.Configuration)
            .ReadFrom.Services(services));

        var application = builder.Build();
        application.MapGrpcService<MessageServiceImpl>();
        return application;
    }
}
