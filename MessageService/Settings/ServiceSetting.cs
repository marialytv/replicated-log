namespace MasterService.Settings;

public class ServiceSetting
{
    public double TimeoutInSec { get; set; } = 10;
    public double RetryIntervalInSec { get; set; } = 2;

    public bool IsMaster { get; set; }
    public List<string>? SecondariesEndpoints { get; set; }
}
