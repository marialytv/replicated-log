namespace MasterService.Settings;

public class ServiceSetting
{
    [ConfigurationKeyName("DelayInSec")]
    public int Delay
    {
        get;
        set => field = value * 1000;
    }

    public bool IsReorderingEnabled { get; set; } = false;
    public bool IsAvailable { get; set; } = true;

    public double TimeoutInSec { get; set; } = 10;
    public double RetryIntervalInSec { get; set; } = 2;

    public bool IsMaster { get; set; }
    public List<string>? SecondariesEndpoints { get; set; }
}
