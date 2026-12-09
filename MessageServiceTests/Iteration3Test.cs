namespace MessageServiceTests;

public partial class MessageServiceTest
{
    [Test]
    public async Task RetriesDroppedMessagesAndReplaysTimedOutAcksWithoutDuplicateEntries()
    {
        var s1 = new RetryLink { Online = false };
        var releaseAck = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var s2 = new RetryLink
        {
            BeforeAck = (sequence, cancellation) => sequence == 2 ? releaseAck.Task.WaitAsync(cancellation) : Task.CompletedTask
        };
        await using var cluster = await ClusterHarness.StartWithRetriesAsync(0.05, 0.25, s1, s2);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();

        await WriteMessage(master, "m1", TimeSpan.FromSeconds(5), timeout.Token, writeConcern: 1);
        await WaitForAsync(() => s1.Attempts(1) >= 3, timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.Empty);
        s1.Online = true;
        await WaitForLogAsync(cluster.Secondary1, ["m1"], timeout.Token);

        await WriteMessage(master, "m2", TimeSpan.FromSeconds(5), timeout.Token, writeConcern: 1);
        await WaitForAsync(() => s2.Delivered(2) >= 3, timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));
        releaseAck.SetResult();

        await WaitForLogAsync(cluster.Secondary1, ["m1", "m2"], timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));
    }

    [Test]
    public async Task SecondaryKeepsItsLogPrefixUntilTheMissingMessageIsRetried()
    {
        var allowMissing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var s1 = new RetryLink
        {
            BeforeSend = (sequence, attempt, cancellation) => (sequence, attempt) switch
            {
                (3, 1) => Task.FromException(new HttpRequestException("First delivery of m3 was dropped.")),
                (3, _) => allowMissing.Task.WaitAsync(cancellation),
                _ => Task.CompletedTask
            }
        };
        await using var cluster = await ClusterHarness.StartWithRetriesAsync(0.05, 0.5, s1, null);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();

        for (var index = 1; index <= 2; index++)
            await WriteMessage(master, $"m{index}", TimeSpan.FromSeconds(5), timeout.Token, writeConcern: 1);
        await WaitForLogAsync(cluster.Secondary1, ["m1", "m2"], timeout.Token);

        await WriteMessage(master, "m3", TimeSpan.FromSeconds(5), timeout.Token, writeConcern: 1);
        await WaitForAsync(() => s1.Attempts(3) >= 2, timeout.Token);
        await WriteMessage(master, "m4", TimeSpan.FromSeconds(5), timeout.Token, writeConcern: 1);
        await WaitForAsync(() => s1.Delivered(4) == 1, timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));

        allowMissing.SetResult();
        await WaitForLogAsync(cluster.Secondary1, ["m1", "m2", "m3", "m4"], timeout.Token);
    }

    [Test]
    public async Task LateReplicaCatchesUpAndUnblocksW3WhileOtherWritesAndRetriesContinue()
    {
        var firstRetry = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var s2WaitingForM3 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var s1 = new RetryLink
        {
            BeforeSend = async (sequence, attempt, cancellation) =>
            {
                if ((sequence, attempt) != (4, 1))
                    return;

                await s2WaitingForM3.Task.WaitAsync(cancellation);
                throw new HttpRequestException("First delivery of m4 to S1 was dropped.");
            }
        };
        var s2 = new RetryLink
        {
            Online = false,
            BeforeSend = (sequence, _, cancellation) =>
            {
                if (sequence != 3)
                    return Task.CompletedTask;

                s2WaitingForM3.TrySetResult();
                return firstRetry.Task.WaitAsync(cancellation);
            }
        };
        await using var cluster = await ClusterHarness.StartWithLateSecondaryAsync(0.05, 1, s1, s2);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();
        var deadline = TimeSpan.FromSeconds(8);

        await WriteMessage(master, "m1", deadline, timeout.Token, writeConcern: 1);
        await WriteMessage(master, "m2", deadline, timeout.Token, writeConcern: 2);
        var waiting = WriteMessage(master, "m3", deadline, timeout.Token, writeConcern: 3);
        await WaitForLogAsync(master, ["m1", "m2", "m3"], timeout.Token);
        await WriteMessage(master, "m4", deadline, timeout.Token, writeConcern: 1);

        await WaitForAsync(() => s2.Attempts(3) >= 2, timeout.Token);
        Assert.That(waiting.IsCompleted, Is.False);
        await WaitForHealthAsync(cluster, "http://secondary2/", "Unhealthy", timeout.Token);
        await cluster.StartSecondary2Async();
        s2.Online = true;
        await WaitForHealthAsync(cluster, "http://secondary2/", "Healthy", timeout.Token);

        string[] fullLog = ["m1", "m2", "m3", "m4"];
        await WaitForLogAsync(cluster.Secondary1, fullLog, timeout.Token);
        Assert.That(s1.Attempts(4), Is.GreaterThanOrEqualTo(2));
        await WaitForAsync(() => s2.Delivered(4) >= 1, timeout.Token);
        Assert.That(waiting.IsCompleted, Is.False);
        await WaitForLogAsync(cluster.Secondary2, ["m1", "m2"], timeout.Token);

        firstRetry.SetResult();
        Assert.That((await waiting.WaitAsync(timeout.Token)).Message, Is.EqualTo("m3"));
        await WaitForLogAsync(cluster.Secondary2, fullLog, timeout.Token);
    }

    private static async Task WaitForAsync(Func<bool> condition, CancellationToken cancellationToken)
    {
        while (!condition())
            await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken);
    }

    private static async Task WaitForHealthAsync(ClusterHarness cluster, string endpoint, string expected,
        CancellationToken cancellationToken)
    {
        while ((await cluster.ReadHealthAsync(cancellationToken)).GetValueOrDefault(endpoint) != expected)
            await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken);
    }
}
