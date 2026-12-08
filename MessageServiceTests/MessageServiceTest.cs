using System.Diagnostics;
using Grpc.Core;
using GrpcServices;

namespace MessageServiceTests;

[TestFixture]
public class MessageServiceTest
{
    [Test]
    public async Task ChangesAndRemovesDelaysOnTheSameCluster()
    {
        await using var cluster = await ClusterHarness.StartAsync();
        var master = cluster.ConnectToMaster();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        cluster.SetSecondary1Delay(5);
        var started = Stopwatch.GetTimestamp();
        await WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token);
        Assert.That(Stopwatch.GetElapsedTime(started), Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(4.9)), "m1 waits for S1");
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(new[] { "m1" }));

        cluster.SetSecondary2Delay(6);
        started = Stopwatch.GetTimestamp();
        await WriteMessage(master, "m2", TimeSpan.FromSeconds(10), timeout.Token);
        Assert.That(Stopwatch.GetElapsedTime(started), Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(5.9)), "m2 waits for S2");
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));

        cluster.SetSecondary1Delay(0);
        cluster.SetSecondary2Delay(0);
        await WriteMessage(master, "m3", TimeSpan.FromSeconds(4), timeout.Token);

        string[] expected = ["m1", "m2", "m3"];
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(expected), "Master");
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(expected), "Secondary1");
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(expected), "Secondary2");
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task ReplicatesInParallelAndWaitsForBothAcknowledgements(bool releaseSecondary1First)
    {
        var secondary1Gate = new ReplicationGate();
        var secondary2Gate = new ReplicationGate();
        await using var cluster = await ClusterHarness.StartAsync(secondary1Gate, secondary2Gate);
        var master = cluster.ConnectToMaster();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var call = master.AddMessageAsync(new MessageRequest { Message = "pending", WriteConcern = 3 },
            cancellationToken: timeout.Token);
        var write = call.ResponseAsync;
        string[] expected = ["pending"];

        // A sequential sender cannot reach both links with both requests held here.
        await Task.WhenAll(secondary1Gate.RequestSent, secondary2Gate.RequestSent).WaitAsync(timeout.Token);
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(expected), "Master appends before replication");
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.Empty, "S1 has not received the write");
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.Empty, "S2 has not received the write");
        Assert.That(write.IsCompleted, Is.False, "The client is still waiting for both ACKs");

        secondary1Gate.AllowRequest();
        secondary2Gate.AllowRequest();
        await Task.WhenAll(secondary1Gate.AckReceived, secondary2Gate.AckReceived).WaitAsync(timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(expected), "S1 appends before ACK");
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(expected), "S2 appends before ACK");

        var firstAck = releaseSecondary1First ? secondary1Gate : secondary2Gate;
        var lastAck = releaseSecondary1First ? secondary2Gate : secondary1Gate;
        await firstAck.AllowAcknowledgement().WaitAsync(timeout.Token);
        var observationWindow = Task.Delay(TimeSpan.FromMilliseconds(250), timeout.Token);
        Assert.That(await Task.WhenAny(write, observationWindow), Is.SameAs(observationWindow),
            "One ACK must leave the client waiting");

        await lastAck.AllowAcknowledgement().WaitAsync(timeout.Token);
        Assert.That((await write.WaitAsync(timeout.Token)).Message, Is.EqualTo("pending"));
    }

    [TestCase(1)]
    [TestCase(2)]
    public async Task WriteConcernAllowsClientToReturnBeforeAllReplicasAcknowledge(int writeConcern)
    {
        var secondary1Gate = new ReplicationGate();
        var secondary2Gate = new ReplicationGate();
        await using var cluster = await ClusterHarness.StartAsync(secondary1Gate, secondary2Gate);
        var master = cluster.ConnectToMaster();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var call = master.AddMessageAsync(new MessageRequest { Message = "pending", WriteConcern = writeConcern },
            cancellationToken: timeout.Token);
        var write = call.ResponseAsync;

        await Task.WhenAll(secondary1Gate.RequestSent, secondary2Gate.RequestSent).WaitAsync(timeout.Token);
        if (writeConcern == 1)
        {
            Assert.That((await write.WaitAsync(timeout.Token)).Message, Is.EqualTo("pending"));
        }
        else
        {
            Assert.That(write.IsCompleted, Is.False);
        }

        secondary2Gate.AllowRequest();
        await secondary2Gate.AckReceived.WaitAsync(timeout.Token);
        await secondary2Gate.AllowAcknowledgement().WaitAsync(timeout.Token);
        Assert.That((await write.WaitAsync(timeout.Token)).Message, Is.EqualTo("pending"));
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.Empty);

        secondary1Gate.AllowRequest();
        await secondary1Gate.AckReceived.WaitAsync(timeout.Token);
        await secondary1Gate.AllowAcknowledgement().WaitAsync(timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(new[] { "pending" }));
    }

    [TestCase(3, 2)]
    [TestCase(4, 3)]
    [TestCase(0, 3)]
    public async Task FourNodeClusterWaitsForTheRequestedNumberOfAcks(int writeConcern, int replicaAcks)
    {
        ReplicationGate[] links = [new(), new(), new()];
        await using var cluster = await ClusterHarness.StartAsync(3, links);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();
        var write = WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token, writeConcern);

        await Task.WhenAll(links.Select(link => link.RequestSent)).WaitAsync(timeout.Token);
        foreach (var link in links.Take(replicaAcks - 1))
            await ReleaseReplicaAsync(link, timeout.Token);

        await AssertWriteIsPendingAsync(write, timeout.Token);
        await ReleaseReplicaAsync(links[replicaAcks - 1], timeout.Token);
        Assert.That((await write.WaitAsync(timeout.Token)).Message, Is.EqualTo("m1"));

        foreach (var link in links.Skip(replicaAcks))
            await ReleaseReplicaAsync(link, timeout.Token);

        foreach (var replica in cluster.Secondaries)
            Assert.That(await ReadMessages(replica, timeout.Token), Is.EqualTo(new[] { "m1" }));
    }

    [Test]
    public async Task FailedReplicaDoesNotEndTheWaitForAHealthyReplica()
    {
        var failed = new ReplicationGate();
        var healthy = new ReplicationGate();
        await using var cluster = await ClusterHarness.StartAsync(failed, healthy);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();
        var write = WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token, writeConcern: 2);

        await Task.WhenAll(failed.RequestSent, healthy.RequestSent).WaitAsync(timeout.Token);
        failed.FailRequest();
        await AssertWriteIsPendingAsync(write, timeout.Token);

        await ReleaseReplicaAsync(healthy, timeout.Token);
        Assert.That((await write.WaitAsync(timeout.Token)).Message, Is.EqualTo("m1"));
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.Empty);
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1" }));
    }

    [Test]
    public async Task ImpossibleWriteConcernReturnsUnavailableWhileTheRemainingReplicaIsPending()
    {
        var failed1 = new ReplicationGate();
        var failed2 = new ReplicationGate();
        var healthy = new ReplicationGate();
        await using var cluster = await ClusterHarness.StartAsync(3, failed1, failed2, healthy);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();
        var write = WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token, writeConcern: 3);

        await Task.WhenAll(failed1.RequestSent, failed2.RequestSent, healthy.RequestSent).WaitAsync(timeout.Token);
        failed1.FailRequest();
        failed2.FailRequest();
        var error = Assert.ThrowsAsync<RpcException>(async () => await write.WaitAsync(timeout.Token));
        Assert.That(error!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(new[] { "m1" }));

        await ReleaseReplicaAsync(healthy, timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondaries[2], timeout.Token), Is.EqualTo(new[] { "m1" }));
    }

    [TestCase(-1)]
    [TestCase(4)]
    public async Task OutOfRangeWriteConcernDoesNotAppendAnEntry(int writeConcern)
    {
        await using var cluster = await ClusterHarness.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();

        var error = Assert.ThrowsAsync<RpcException>(async () =>
            await WriteMessage(master, "invalid", TimeSpan.FromSeconds(10), timeout.Token, writeConcern));
        Assert.That(error!.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
        Assert.That(await ReadMessages(master, timeout.Token), Is.Empty);

        await WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(new[] { "m1" }));
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1" }));
    }

    [Test]
    public async Task TransportDeliversABatchInReverseButSecondaryPublishesTheMasterOrder()
    {
        var reorder = new ReorderingLink();
        await using var cluster = await ClusterHarness.StartAsync(secondary1Link: reorder);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();

        await WriteMessage(master, "m1", TimeSpan.FromSeconds(10), timeout.Token, writeConcern: 1);
        await reorder.FirstBuffered.WaitAsync(timeout.Token);
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.Empty);

        await WriteMessage(master, "m2", TimeSpan.FromSeconds(10), timeout.Token, writeConcern: 3);
        Assert.That(reorder.ArrivalOrder, Is.EqualTo(new long[] { 2, 1 }));
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1", "m2" }));
    }

    [Test]
    public async Task LaterW1CompletesWhileW3WaitsAndTheDelayedReplicaCatchesUp()
    {
        var slowLink = new ReplicationGate(passFirstRequest: true);
        await using var cluster = await ClusterHarness.StartAsync(secondary2Link: slowLink);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var master = cluster.ConnectToMaster();
        var deadline = TimeSpan.FromSeconds(10);

        await WriteMessage(master, "m1", deadline, timeout.Token, writeConcern: 1);
        await WaitForLogAsync(cluster.Secondary2, ["m1"], timeout.Token);
        await WriteMessage(master, "m2", deadline, timeout.Token, writeConcern: 2);
        var waiting = WriteMessage(master, "m3", deadline, timeout.Token, writeConcern: 3);
        await WaitForLogAsync(master, ["m1", "m2", "m3"], timeout.Token);
        await WriteMessage(master, "m4", deadline, timeout.Token, writeConcern: 1);

        Assert.That(waiting.IsCompleted, Is.False);
        string[] fullLog = ["m1", "m2", "m3", "m4"];
        await WaitForLogAsync(cluster.Secondary1, fullLog, timeout.Token);
        Assert.That(await ReadMessages(master, timeout.Token), Is.EqualTo(fullLog));
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(new[] { "m1" }));

        await ReleaseReplicaAsync(slowLink, timeout.Token);
        Assert.That((await waiting.WaitAsync(timeout.Token)).Message, Is.EqualTo("m3"));
        await WaitForLogAsync(cluster.Secondary2, fullLog, timeout.Token);
    }

    [Test]
    public async Task SecondaryAcknowledgesOnlyMatchingMessagesForAnExistingSequence()
    {
        await using var cluster = await ClusterHarness.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await WriteMessage(cluster.ConnectToMaster(), "m1", TimeSpan.FromSeconds(10), timeout.Token);

        await cluster.Secondary1.ProcessMessageAsync(new DataRequest { SequenceID = 1, Message = "m1" },
            cancellationToken: timeout.Token);
        var error = Assert.ThrowsAsync<RpcException>(async () => await cluster.Secondary1.ProcessMessageAsync(
            new DataRequest { SequenceID = 1, Message = "conflict" }, cancellationToken: timeout.Token));
        Assert.That(error!.StatusCode, Is.EqualTo(StatusCode.FailedPrecondition));
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(new[] { "m1" }));
    }

    [Test]
    public async Task ConcurrentClientWritesAreAllStoredOnEveryNode()
    {
        await using var cluster = await ClusterHarness.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        const int clientCount = 8;
        const int writesPerClient = 32;
        var batches = Enumerable.Range(0, clientCount)
            .Select(client => Enumerable.Range(0, writesPerClient).Select(message => $"{client}-{message}").ToArray())
            .ToArray();
        var clients = batches.Select(_ => cluster.ConnectToMaster()).ToArray();

        var writes = clients.Zip(batches, (client, messages) =>
            messages.Select(message => WriteMessage(client, message, TimeSpan.FromSeconds(20), timeout.Token)));
        var responses = await Task.WhenAll(writes.SelectMany(batch => batch));

        var expected = batches.SelectMany(batch => batch).ToArray();
        Assert.That(responses.Select(response => response.Message), Is.EqualTo(expected), "Write responses");
        var masterOrder = await ReadMessages(clients[0], timeout.Token);
        Assert.That(masterOrder, Is.EquivalentTo(expected), "Master");
        Assert.That(await ReadMessages(cluster.Secondary1, timeout.Token), Is.EqualTo(masterOrder), "Secondary1");
        Assert.That(await ReadMessages(cluster.Secondary2, timeout.Token), Is.EqualTo(masterOrder), "Secondary2");
    }

    private static async Task ReleaseReplicaAsync(ReplicationGate link, CancellationToken cancellationToken)
    {
        link.AllowRequest();
        await link.AllowAcknowledgement().WaitAsync(cancellationToken);
    }

    private static async Task AssertWriteIsPendingAsync(Task write, CancellationToken cancellationToken)
    {
        var observation = Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
        Assert.That(await Task.WhenAny(write, observation), Is.SameAs(observation));
        await observation;
    }

    private static async Task WaitForLogAsync(MessageService.MessageServiceClient client, string[] expected,
        CancellationToken cancellationToken)
    {
        while (!(await ReadMessages(client, cancellationToken)).SequenceEqual(expected))
            await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken);
    }

    private static async Task<MessageResponse> WriteMessage(MessageService.MessageServiceClient client, string message,
        TimeSpan deadline, CancellationToken cancellationToken, int writeConcern = 0)
    {
        using var call = client.AddMessageAsync(new MessageRequest { Message = message, WriteConcern = writeConcern },
            deadline: DateTime.UtcNow + deadline, cancellationToken: cancellationToken);
        return await call.ResponseAsync;
    }

    private static async Task<string[]> ReadMessages(MessageService.MessageServiceClient client,
        CancellationToken cancellationToken)
    {
        using var call = client.GetMessagesAsync(new Empty(), cancellationToken: cancellationToken);
        var response = await call.ResponseAsync;
        return response.Items.Select(item => item.Message).ToArray();
    }
}
