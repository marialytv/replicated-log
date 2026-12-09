using Grpc.Core;
using Grpc.Net.Client;
using GrpcServices;

var masterAddress = Environment.GetEnvironmentVariable("master-node") ?? "http://localhost:5003";
using var masterChannel = GrpcChannel.ForAddress(masterAddress);
var masterClient = new MessageService.MessageServiceClient(masterChannel);

var secondary1Address = Environment.GetEnvironmentVariable("secondary1-node") ?? "http://localhost:5001";
using var secondary1Channel = GrpcChannel.ForAddress(secondary1Address);
var secondary1Client = new MessageService.MessageServiceClient(secondary1Channel);

var secondary2Address = Environment.GetEnvironmentVariable("secondary2-node") ?? "http://localhost:5002";
using var secondary2Channel = GrpcChannel.ForAddress(secondary2Address);
var secondary2Client = new MessageService.MessageServiceClient(secondary2Channel);

Console.WriteLine("Console application started.");
Console.WriteLine("Retry test");

try
{
    var task1 = await masterClient.AddMessageAsync(new MessageRequest { Message = "msg1", WriteConcern = 1 })
        .ResponseAsync;
    await RunGetRequests();
    var task2 = await masterClient.AddMessageAsync(new MessageRequest { Message = "msg2", WriteConcern = 2 })
        .ResponseAsync;
    await RunGetRequests();
    // run task3, task4 simultaneously -
    // check that writeconcern=all is not blocking the client and master processes the subsequent request
    var task3 = masterClient.AddMessageAsync(new MessageRequest { Message = "msg3", WriteConcern = 3 })
        .ResponseAsync;
    await RunGetRequests();
    var task4 = await masterClient.AddMessageAsync(new MessageRequest { Message = "msg4", WriteConcern = 1 })
        .ResponseAsync;
    await RunGetRequests();
    await RerunGetRequests(20);
    var completed = await Task.WhenAny(task3, Task.Delay(TimeSpan.FromSeconds(1)));
    if (completed == task3)
        Console.WriteLine($"W=3 acknowledged: {(await task3).Message}");
    else
        Console.WriteLine("W=3 is still waiting for a replica.");
}
catch (RpcException e)
{
    Console.WriteLine("EXCEPTION");
    Console.WriteLine($"{e.StatusCode}: {e.Message}");
}

Console.WriteLine();
//Testing Reordering
// Console.WriteLine("ReorderingTest");
//
// for (int i = 10; i <= 16; i++)
// {
//     var call = await masterClient
//         .AddMessageAsync(new MessageRequest { Message = $"msg{i}", WriteConcern = 1 })
//         .ResponseAsync;
// }
// await RunGetRequests();
// await RerunGetRequests(6);

async Task RerunGetRequests(int seconds)
{
    while (seconds > 0)
    {
        Console.Write($"\rCall another Get requests to check the final state in: {seconds} seconds   ");

        await Task.Delay(TimeSpan.FromSeconds(1));
        seconds--;
    }

    Console.WriteLine();
    await RunGetRequests();
}

async Task RunGetRequests()
{
    await PrintMessages("master", masterClient);
    await PrintMessages("secondary1", secondary1Client);
    await PrintMessages("secondary2", secondary2Client);
}

async Task PrintMessages(string node, MessageService.MessageServiceClient client)
{
    Console.Write($"Messages from {node}: ");
    try
    {
        WriteMessages(await client.GetMessagesAsync(new Empty(), deadline: DateTime.UtcNow.AddSeconds(1)));
    }
    catch (RpcException error)
    {
        Console.WriteLine(error.StatusCode);
    }
}

void WriteMessages(MessageList messages)
{
    foreach (var item in messages.Items)
    {
        Console.Write($"{item.Message}, ");
    }

    Console.WriteLine();
}