using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace DistributedSystem.Server;

public record NodeMessage(string Type, int NodeId = 0, long Round = 0, int Leader = 0,
    int CopyId = 0, int ReaderId = 0, bool Yes = false, int YesCount = 0);
public record ConsensusResult(bool Success, int Leader, int YesCount, int Majority, long Round);
public record NodeView(int Id, string Status, string Role);

public static class NodeTransport
{
    public static async Task<NodeMessage?> SendAsync(int id, NodeMessage message)
    {
        try
        {
            using var timeout = new CancellationTokenSource(message.Type == "Propose" ? 2000 : 500);
            using var client = new TcpClient();
            await client.ConnectAsync(Environment.GetEnvironmentVariable($"LIBRARY_NODE_{id}_HOST") ?? "127.0.0.1", 5100 + id, timeout.Token);
            using var stream = client.GetStream();
            using var writer = new StreamWriter(stream, leaveOpen: true) { AutoFlush = true };
            using var reader = new StreamReader(stream, leaveOpen: true);
            await writer.WriteLineAsync(JsonSerializer.Serialize(message).AsMemory(), timeout.Token);
            var line = await reader.ReadLineAsync(timeout.Token);
            return line == null ? null : JsonSerializer.Deserialize<NodeMessage>(line);
        }
        catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException or JsonException)
        {
            return null;
        }
    }
}

public static class ConsensusNode
{
    public static async Task RunAsync(int id, bool voteNo)
    {
        var listener = new TcpListener(IPAddress.Any, 5100 + id);
        listener.Start();
        long round = 0;
        int leader = 0;
        var gate = new object();
        Console.WriteLine($"Node {id} AVAILABLE on {5100 + id}");
        while (true)
        {
            var client = await listener.AcceptTcpClientAsync();
            _ = Task.Run(async () =>
            {
                using (client)
                using (var stream = client.GetStream())
                using (var reader = new StreamReader(stream, leaveOpen: true))
                using (var writer = new StreamWriter(stream, leaveOpen: true) { AutoFlush = true })
                {
                    try
                    {
                        var line = await reader.ReadLineAsync();
                        if (line == null) return;
                        var request = JsonSerializer.Deserialize<NodeMessage>(line);
                        if (request == null) return;
                        NodeMessage response;
                        lock (gate)
                        {
                            if (request.Type == "Election" && request.Round > round)
                            {
                                round = request.Round;
                                leader = request.Leader;
                                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Node {id} AVAILABLE {(id == leader ? "LEADER" : "FOLLOWER")} round={round}");
                            }
                            response = request.Type switch
                            {
                                "Heartbeat" => new("Alive", id, round, leader),
                                "Election" when request.Round == round => new("Accepted", id, round, leader),
                                "Vote" when request.Round == round && request.Leader == leader => new("Vote", id, round, leader, Yes: !voteNo),
                                "Propose" when request.Round == round && leader == id => new("Propose", id, round, leader),
                                _ => new("Error", id, round, leader)
                            };
                        }
                        if (response.Type == "Propose")
                        {
                            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Leader Node {id} PROPOSE CopyId={request.CopyId} ReaderId={request.ReaderId} BookStatus=Borrowed");
                            var votes = await Task.WhenAll(Enumerable.Range(1, 5).Where(n => n != id).Select(n => NodeTransport.SendAsync(n, new NodeMessage("Vote", id, request.Round, id, request.CopyId, request.ReaderId))));
                            int yes = voteNo ? 0 : 1;
                            Console.WriteLine($"Node {id} {(voteNo ? "NO" : "YES")}");
                            foreach (var vote in votes.Where(v => v != null))
                            {
                                Console.WriteLine($"Node {vote!.NodeId} {(vote.Type == "Vote" ? (vote.Yes ? "YES" : "NO") : "ERROR")}");
                                if (vote.Type == "Vote" && vote.Round == request.Round && vote.Yes) yes++;
                            }
                            lock (gate)
                                response = new NodeMessage(round == request.Round && leader == id ? "Result" : "Error", id, request.Round, id, YesCount: yes);
                            Console.WriteLine($"YES={yes} Majority=3 {(yes >= 3 ? "CONSENSUS ACHIEVED" : "CONSENSUS NOT ACHIEVED")}");
                        }
                        await writer.WriteLineAsync(JsonSerializer.Serialize(response));
                    }
                    catch (Exception ex) when (ex is JsonException or IOException or SocketException)
                    {
                        Console.WriteLine($"Node {id} ERROR {ex.Message}");
                    }
                }
            });
        }
    }
}

public sealed class ConsensusCoordinator
{
    private readonly object _gate = new();
    private readonly SemaphoreSlim _pollLock = new(1, 1);
    private readonly int[] _misses = new int[5];
    private readonly bool[] _available = new bool[5];
    private int _leader;
    private long _round = DateTime.UtcNow.Ticks;

    public ConsensusCoordinator() => _ = Task.Run(MonitorAsync);

    private async Task MonitorAsync()
    {
        while (true)
        {
            await PollAsync();
            await Task.Delay(1000);
        }
    }

    private async Task PollAsync()
    {
        await _pollLock.WaitAsync();
        try
        {
            var responses = await Task.WhenAll(Enumerable.Range(1, 5).Select(id => NodeTransport.SendAsync(id, new NodeMessage("Heartbeat"))));
            bool changed = false;
            int leader;
            long round;
            lock (_gate)
            {
                for (int i = 0; i < 5; i++)
                {
                    bool alive = responses[i]?.Type == "Alive" && responses[i]?.NodeId == i + 1;
                    _misses[i] = alive ? 0 : _misses[i] + 1;
                    bool available = alive || (_available[i] && _misses[i] < 2);
                    if (available != _available[i])
                    {
                        _available[i] = available;
                        changed = true;
                        Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Node {i + 1} {(available ? "AVAILABLE" : "HEARTBEAT TIMEOUT FAILED")}");
                    }
                }
                if (changed)
                {
                    _leader = Enumerable.Range(1, 5).Where(id => _available[id - 1]).DefaultIfEmpty(0).Max();
                    _round++;
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Election started round={_round}; Node {_leader} elected LEADER");
                }
                foreach (var response in responses)
                {
                    if (response?.Type != "Alive" || response.Round < _round)
                        continue;

                    _round = response.Leader == _leader ? response.Round : response.Round + 1;
                }
                leader = _leader;
                round = _round;
            }
            if (leader != 0)
                await Task.WhenAll(Enumerable.Range(1, 5).Where(id => responses[id - 1] != null).Select(id => NodeTransport.SendAsync(id, new NodeMessage("Election", Round: round, Leader: leader))));
        }
        finally { _pollLock.Release(); }
    }

    public NodeView[] Status()
    {
        lock (_gate)
            return Enumerable.Range(1, 5).Select(id => new NodeView(id, _available[id - 1] ? "AVAILABLE" : "FAILED", _available[id - 1] && id == _leader ? "LEADER" : "FOLLOWER")).ToArray();
    }

    public async Task<ConsensusResult> VoteAsync(int copyId, int readerId)
    {
        await _pollLock.WaitAsync();
        try
        {
            int leader;
            long round;
            lock (_gate) { leader = _leader; round = _round; }
            if (leader == 0) return new(false, 0, 0, 3, round);
            var result = await NodeTransport.SendAsync(leader, new NodeMessage("Propose", Round: round, Leader: leader, CopyId: copyId, ReaderId: readerId));
            var heartbeat = await NodeTransport.SendAsync(leader, new NodeMessage("Heartbeat"));
            bool success = result?.Type == "Result" && result.NodeId == leader && result.Round == round && result.YesCount >= 3
                && heartbeat?.Type == "Alive" && heartbeat.NodeId == leader && heartbeat.Round == round && heartbeat.Leader == leader;
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] YES={result?.YesCount ?? 0} Majority=3 {(success ? "CONSENSUS ACHIEVED" : "CONSENSUS NOT ACHIEVED")}");
            return new(success, leader, result?.YesCount ?? 0, 3, round);
        }
        finally { _pollLock.Release(); }
    }
}
