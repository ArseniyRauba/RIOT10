using System.Diagnostics;
using DistributedSystem.Server;
using Xunit;

public class ConsensusTests
{
    [Fact]
    public async Task NodesElectAndRequireMajorityAfterFailures()
    {
        var processes = new List<Process>();
        try
        {
            for (int id = 1; id <= 5; id++)
            {
                var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, CreateNoWindow = true };
                start.ArgumentList.Add(typeof(ConsensusCoordinator).Assembly.Location);
                start.ArgumentList.Add("--node");
                start.ArgumentList.Add(id.ToString());
                processes.Add(Process.Start(start)!);
            }
            var coordinator = new ConsensusCoordinator();
            await WaitForAsync(() => coordinator.Status().Count(n => n.Status == "AVAILABLE") == 5);
            Assert.Equal(5, coordinator.Status().Single(n => n.Role == "LEADER").Id);
            Assert.True((await coordinator.VoteAsync(1, 1)).Success);
            var secondCoordinator = new ConsensusCoordinator();
            await WaitForAsync(() => secondCoordinator.Status().Count(n => n.Status == "AVAILABLE") == 5);
            await Task.Delay(1500);
            Assert.True((await coordinator.VoteAsync(1, 1)).Success);
            Assert.True((await secondCoordinator.VoteAsync(1, 1)).Success);
            for (int id = 5; id >= 3; id--)
            {
                processes[id - 1].Kill();
                await WaitForAsync(() => coordinator.Status().Count(n => n.Status == "AVAILABLE") == id - 1);
                Assert.Equal(id - 1, coordinator.Status().Single(n => n.Role == "LEADER").Id);
                Assert.Equal(id - 1 >= 3, (await coordinator.VoteAsync(1, 1)).Success);
            }
        }
        finally
        {
            foreach (var process in processes)
            {
                if (!process.HasExited) process.Kill();
                process.Dispose();
            }
        }
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        for (int i = 0; i < 100; i++)
        {
            if (condition()) return;
            await Task.Delay(100);
        }
        Assert.Fail("Timed out waiting for node status");
    }
}
