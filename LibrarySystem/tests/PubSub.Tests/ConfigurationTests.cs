using DistributedSystem.Server;
using Xunit;

namespace PubSub.Tests;

public class ConfigurationTests
{
    [Theory]
    [InlineData(null, true, 5000)]
    [InlineData("1234", true, 1234)]
    [InlineData("0", false, 0)]
    [InlineData("65536", false, 65536)]
    [InlineData("bad", false, 0)]
    public void PortIsValidated(string? value, bool valid, int expected)
    {
        Assert.Equal(valid, PortConfiguration.TryParse(value, out var port));
        Assert.Equal(expected, port);
    }

    [Fact]
    public async Task InvalidJsonReturnsErrorWithoutDatabase()
    {
        var handler = new RequestHandler(new BusinessLogic());
        var response = await handler.HandleRequestAsync("{");
        Assert.Contains("\"success\": false", response);
    }
}
