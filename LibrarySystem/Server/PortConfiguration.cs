namespace DistributedSystem.Server;

public static class PortConfiguration
{
    public static bool TryParse(string? value, out int port)
    {
        return int.TryParse(value ?? "5000", out port) && port >= 1 && port <= 65535;
    }
}
