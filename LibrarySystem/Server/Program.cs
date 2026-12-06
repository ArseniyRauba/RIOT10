using System;

namespace DistributedSystem.Server
{
    class Program
    {
        static void Main(string[] args)
        {
            if (args.Length >= 2 && args[0] == "--node" && int.TryParse(args[1], out int nodeId) && nodeId is >= 1 and <= 5)
            {
                ConsensusNode.RunAsync(nodeId, args.Contains("--vote-no")).GetAwaiter().GetResult();
                return;
            }
            Console.WriteLine("=== СЕРВЕР БИБЛИОТЕКИ ===\n");

            var password = Environment.GetEnvironmentVariable("MSSQL_SA_PASSWORD");
            var connectionString = Environment.GetEnvironmentVariable("LIBRARY_DB_CONNECTION") ??
                $"Server=localhost,1433;Database=LibrarySystem;User Id=sa;Password={password};Encrypt=False;TrustServerCertificate=True;Connect Timeout=3;";

            var primaryEnvironmentConnectionString = Environment.GetEnvironmentVariable("LIBRARY_PRIMARY_DB_CONNECTION");
            var replicaConnectionString = Environment.GetEnvironmentVariable("LIBRARY_REPLICA_DB_CONNECTION") ??
                $"Server=localhost,1434;Database=LibrarySystem;User Id=sa;Password={password};Encrypt=False;TrustServerCertificate=True;Connect Timeout=3;";
            var portText = Environment.GetEnvironmentVariable("LIBRARY_SERVER_PORT") ?? "5000";
            if (!PortConfiguration.TryParse(portText, out var port))
            {
                Console.Error.WriteLine("Некорректный LIBRARY_SERVER_PORT");
                Environment.ExitCode = 1;
                return;
            }
            var businessLogic = new BusinessLogic(primaryEnvironmentConnectionString ?? connectionString, replicaConnectionString);
            bool demoDelays = Environment.GetEnvironmentVariable("LIBRARY_PUBSUB_DEMO_DELAYS") == "1";
            var requestHandler = new RequestHandler(businessLogic, LibraryPubSub.CreateDefault(demoDelays));
            var server = new LibraryServer();

            try
            {
                server.Start(port, requestHandler);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Критическая ошибка сервера: {ex.Message}");
                Environment.ExitCode = 1;
            }
            finally
            {
                server.Stop();
            }
        }
    }
}
