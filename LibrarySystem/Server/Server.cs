using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace DistributedSystem.Server
{
    public class LibraryServer
    {
        private TcpListener? _listener;
        private bool _isRunning;
        private int _nextClientId;

        public void Start(int port, RequestHandler requestHandler)
        {
            _listener = new TcpListener(IPAddress.Any, port);
            _listener.Start();
            _isRunning = true;

            Console.WriteLine($"=== СЕРВЕР БИБЛИОТЕКИ ===");
            Console.WriteLine($"Сервер запущен на порту {port}");
            Console.WriteLine("Ожидание подключений...\n");

            _ = Task.Run(() => AcceptClientsAsync(requestHandler));

            while (_isRunning)
            {
                Thread.Sleep(100);
            }
        }

        private async Task AcceptClientsAsync(RequestHandler requestHandler)
        {
            while (_isRunning)
            {
                try
                {
                    var client = await _listener!.AcceptTcpClientAsync();
                    var clientId = Interlocked.Increment(ref _nextClientId);
                    var clientName = $"Client {clientId}";

                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> CONNECTED");
                    _ = Task.Run(() => HandleClientAsync(client, requestHandler, clientName));
                }
                catch (ObjectDisposedException) when (!_isRunning)
                {
                    break;
                }
                catch (SocketException) when (!_isRunning)
                {
                    break;
                }
                catch (Exception ex)
                {
                    if (_isRunning)
                        Console.WriteLine($"Ошибка при принятии подключения: {ex.Message}");
                }
            }
        }

        private async Task HandleClientAsync(TcpClient client, RequestHandler requestHandler, string clientName)
        {
            using (client)
            using (var stream = client.GetStream())
            {
                try
                {
                    while (true)
                    {
                        byte[] lengthBuffer = new byte[4];
                        int bytesRead = await stream.ReadAsync(lengthBuffer, 0, 4);

                        if (bytesRead == 0)
                            break;

                        int messageLength = BitConverter.ToInt32(lengthBuffer, 0);
                        if (messageLength <= 0)
                            continue;

                        byte[] dataBuffer = new byte[messageLength];
                        int totalRead = 0;

                        while (totalRead < messageLength)
                        {
                            int read = await stream.ReadAsync(dataBuffer, totalRead, messageLength - totalRead);
                            if (read == 0) break;
                            totalRead += read;
                        }

                        string requestJson = Encoding.UTF8.GetString(dataBuffer, 0, totalRead == 0 ? dataBuffer.Length : totalRead);
                        string operation = ExtractOperationName(requestJson);
                        int taskId = Task.CurrentId ?? Environment.CurrentManagedThreadId;

                        Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> START | Task={taskId} | Operation={operation}");
                        string responseJson = await requestHandler.HandleRequestAsync(requestJson, clientName);
                        Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> END | Task={taskId} | Operation={operation}");

                        byte[] responseData = Encoding.UTF8.GetBytes(responseJson);
                        byte[] responseLength = BitConverter.GetBytes(responseData.Length);

                        await stream.WriteAsync(responseLength, 0, responseLength.Length);
                        await stream.WriteAsync(responseData, 0, responseData.Length);
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> ERROR | {ex.Message}");
                }
                finally
                {
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> DISCONNECTED");
                }
            }
        }

        private static string ExtractOperationName(string requestJson)
        {
            try
            {
                var jsonNode = JsonNode.Parse(requestJson);
                return jsonNode?["operation"]?.GetValue<string>() ??
                       jsonNode?["Operation"]?.GetValue<string>() ??
                       "UNKNOWN";
            }
            catch
            {
                return "UNKNOWN";
            }
        }

        public void Stop()
        {
            _isRunning = false;
            _listener?.Stop();
            Console.WriteLine("Сервер остановлен");
        }
    }
}