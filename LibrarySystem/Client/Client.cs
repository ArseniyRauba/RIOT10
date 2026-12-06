using System;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Diagnostics;

namespace DistributedSystem.Client
{
    public class LibraryClient
    {
        private TcpClient _client;
        private NetworkStream _stream;
        private readonly string _serverAddress;
        private readonly int _serverPort;

        public LibraryClient(string serverAddress, int serverPort)
        {
            _serverAddress = serverAddress;
            _serverPort = serverPort;
        }

        public bool Connect()
        {
            try
            {
                _client = new TcpClient(_serverAddress, _serverPort);
                _stream = _client.GetStream();
                Console.WriteLine($"Подключено к серверу {_serverAddress}:{_serverPort}\n");
                return true;
            }
            catch (SocketException)
            {
                Console.WriteLine("Ошибка: Сервер недоступен!");
                Console.WriteLine($"Проверьте адрес {_serverAddress}:{_serverPort}.");
                return false;
            }
        }

        public string SendRequest(string requestJson)
        {
            if (_stream == null)
                throw new Exception("Клиент не подключен к серверу");

            try
            {
                byte[] requestData = Encoding.UTF8.GetBytes(requestJson);
                byte[] lengthPrefix = BitConverter.GetBytes(requestData.Length);
                
                _stream.Write(lengthPrefix, 0, lengthPrefix.Length);
                _stream.Write(requestData, 0, requestData.Length);

                byte[] lengthBuffer = new byte[4];
                int bytesRead = _stream.Read(lengthBuffer, 0, 4);
                
                if (bytesRead == 0)
                    throw new Exception("Соединение потеряно; результат операции неизвестен");

                int responseLength = BitConverter.ToInt32(lengthBuffer, 0);
                byte[] responseData = new byte[responseLength];
                
                int totalRead = 0;
                while (totalRead < responseLength)
                {
                    int read = _stream.Read(responseData, totalRead, responseLength - totalRead);
                    if (read == 0)
                        throw new Exception("Соединение потеряно; результат операции неизвестен");
                    totalRead += read;
                }

                return Encoding.UTF8.GetString(responseData);
            }
            catch (SocketException ex)
            {
                throw new Exception($"Соединение потеряно; результат операции неизвестен: {ex.Message}");
            }
        }

        public void SynchronizeTime(TimeSpan clockOffset, int delayMs = 0)
        {
            var localBefore = DateTime.UtcNow + clockOffset;//offset
            var stopwatch = Stopwatch.StartNew();
            var response = SendRequest(RequestBuilder.BuildTimeRequest(delayMs));
            stopwatch.Stop();

            using var document = JsonDocument.Parse(response);
            var serverTime = document.RootElement.GetProperty("data").GetProperty("serverTime").GetDateTime();
            var rtt = stopwatch.Elapsed;
            var estimatedServerTime = serverTime + TimeSpan.FromTicks(rtt.Ticks / 2);
            var correction = estimatedServerTime - localBefore;
            var correctedTime = DateTime.UtcNow + clockOffset + correction;

            Console.WriteLine($"Local time: {localBefore:O}");
            Console.WriteLine($"Server time: {serverTime:O}");
            Console.WriteLine($"RTT: {rtt.TotalMilliseconds:F0} ms");
            Console.WriteLine($"Estimated network delay: {rtt.TotalMilliseconds / 2:F0} ms");
            Console.WriteLine($"Calculated offset: {correction.TotalMilliseconds:F0} ms");
            Console.WriteLine($"Corrected time: {correctedTime:O}");
        }

        public void Disconnect()
        {
            _stream?.Close();
            _client?.Close();
            Console.WriteLine("\nОтключено от сервера");
        }
    }
}
