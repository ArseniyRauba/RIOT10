using System;
using System.Text.Json;

namespace DistributedSystem.Client
{
    class Program
    {
        static void Main(string[] args)
        {
            Console.WriteLine("=== КЛИЕНТ БИБЛИОТЕКИ ===\n");
            
            var host = Environment.GetEnvironmentVariable("LIBRARY_SERVER_HOST") ?? "127.0.0.1";
            var portText = Environment.GetEnvironmentVariable("LIBRARY_SERVER_PORT") ?? "5000";
            if (!int.TryParse(portText, out var port) || port < 1 || port > 65535)
            {
                Console.Error.WriteLine("Некорректный LIBRARY_SERVER_PORT");
                return;
            }
            var client = new LibraryClient(host, port);
            
            if (!client.Connect())
                return;

            bool running = true;
            
            while (running)
            {
                try
                {
                    Console.WriteLine("┌─────────────────────────────────────┐");
                    Console.WriteLine("│         МЕНЮ БИБЛИОТЕКИ             │");
                    Console.WriteLine("├─────────────────────────────────────┤");
                    Console.WriteLine("│ 1. Поиск книги (SearchBook)         │");
                    Console.WriteLine("│ 2. Взять книгу (BorrowBook)         │");
                    Console.WriteLine("│ 3. Вернуть книгу (ReturnBook)       │");
                    Console.WriteLine("│ 4. Рассчитать штраф (CalculateFine) │");
                    Console.WriteLine("│ 5. Показать всю информацию          │");
                    Console.WriteLine("│ 6. Параллельный поиск               │");
                    Console.WriteLine("│ 7. Выдача с блокировкой (lock)      │");
                    Console.WriteLine("│ 8. Синхронизация времени            │");
                    Console.WriteLine("│ 9. Выдача без синхронизации         │");
                    Console.WriteLine("│ 10. Выдача с семафором              │");
                    Console.WriteLine("│ 11. Без транзакции: успех           │");
                    Console.WriteLine("│ 12. Без транзакции: ошибка          │");
                    Console.WriteLine("│ 13. Транзакция: COMMIT              │");
                    Console.WriteLine("│ 14. Транзакция: ROLLBACK            │");
                    Console.WriteLine("│ 15. Состояние Primary/Replica       │");
                    Console.WriteLine("│ 16. Переключиться на Replica        │");
                    Console.WriteLine("│ 17. Синхронизировать резервную копию│");
                    Console.WriteLine("│ 18. Восстановить Primary            │");
                    Console.WriteLine("│ 19. Забронировать книгу             │");
                    Console.WriteLine("│ 20. Состояние Pub/Sub               │");
                    Console.WriteLine("│ 21. Доступность Subscriber          │");
                    Console.WriteLine("│ 22. Повторить доставку              │");
                    Console.WriteLine("│ 23. Доступность Broker              │");
                    Console.WriteLine("│ 24. Состояние узлов                 │");
                    Console.WriteLine("│ 25. Выдача по консенсусу            │");
                    Console.WriteLine("│ 0. Выход                            │");
                    Console.WriteLine("└─────────────────────────────────────┘");
                    Console.Write("\nВыберите действие: ");

                    string choice = Console.ReadLine();
                    string response = null;

                    switch (choice)
                    {
                        case "1":
                            response = SearchBook(client);
                            break;
                        case "2":
                            response = BorrowBook(client);
                            break;
                        case "3":
                            response = ReturnBook(client);
                            break;
                        case "4":
                            response = CalculateFine(client);
                            break;
                        case "5":
                            response = client.SendRequest(RequestBuilder.BuildGetAllInfoRequest());
                            break;
                        case "6":
                            response = DelayedDemoRequest(client);
                            break;
                        case "7":
                            response = ReservationRequest(client, "BorrowBook");
                            break;
                        case "8":
                            Console.Write("Смещение часов клиента в секундах: ");
                            var offset = int.Parse(Console.ReadLine());
                            Console.Write("Задержка ответа сервера в миллисекундах: ");
                            var delay = int.Parse(Console.ReadLine());
                            client.SynchronizeTime(TimeSpan.FromSeconds(offset), delay);
                            response = null;
                            break;
                        case "9":
                            response = ReservationRequest(client, "BorrowBookNoSync");
                            break;
                        case "10":
                            response = ReservationRequest(client, "BorrowBookSemaphore");
                            break;
                        case "11":
                            response = DemoLoanRequest(client, false, false);
                            break;
                        case "12":
                            response = DemoLoanRequest(client, false, true);
                            break;
                        case "13":
                            response = DemoLoanRequest(client, true, false);
                            break;
                        case "14":
                            response = DemoLoanRequest(client, true, true);
                            break;
                        case "15":
                            response = client.SendRequest(RequestBuilder.BuildReplicationRequest("GetReplicationStatus"));
                            break;
                        case "16":
                            response = client.SendRequest(RequestBuilder.BuildReplicationRequest("FailoverToReplica"));
                            break;
                        case "17":
                            response = client.SendRequest(RequestBuilder.BuildReplicationRequest("SynchronizeReplica"));
                            break;
                        case "18":
                            response = client.SendRequest(RequestBuilder.BuildReplicationRequest("RecoverPrimary"));
                            break;
                        case "19":
                            response = ReserveBook(client);
                            break;
                        case "20":
                            response = client.SendRequest(RequestBuilder.BuildPubSubControlRequest("GetPubSubStatus"));
                            break;
                        case "21":
                            response = SetSubscriberAvailability(client);
                            break;
                        case "22":
                            response = client.SendRequest(RequestBuilder.BuildPubSubControlRequest("RetryPendingEvents"));
                            break;
                        case "23":
                            response = SetBrokerAvailability(client);
                            break;
                        case "24":
                            response = client.SendRequest(RequestBuilder.BuildReplicationRequest("GetConsensusStatus"));
                            break;
                        case "25":
                            Console.Write("ID экземпляра: ");
                            int consensusCopy = int.Parse(Console.ReadLine()!);
                            Console.Write("ID читателя: ");
                            int consensusReader = int.Parse(Console.ReadLine()!);
                            response = client.SendRequest(JsonSerializer.Serialize(new { operation = "ConsensusBorrowBook", parameters = new { copyId = consensusCopy, readerId = consensusReader } }));
                            break;
                        case "0":
                            running = false;
                            continue;
                        default:
                            Console.WriteLine("\nНеверный выбор. Попробуйте снова.");
                            Console.ReadKey();
                            continue;
                    }

                    if (response != null)
                        DisplayResponse(response);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"\nОшибка: {ex.Message}");
                }

                if (running)
                {
                    Console.WriteLine("\nНажмите любую клавишу для продолжения...");
                    Console.ReadKey();
                    Console.Clear();
                }
            }

            client.Disconnect();
        }

        static string DelayedDemoRequest(LibraryClient client)
        {
            Console.Write("\nВведите название или автора: ");
            string query = Console.ReadLine() ?? string.Empty;
            Console.Write("Задержка обработки на сервере (мс, например 3000): ");
            int delayMs = int.Parse(Console.ReadLine() ?? "0");
            return client.SendRequest(RequestBuilder.BuildSearchBookRequest(query, delayMs));
        }

        static string DemoLoanRequest(LibraryClient client, bool useTransaction, bool failAfterFirstOperation)
        {
            Console.Write("ID экземпляра книги (CopyId): ");
            int copyId = int.Parse(Console.ReadLine() ?? string.Empty);
            Console.Write("ID читателя: ");
            int readerId = int.Parse(Console.ReadLine() ?? string.Empty);
            Console.Write("Имя клиента для журнала: ");
            string clientName = Console.ReadLine() ?? "Client";

            string request = useTransaction
                ? RequestBuilder.BuildDemoLoanTransactionRequest(copyId, readerId, clientName, failAfterFirstOperation)
                : RequestBuilder.BuildDemoLoanWithoutTransactionRequest(copyId, readerId, clientName, failAfterFirstOperation);

            return client.SendRequest(request);
        }

        static string ReservationRequest(LibraryClient client, string operation)
        {
            Console.WriteLine("\nОтправляется один запрос от этого клиента.");
            Console.WriteLine("Для ручного теста запустите второй экземпляр клиента и введите тот же CopyId.");
            Console.Write("ID экземпляра книги (CopyId): ");
            int copyId = int.Parse(Console.ReadLine() ?? string.Empty);
            Console.Write("ID читателя: ");
            int readerId = int.Parse(Console.ReadLine() ?? string.Empty);
            Console.Write("Имя клиента для журнала: ");
            string clientName = Console.ReadLine() ?? "Client";
            Console.Write("Задержка обработки на сервере в мс (для одновременного старта, например 3000): ");
            int delayMs = int.Parse(Console.ReadLine() ?? "0");

            string request = operation switch
            {
                "BorrowBookNoSync" => RequestBuilder.BuildBorrowBookNoSyncRequest(copyId, readerId, clientName, delayMs),
                "BorrowBookSemaphore" => RequestBuilder.BuildBorrowBookSemaphoreRequest(copyId, readerId, delayMs, clientName),
                _ => RequestBuilder.BuildBorrowBookRequest(copyId, readerId, delayMs, clientName)
            };

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> REQUEST SENT | {operation} | CopyId={copyId}");
            return client.SendRequest(request);
        }

        static string SearchBook(LibraryClient client)
        {
            Console.Write("\nВведите название или автора: ");
            string query = Console.ReadLine();
            return client.SendRequest(RequestBuilder.BuildSearchBookRequest(query));
        }

        static string BorrowBook(LibraryClient client)
        {
            Console.Write("\nID экземпляра книги (CopyId): ");
            int copyId = int.Parse(Console.ReadLine());
            
            Console.Write("ID читателя: ");
            int readerId = int.Parse(Console.ReadLine());

            return client.SendRequest(RequestBuilder.BuildBorrowBookRequest(copyId, readerId));
        }

        static string ReturnBook(LibraryClient client)
        {
            Console.Write("\nID выдачи (LoanId): ");
            int loanId = int.Parse(Console.ReadLine());
            return client.SendRequest(RequestBuilder.BuildReturnBookRequest(loanId));
        }

        static string ReserveBook(LibraryClient client)
        {
            Console.Write("\nID экземпляра книги (CopyId): ");
            int copyId = int.Parse(Console.ReadLine());
            Console.Write("ID читателя: ");
            int readerId = int.Parse(Console.ReadLine());
            return client.SendRequest(RequestBuilder.BuildReserveBookRequest(copyId, readerId));
        }

        static string SetSubscriberAvailability(LibraryClient client)
        {
            Console.Write("Имя Subscriber (Logger, BookService, NotificationService, AnalyticsService): ");
            string subscriberName = Console.ReadLine() ?? string.Empty;
            Console.Write("Доступен (true/false): ");
            bool available = bool.Parse(Console.ReadLine() ?? string.Empty);
            return client.SendRequest(RequestBuilder.BuildPubSubControlRequest(
                "SetSubscriberAvailability",
                new Dictionary<string, object>
                {
                    ["subscriberName"] = subscriberName,
                    ["available"] = available
                }));
        }

        static string SetBrokerAvailability(LibraryClient client)
        {
            Console.Write("Имя Broker (Broker 1 или Broker 2): ");
            string brokerName = Console.ReadLine() ?? string.Empty;
            Console.Write("Доступен (true/false): ");
            bool available = bool.Parse(Console.ReadLine() ?? string.Empty);
            return client.SendRequest(RequestBuilder.BuildPubSubControlRequest(
                "SetBrokerAvailability",
                new Dictionary<string, object>
                {
                    ["brokerName"] = brokerName,
                    ["available"] = available
                }));
        }

        static string CalculateFine(LibraryClient client)
        {
            Console.Write("\nID выдачи (LoanId): ");
            int loanId = int.Parse(Console.ReadLine());
            return client.SendRequest(RequestBuilder.BuildCalculateFineRequest(loanId));
        }

        static void DisplayResponse(string responseJson)
        {
            try
            {
                var options = new JsonSerializerOptions
                {
                    PropertyNameCaseInsensitive = true,
                    WriteIndented = true
                };

                using (JsonDocument doc = JsonDocument.Parse(responseJson))
                {
                    JsonElement root = doc.RootElement;
                    
                    bool success = root.GetProperty("success").GetBoolean();
                    string message = root.GetProperty("message").GetString();

                    Console.WriteLine($"\n{(success ? "✓" : "✗")} {message}");

                    if (root.TryGetProperty("data", out JsonElement data) && 
                        data.ValueKind != JsonValueKind.Null)
                    {
                        string formattedData = JsonSerializer.Serialize(data, new JsonSerializerOptions 
                        { 
                            WriteIndented = true,
                            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping
                        });
                        Console.WriteLine($"\nДанные:\n{formattedData}");
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\nОшибка обработки ответа: {ex.Message}");
                Console.WriteLine($"Сырой ответ: {responseJson}");
            }
        }
    }
}
