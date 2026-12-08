using System;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Encodings.Web;
using System.Threading;
using System.Threading.Tasks;

namespace DistributedSystem.Server
{
    public class RequestHandler
    {
        private readonly BusinessLogic _businessLogic;
        private readonly EventPublisher _eventPublisher;
        private readonly SemaphoreSlim _replicationLock = new SemaphoreSlim(1, 1);
        private readonly ConsensusCoordinator _consensus = new ConsensusCoordinator();
        private readonly SemaphoreSlim _consensusLock = new SemaphoreSlim(1, 1);

        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            WriteIndented = true
        };

        public RequestHandler(BusinessLogic businessLogic, EventPublisher? eventPublisher = null)
        {
            _businessLogic = businessLogic;
            _eventPublisher = eventPublisher ?? LibraryPubSub.CreateDefault();
        }

        public string HandleRequest(string requestJson, string clientName = "Client")
        {
            return HandleRequestAsync(requestJson, clientName).GetAwaiter().GetResult();
        }

        public async Task<string> HandleRequestAsync(string requestJson, string clientName = "Client")
        {
            try
            {
                var jsonNode = JsonNode.Parse(requestJson);

                if (jsonNode == null)
                    return CreateErrorResponse("Пустой запрос");

                string? operation = jsonNode["operation"]?.GetValue<string>() ??
                                   jsonNode["Operation"]?.GetValue<string>();

                if (string.IsNullOrEmpty(operation))
                    return CreateErrorResponse("Отсутствует поле operation");

                var parameters = jsonNode["parameters"] as JsonObject ?? new JsonObject();
                var requestClientName = GetStringValue(parameters, "clientName") ?? clientName;
                var delayMs = GetDelayMs(parameters);
                if (delayMs > 0)
                    await Task.Delay(delayMs);

                return operation switch
                {
                    "SearchBook" => HandleSearchBook(parameters),
                    "GetConsensusStatus" => JsonSerializer.Serialize(new { success = true, data = _consensus.Status() }, JsonOptions),
                    "ConsensusBorrowBook" => await ConsensusBorrowAsync(parameters, requestClientName),
                    "BorrowBook" => await ExecuteWriteAsync(() => HandleBorrowBookAsync(parameters, requestClientName)),
                    "BorrowBookNoSync" => await ExecuteWriteAsync(() => HandleBorrowBookNoSyncAsync(parameters, requestClientName)),
                    "BorrowBookSemaphore" => await ExecuteWriteAsync(() => HandleBorrowBookSemaphoreAsync(parameters, requestClientName)),
                    "DemoLoanTransaction" => await ExecuteWriteAsync(() => HandleDemoLoanTransactionAsync(parameters, requestClientName)),
                    "DemoLoanWithoutTransaction" => await ExecuteWriteAsync(() => HandleDemoLoanWithoutTransactionAsync(parameters, requestClientName)),
                    "ReturnBook" => await ExecuteWriteAsync(() => HandleReturnBookAsync(parameters, requestClientName)),
                    "ReserveBook" => await ExecuteWriteAsync(() => HandleReserveBookAsync(parameters, requestClientName)),
                    "CalculateFine" => await ExecuteWriteAsync(() => Task.FromResult(HandleCalculateFine(parameters))),
                    "GetAllInfo" => HandleGetAllInfo(),
                    "TimeRequest" => HandleTimeRequest(),
                    "GetReplicationStatus" => HandleReplicationStatus(),
                    "FailoverToReplica" => await ExecuteControlAsync(HandleFailoverToReplica),
                    "SynchronizeReplica" => await ExecuteControlAsync(HandleSynchronizeReplica),
                    "RecoverPrimary" => await ExecuteControlAsync(HandleRecoverPrimary),
                    "GetPubSubStatus" => HandlePubSubStatus(),
                    "RetryPendingEvents" => await RetryPendingEventsAsync(),
                    "SetSubscriberAvailability" => SetSubscriberAvailability(parameters),
                    "SetBrokerAvailability" => SetBrokerAvailability(parameters),
                    _ => CreateErrorResponse($"Неизвестная операция: {operation}")
                };
            }
            catch (Microsoft.Data.SqlClient.SqlException ex)
            {
                Console.Error.WriteLine($"Ошибка базы данных: код {ex.Number}");
                if (ex.Number is 50001 or 50002 or 50003)
                    return CreateErrorResponse(ex.Message);
                return CreateErrorResponse("База данных недоступна или запрос завершился ошибкой.");
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Ошибка обработки: {ex.GetType().Name}");
                return CreateErrorResponse($"Ошибка: {ex.Message}");
            }
        }

        private async Task<string> ConsensusBorrowAsync(JsonObject parameters, string clientName)
        {
            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) || copyId <= 0 ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId) || readerId <= 0)
                return CreateErrorResponse("Укажите корректные copyId и readerId");
            await _consensusLock.WaitAsync();
            try
            {
                var result = await _consensus.VoteAsync(copyId, readerId);
                if (!result.Success)
                    return JsonSerializer.Serialize(new { success = false, message = "CONSENSUS NOT ACHIEVED", data = result }, JsonOptions);
                var response = await ExecuteWriteAsync(() => HandleBorrowBookAsync(parameters, clientName));
                var json = JsonNode.Parse(response)!.AsObject();
                json["consensus"] = JsonSerializer.SerializeToNode(result);
                return json.ToJsonString(JsonOptions);
            }
            finally { _consensusLock.Release(); }
        }

        private async Task<string> ExecuteWriteAsync(Func<Task<string>> operation)
        {
            await _replicationLock.WaitAsync();
            try
            {
                var response = await operation();
                var responseNode = JsonNode.Parse(response)
                    ?? throw new JsonException("Не удалось разобрать ответ операции для синхронизации.");
                try
                {
                    _businessLogic.ReplicateFromActiveToStandby();
                    responseNode["replication"] = JsonSerializer.SerializeToNode(new
                    {
                        success = true,
                        message = "Изменения синхронно переданы на резервный экземпляр."
                    });
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[REPLICATION] Ошибка синхронизации: {ex.Message}");
                    responseNode["replication"] = JsonSerializer.SerializeToNode(new
                    {
                        success = false,
                        message = $"Основная операция выполнена, но резервная копия не синхронизирована: {ex.Message}"
                    });
                }

                return responseNode.ToJsonString(JsonOptions);
            }
            finally
            {
                _replicationLock.Release();
            }
        }

        private async Task<string> ExecuteControlAsync(Func<string> operation)
        {
            await _replicationLock.WaitAsync();
            try
            {
                return operation();
            }
            finally
            {
                _replicationLock.Release();
            }
        }

        private string HandleReplicationStatus()
        {
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Состояние экземпляров БД получено",
                data = _businessLogic.GetReplicationStatus()
            }, JsonOptions);
        }

        private string HandleFailoverToReplica()
        {
            _businessLogic.FailoverToReplica();
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Обслуживание запросов переключено на Replica",
                data = _businessLogic.GetReplicationStatus()
            }, JsonOptions);
        }

        private string HandleSynchronizeReplica()
        {
            _businessLogic.ReplicateFromActiveToStandby();
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Резервный экземпляр синхронизирован с активным",
                data = _businessLogic.GetReplicationStatus()
            }, JsonOptions);
        }

        private string HandleRecoverPrimary()
        {
            _businessLogic.RecoverPrimaryFromReplica();
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Primary восстановлен из Replica и снова активен",
                data = _businessLogic.GetReplicationStatus()
            }, JsonOptions);
        }

        private static int GetDelayMs(JsonObject parameters)
        {
            if (!parameters.TryGetPropertyValue("delayMs", out var node) || node == null)
                return 0;

            var value = node.ToString();
            return int.TryParse(value, out var delayMs) ? delayMs : 0;
        }

        private string HandleSearchBook(JsonObject parameters)
        {
            if (!parameters.ContainsKey("query"))
                return CreateErrorResponse("Отсутствует параметр query");

            string? query = GetStringValue(parameters, "query");

            if (string.IsNullOrEmpty(query))
                return CreateErrorResponse("Параметр query пуст");

            var result = _businessLogic.SearchBook(query);

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = $"Найдено книг: {result.Count} - проверка",
                data = result
            }, JsonOptions);
        }

        private async Task<string> HandleBorrowBookAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            string? copyIdStr = GetStringValue(parameters, "copyId");
            string? readerIdStr = GetStringValue(parameters, "readerId");

            if (!int.TryParse(copyIdStr, out int copyId))
                return CreateErrorResponse("Некорректный copyId");

            if (!int.TryParse(readerIdStr, out int readerId))
                return CreateErrorResponse("Некорректный readerId");

            var result = _businessLogic.BorrowBook(copyId, readerId, clientName);
            await PublishBookEventAsync("BookBorrowed", result.CopyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = result.Id.ToString(),
                ["ReaderId"] = result.ReaderId.ToString()
            });

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = $"Экземпляр книги выдан. ID выдачи: {result.Id}",
                data = result
            }, JsonOptions);
        }

        private async Task<string> HandleBorrowBookSemaphoreAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId))
                return CreateErrorResponse("Некорректные параметры copyId или readerId");

            var result = await _businessLogic.BorrowBookSemaphoreAsync(copyId, readerId, clientName);
            await PublishBookEventAsync("BookBorrowed", result.CopyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = result.Id.ToString(),
                ["ReaderId"] = result.ReaderId.ToString()
            });
            return JsonSerializer.Serialize(new { success = true, message = $"Экземпляр книги выдан. ID выдачи: {result.Id}", data = result }, JsonOptions);
        }

        private async Task<string> HandleBorrowBookNoSyncAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId))
                return CreateErrorResponse("Некорректные параметры copyId или readerId");

            var result = _businessLogic.BorrowBookWithoutSynchronization(copyId, readerId, clientName);
            await PublishBookEventAsync("BookBorrowed", result.CopyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = result.Id.ToString(),
                ["ReaderId"] = result.ReaderId.ToString()
            });
            return JsonSerializer.Serialize(new { success = true, message = $"Экземпляр книги выдан. ID выдачи: {result.Id}", data = result }, JsonOptions);
        }

        private async Task<string> HandleDemoLoanTransactionAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId))
                return CreateErrorResponse("Некорректные параметры copyId или readerId");

            bool failAfterInsert = bool.TryParse(GetStringValue(parameters, "failAfterInsert"), out bool shouldFail) && shouldFail;
            var loanId = _businessLogic.DemoLoanTransaction(copyId, readerId, clientName, failAfterInsert);
            await PublishBookEventAsync("BookBorrowed", copyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = loanId.ToString(),
                ["ReaderId"] = readerId.ToString()
            });

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Составная транзакция выполнена и зафиксирована",
                data = new { loanId }
            }, JsonOptions);
        }

        private async Task<string> HandleDemoLoanWithoutTransactionAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId))
                return CreateErrorResponse("Некорректные параметры copyId или readerId");

            bool failAfterInsert = bool.TryParse(GetStringValue(parameters, "failAfterInsert"), out bool shouldFail) && shouldFail;
            var loanId = _businessLogic.DemoLoanWithoutTransaction(copyId, readerId, clientName, failAfterInsert);
            await PublishBookEventAsync("BookBorrowed", copyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = loanId.ToString(),
                ["ReaderId"] = readerId.ToString()
            });

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Составная операция без транзакции выполнена",
                data = new { loanId }
            }, JsonOptions);
        }

        private string HandleTimeRequest()
        {
            var serverTime = DateTime.UtcNow;
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Время сервера получено",
                data = new { serverTime }
            }, JsonOptions);
        }

        private async Task<string> HandleReturnBookAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("loanId"))
                return CreateErrorResponse("Отсутствует параметр loanId");

            string? loanIdStr = GetStringValue(parameters, "loanId");

            if (!int.TryParse(loanIdStr, out int loanId))
                return CreateErrorResponse("Некорректный loanId");

            var result = _businessLogic.ReturnBook(loanId);
            await PublishBookEventAsync("BookReturned", result.CopyId, clientName, new Dictionary<string, string>
            {
                ["LoanId"] = result.Id.ToString(),
                ["ReaderId"] = result.ReaderId.ToString()
            });

            int days = (result.ReturnDate.Value - result.BorrowDate).Days;
            string fineInfo = days > 14 ? $" (Просрочка: {days - 14} дней)" : "";

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = $"Книга возвращена. Дней использования: {days}{fineInfo}",
                data = result
            }, JsonOptions);
        }

        private async Task<string> HandleReserveBookAsync(JsonObject parameters, string clientName)
        {
            if (!parameters.ContainsKey("copyId") || !parameters.ContainsKey("readerId"))
                return CreateErrorResponse("Отсутствуют параметры copyId или readerId");

            if (!int.TryParse(GetStringValue(parameters, "copyId"), out int copyId) ||
                !int.TryParse(GetStringValue(parameters, "readerId"), out int readerId))
                return CreateErrorResponse("Некорректные параметры copyId или readerId");

            var reservation = _businessLogic.ReserveBook(copyId, readerId);
            await PublishBookEventAsync("BookReserved", reservation.CopyId, clientName, new Dictionary<string, string>
            {
                ["ReservationId"] = reservation.Id.ToString(),
                ["ReaderId"] = reservation.ReaderId.ToString()
            });

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = $"Книга забронирована. ID бронирования: {reservation.Id}",
                data = reservation
            }, JsonOptions);
        }

        private async Task PublishBookEventAsync(
            string eventType,
            int entityId,
            string clientName,
            IReadOnlyDictionary<string, string> data)
        {
            var libraryEvent = LibraryEvent.Create(eventType, entityId, clientName, data);
            var result = await _eventPublisher.PublishAsync(libraryEvent);
            if (!result.Success)
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → ERROR | {eventType} | {result.Error}");
        }

        private string HandlePubSubStatus()
        {
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Состояние Pub/Sub получено",
                data = _eventPublisher.GetStatus()
            }, JsonOptions);
        }

        private async Task<string> RetryPendingEventsAsync()
        {
            int delivered = await _eventPublisher.RetryPendingAsync();
            return JsonSerializer.Serialize(new
            {
                success = true,
                message = $"Повторно доставлено событий: {delivered}",
                data = new { delivered }
            }, JsonOptions);
        }

        private string SetSubscriberAvailability(JsonObject parameters)
        {
            string? subscriberName = GetStringValue(parameters, "subscriberName");
            if (string.IsNullOrWhiteSpace(subscriberName) ||
                !bool.TryParse(GetStringValue(parameters, "available"), out bool available))
                return CreateErrorResponse("Укажите subscriberName и available (true или false)");

            bool found = _eventPublisher.SetSubscriberAvailability(subscriberName, available);
            return JsonSerializer.Serialize(new
            {
                success = found,
                message = found ? $"Состояние подписчика {subscriberName} изменено" : $"Подписчик {subscriberName} не зарегистрирован"
            }, JsonOptions);
        }

        private string SetBrokerAvailability(JsonObject parameters)
        {
            string? brokerName = GetStringValue(parameters, "brokerName");
            if (string.IsNullOrWhiteSpace(brokerName) ||
                !bool.TryParse(GetStringValue(parameters, "available"), out bool available))
                return CreateErrorResponse("Укажите brokerName и available (true или false)");

            bool found = _eventPublisher.SetBrokerAvailability(brokerName, available);
            return JsonSerializer.Serialize(new
            {
                success = found,
                message = found ? $"Состояние {brokerName} изменено" : $"Broker {brokerName} не зарегистрирован"
            }, JsonOptions);
        }

        private string HandleCalculateFine(JsonObject parameters)
        {
            if (!parameters.ContainsKey("loanId"))
                return CreateErrorResponse("Отсутствует параметр loanId");

            string? loanIdStr = GetStringValue(parameters, "loanId");

            if (!int.TryParse(loanIdStr, out int loanId))
                return CreateErrorResponse("Некорректный loanId");

            var result = _businessLogic.CalculateFine(loanId);

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = result.Amount > 0 ? $"Начислен штраф: {result.Amount} руб." : "Штраф не начислен",
                data = result
            }, JsonOptions);
        }

        private string HandleGetAllInfo()
        {
            var result = _businessLogic.GetAllInfo();

            return JsonSerializer.Serialize(new
            {
                success = true,
                message = "Информация получена",
                data = result
            }, JsonOptions);
        }

        private static string? GetStringValue(JsonObject parameters, string key)
        {
            if (!parameters.TryGetPropertyValue(key, out var value) || value == null)
                return null;

            var raw = value.ToString();
            return raw.Trim('"');
        }

        private string CreateErrorResponse(string message)
        {
            return JsonSerializer.Serialize(new
            {
                success = false,
                message = message,
                data = (object?)null
            }, JsonOptions);
        }
    }
}
