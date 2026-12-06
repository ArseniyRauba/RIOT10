using System.Collections.Generic;
using System.Text.Json;

namespace DistributedSystem.Client
{
    public static class RequestBuilder
    {
        public static string BuildSearchBookRequest(string query, int delayMs = 0)
        {
            var parameters = new Dictionary<string, object>
            {
                { "query", query }
            };

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;

            var request = new
            {
                operation = "SearchBook",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildBorrowBookRequest(int copyId, int readerId, int delayMs = 0, string? clientName = null)
        {
            var parameters = new Dictionary<string, object>
            {
                { "copyId", copyId },
                { "readerId", readerId }
            };

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;
            if (clientName != null)
                parameters["clientName"] = clientName;

            var request = new
            {
                operation = "BorrowBook",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildBorrowBookSemaphoreRequest(int copyId, int readerId, int delayMs = 0, string? clientName = null)
        {
            var parameters = new Dictionary<string, object>
            {
                { "copyId", copyId },
                { "readerId", readerId }
            };
            if (delayMs > 0)
                parameters["delayMs"] = delayMs;
            if (clientName != null)
                parameters["clientName"] = clientName;

            var request = new
            {
                operation = "BorrowBookSemaphore",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildBorrowBookNoSyncRequest(int copyId, int readerId, string clientName, int delayMs = 0)
        {
            var parameters = new Dictionary<string, object>
            {
                { "copyId", copyId },
                { "readerId", readerId },
                { "clientName", clientName }
            };

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;

            var request = new
            {
                operation = "BorrowBookNoSync",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildTimeRequest(int delayMs = 0)
        {
            var request = new
            {
                operation = "TimeRequest",
                parameters = new Dictionary<string, object> { { "delayMs", delayMs } }
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildReplicationRequest(string operation)
        {
            var request = new
            {
                operation,
                parameters = new Dictionary<string, object>()
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildPubSubControlRequest(string operation, Dictionary<string, object>? parameters = null)
        {
            var request = new
            {
                operation,
                parameters = parameters ?? new Dictionary<string, object>()
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildReturnBookRequest(int loanId, int delayMs = 0)
        {
            var parameters = new Dictionary<string, object>
            {
                { "loanId", loanId }
            };

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;

            var request = new
            {
                operation = "ReturnBook",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildReserveBookRequest(int copyId, int readerId)
        {
            var request = new
            {
                operation = "ReserveBook",
                parameters = new Dictionary<string, object>
                {
                    { "copyId", copyId },
                    { "readerId", readerId }
                }
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildCalculateFineRequest(int loanId, int delayMs = 0)
        {
            var parameters = new Dictionary<string, object>
            {
                { "loanId", loanId }
            };

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;

            var request = new
            {
                operation = "CalculateFine",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildGetAllInfoRequest(int delayMs = 0)
        {
            var parameters = new Dictionary<string, object>();

            if (delayMs > 0)
                parameters["delayMs"] = delayMs;

            var request = new
            {
                operation = "GetAllInfo",
                parameters
            };
            return JsonSerializer.Serialize(request);
        }

        public static string BuildDemoLoanTransactionRequest(int copyId, int readerId, string clientName, bool failAfterInsert)
        {
            return BuildDemoLoanRequest("DemoLoanTransaction", copyId, readerId, clientName, failAfterInsert);
        }

        public static string BuildDemoLoanWithoutTransactionRequest(int copyId, int readerId, string clientName, bool failAfterInsert)
        {
            return BuildDemoLoanRequest("DemoLoanWithoutTransaction", copyId, readerId, clientName, failAfterInsert);
        }

        private static string BuildDemoLoanRequest(string operation, int copyId, int readerId, string clientName, bool failAfterInsert)
        {
            var request = new
            {
                operation,
                parameters = new Dictionary<string, object>
                {
                    { "copyId", copyId },
                    { "readerId", readerId },
                    { "clientName", clientName },
                    { "failAfterInsert", failAfterInsert }
                }
            };

            return JsonSerializer.Serialize(request);
        }
    }
}