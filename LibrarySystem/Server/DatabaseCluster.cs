using System;
using System.Collections.Generic;
using System.Data;
using Microsoft.Data.SqlClient;

namespace DistributedSystem.Server
{
    public sealed class DatabaseCluster
    {
        private static readonly (string Name, string IdentityColumn)[] ReplicatedTables =
        {
            ("Authors", "AuthorId"),
            ("Books", "BookId"),
            ("Readers", "ReaderId"),
            ("Copies", "CopyId"),
            ("Loans", "LoanId"),
            ("Fines", "FineId")
        };

        private readonly object _stateLock = new();
        private readonly string _primaryConnectionString;
        private readonly string? _replicaConnectionString;
        private string _activeRole = "Primary";
        private DateTime? _lastSynchronization;
        private string? _lastError;

        public DatabaseCluster(string primaryConnectionString, string? replicaConnectionString)
        {
            _primaryConnectionString = primaryConnectionString;
            _replicaConnectionString = string.IsNullOrWhiteSpace(replicaConnectionString)
                ? null
                : replicaConnectionString;
        }

        public SqlConnection OpenConnection()
        {
            string activeRole;
            lock (_stateLock)
                activeRole = _activeRole;

            var connectionString = GetConnectionString(activeRole);
            var connection = new SqlConnection(connectionString);
            try
            {
                connection.Open();
                return connection;
            }
            catch (SqlException) when (activeRole == "Primary" && _replicaConnectionString != null)
            {
                connection.Dispose();
                var replicaConnection = new SqlConnection(_replicaConnectionString);
                try
                {
                    replicaConnection.Open();
                    lock (_stateLock)
                    {
                        _activeRole = "Replica";
                        _lastError = "Primary недоступен; сервер автоматически переключился на Replica.";
                    }

                    Console.WriteLine("[REPLICATION] Primary недоступен; активна Replica.");
                    return replicaConnection;
                }
                catch
                {
                    replicaConnection.Dispose();
                    throw;
                }
            }
        }

        public object GetStatus()
        {
            var primaryOnline = IsOnline(_primaryConnectionString);
            var replicaOnline = _replicaConnectionString != null && IsOnline(_replicaConnectionString);

            lock (_stateLock)
            {
                return new
                {
                    primary = new { state = primaryOnline ? "Online" : "Unavailable" },
                    replica = new { state = _replicaConnectionString == null ? "NotConfigured" : replicaOnline ? "Online" : "Unavailable" },
                    activeRole = _activeRole,
                    lastSynchronization = _lastSynchronization,
                    lastError = _lastError
                };
            }
        }

        public void FailoverToReplica()
        {
            if (_replicaConnectionString == null)
                throw new InvalidOperationException("Строка подключения к Replica не настроена.");

            using var connection = new SqlConnection(_replicaConnectionString);
            connection.Open();

            lock (_stateLock)
                _activeRole = "Replica";

            Console.WriteLine("[REPLICATION] Выполнено ручное переключение на Replica.");
        }

        public void ReplicateFromActiveToStandby()
        {
            string activeRole;
            lock (_stateLock)
                activeRole = _activeRole;

            if (_replicaConnectionString == null)
                throw new InvalidOperationException("Строка подключения к Replica не настроена.");

            var sourceConnectionString = GetConnectionString(activeRole);
            var targetConnectionString = GetConnectionString(activeRole == "Primary" ? "Replica" : "Primary");
            CopyLibraryData(sourceConnectionString, targetConnectionString);
        }

        public void RecoverPrimaryFromReplica()
        {
            if (_replicaConnectionString == null)
                throw new InvalidOperationException("Строка подключения к Replica не настроена.");

            lock (_stateLock)
            {
                if (_activeRole != "Replica")
                    throw new InvalidOperationException("Primary уже является активным экземпляром.");
            }

            CopyLibraryData(_replicaConnectionString, _primaryConnectionString);

            lock (_stateLock)
            {
                _activeRole = "Primary";
                _lastError = null;
            }

            Console.WriteLine("[REPLICATION] Primary восстановлен и синхронизирован с Replica.");
        }

        private string GetConnectionString(string role)
        {
            if (role == "Replica")
                return _replicaConnectionString
                    ?? throw new InvalidOperationException("Строка подключения к Replica не настроена.");

            return _primaryConnectionString;
        }

        private static bool IsOnline(string connectionString)
        {
            try
            {
                using var connection = new SqlConnection(connectionString);
                connection.Open();
                return true;
            }
            catch (SqlException)
            {
                return false;
            }
        }

        private void CopyLibraryData(string sourceConnectionString, string targetConnectionString)
        {
            var snapshots = new Dictionary<string, DataTable>();
            using (var source = new SqlConnection(sourceConnectionString))
            {
                source.Open();
                foreach (var (table, identityColumn) in ReplicatedTables)
                {
                    using var command = new SqlCommand($"SELECT * FROM dbo.[{table}] ORDER BY [{identityColumn}];", source);
                    using var adapter = new SqlDataAdapter(command);
                    var snapshot = new DataTable(table);
                    adapter.Fill(snapshot);
                    snapshots.Add(table, snapshot);
                }
            }

            using var target = new SqlConnection(targetConnectionString);
            target.Open();
            using var transaction = target.BeginTransaction();
            try
            {
                foreach (var table in new[] { "Fines", "Loans", "Copies", "Books", "Authors", "Readers" })
                {
                    using var command = new SqlCommand($"DELETE FROM dbo.[{table}];", target, transaction);
                    command.ExecuteNonQuery();
                }

                foreach (var (table, identityColumn) in ReplicatedTables)
                {
                    var snapshot = snapshots[table];
                    using var bulkCopy = new SqlBulkCopy(target, SqlBulkCopyOptions.KeepIdentity, transaction)
                    {
                        DestinationTableName = $"dbo.[{table}]"
                    };
                    foreach (DataColumn column in snapshot.Columns)
                        bulkCopy.ColumnMappings.Add(column.ColumnName, column.ColumnName);
                    bulkCopy.WriteToServer(snapshot);

                    var lastIdentity = snapshot.Rows.Count == 0
                        ? 0
                        : Convert.ToInt64(snapshot.Rows[snapshot.Rows.Count - 1][identityColumn]);
                    using var reseedCommand = new SqlCommand(
                        $"DBCC CHECKIDENT (N'dbo.{table}', RESEED, {lastIdentity}) WITH NO_INFOMSGS;",
                        target,
                        transaction);
                    reseedCommand.ExecuteNonQuery();
                }

                transaction.Commit();
                lock (_stateLock)
                {
                    _lastSynchronization = DateTime.UtcNow;
                    _lastError = null;
                }
            }
            catch (Exception ex)
            {
                transaction.Rollback();
                lock (_stateLock)
                    _lastError = ex.Message;
                throw;
            }
        }
    }
}
