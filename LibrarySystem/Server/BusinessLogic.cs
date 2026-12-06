using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using Microsoft.Data.SqlClient;

namespace DistributedSystem.Server
{
    public class BusinessLogic
    {
        private readonly object _libraryLock = new object();
        private readonly SemaphoreSlim _librarySemaphore = new SemaphoreSlim(1, 1);
        private readonly DatabaseCluster _databaseCluster;
        private readonly string _connectionString;
        private readonly object _reservationLock = new();
        private readonly List<BookReservation> _reservations = new();
        private int _nextReservationId;

        public BusinessLogic(string? connectionString = null, string? replicaConnectionString = null)
        {
            _databaseCluster = new DatabaseCluster(connectionString ??
                "Server=localhost,1433;Database=LibrarySystem;Integrated Security=True;Encrypt=False;TrustServerCertificate=True;Connect Timeout=3;",
                replicaConnectionString);
            _connectionString = connectionString ?? "Server=localhost,1433;Database=LibrarySystem;Integrated Security=True;Encrypt=False;TrustServerCertificate=True;";
        }

        private SqlConnection OpenConnection()
        {
            return _databaseCluster.OpenConnection();
        }

        public object GetReplicationStatus() => _databaseCluster.GetStatus();

        public void FailoverToReplica() => _databaseCluster.FailoverToReplica();

        public void ReplicateFromActiveToStandby() => _databaseCluster.ReplicateFromActiveToStandby();

        public void RecoverPrimaryFromReplica() => _databaseCluster.RecoverPrimaryFromReplica();

        public List<Book> SearchBook(string query)
        {
            var books = new List<Book>();
            using var connection = OpenConnection();
            using var command = new SqlCommand(@"
                SELECT b.BookId, b.Title, a.Name AS Author
                FROM dbo.Books AS b
                INNER JOIN dbo.Authors AS a ON a.AuthorId = b.AuthorId
                WHERE b.Title LIKE @Query OR a.Name LIKE @Query
                ORDER BY b.BookId;", connection);

            command.Parameters.Add("@Query", SqlDbType.NVarChar, 200).Value = $"%{query.Trim()}%";

            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                books.Add(new Book
                {
                    Id = reader.GetInt32(0),
                    Title = reader.GetString(1),
                    Author = reader.GetString(2)
                });
            }

            return books;
        }

        public Loan BorrowBook(int copyId, int readerId, string clientName = "Client")
        {
            Log(clientName, "START Reserve");
            lock (_libraryLock)
            {
                Log(clientName, "LOCK");
                try
                {
                    using var connection = OpenConnection();
                    using var command = new SqlCommand("dbo.usp_BorrowBook", connection)
                    {
                        CommandType = CommandType.StoredProcedure
                    };

                    command.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
                    command.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;
                    command.Parameters.Add("@ClientName", SqlDbType.NVarChar, 100).Value = clientName;
                    command.ExecuteNonQuery();

                    using var selectCommand = new SqlCommand(@"
                        SELECT TOP 1 LoanId, CopyId, ReaderId, BorrowDate, ReturnDate
                        FROM dbo.Loans
                        WHERE CopyId = @CopyId AND ReaderId = @ReaderId
                        ORDER BY LoanId DESC;", connection);

                    selectCommand.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
                    selectCommand.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;

                    using var reader = selectCommand.ExecuteReader();
                    if (!reader.Read())
                        throw new Exception("Выдача не создана");

                    var loan = new Loan
                    {
                        Id = reader.GetInt32(0),
                        CopyId = reader.GetInt32(1),
                        ReaderId = reader.GetInt32(2),
                        BorrowDate = reader.GetDateTime(3),
                        ReturnDate = reader.IsDBNull(4) ? null : reader.GetDateTime(4)
                    };

                    Log(clientName, "SUCCESS");
                    return loan;
                }
                catch
                {
                    Log(clientName, "FAIL");
                    throw;
                }
                finally
                {
                    Log(clientName, "UNLOCK");
                }
            }
        }

        public Loan BorrowBookWithoutSynchronization(int copyId, int readerId, string clientName)
        {
            Log(clientName, "START Reserve without synchronization");
            Log(clientName, "NO LOCK ENTER");
            try
            {
                using var connection = OpenConnection();
                using var transaction = connection.BeginTransaction();

                var checkReader = new SqlCommand("SELECT COUNT(1) FROM dbo.Readers WHERE ReaderId = @ReaderId;", connection, transaction);
                checkReader.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;
                if ((int)checkReader.ExecuteScalar() == 0)
                    throw new Exception("Читатель не найден");

                var updateCopy = new SqlCommand(@"
                    UPDATE dbo.Copies
                    SET IsAvailable = 0, Status = N'Borrowed'
                    WHERE CopyId = @CopyId AND IsAvailable = 1;", connection, transaction);
                updateCopy.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
                if (updateCopy.ExecuteNonQuery() == 0)
                    throw new Exception("Этот экземпляр книги уже выдан");

                var insertLoan = new SqlCommand(@"
                    INSERT INTO dbo.Loans (CopyId, ReaderId, BorrowDate, ReturnDate, ClientName)
                    OUTPUT INSERTED.LoanId
                    VALUES (@CopyId, @ReaderId, SYSUTCDATETIME(), NULL, @ClientName);", connection, transaction);
                insertLoan.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
                insertLoan.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;
                insertLoan.Parameters.Add("@ClientName", SqlDbType.NVarChar, 100).Value = clientName;

                var loanId = (int)insertLoan.ExecuteScalar();
                transaction.Commit();

                Log(clientName, "SUCCESS");
                return new Loan
                {
                    Id = loanId,
                    CopyId = copyId,
                    ReaderId = readerId,
                    BorrowDate = DateTime.Now,
                    ReturnDate = null
                };
            }
            catch
            {
                Log(clientName, "FAIL");
                throw;
            }
            finally
            {
                Log(clientName, "NO LOCK EXIT");
            }
        }

        public async Task<Loan> BorrowBookSemaphoreAsync(int copyId, int readerId, string clientName = "Client")
        {
            Log(clientName, "START Reserve with SemaphoreSlim");
            Log(clientName, "SEMAPHORE WAIT");
            await _librarySemaphore.WaitAsync();
            Log(clientName, "SEMAPHORE LOCK");
            try
            {
                return BorrowBook(copyId, readerId, clientName);
            }
            catch
            {
                Log(clientName, "SEMAPHORE FAIL");
                throw;
            }
            finally
            {
                Log(clientName, "SEMAPHORE UNLOCK");
                _librarySemaphore.Release();
            }
        }

        public int DemoLoanWithoutTransaction(int copyId, int readerId, string clientName, bool failAfterInsert)
        {
            using var connection = OpenConnection();
            var loanId = InsertDemoLoan(connection, null, copyId, readerId, clientName);

            if (failAfterInsert)
                throw new InvalidOperationException("Искусственная ошибка между операциями составной операции.");

            InsertDemoFine(connection, null, loanId);
            return loanId;
        }

        public int DemoLoanTransaction(int copyId, int readerId, string clientName, bool failAfterInsert)
        {
            using var connection = OpenConnection();
            using var transaction = connection.BeginTransaction();

            try
            {
                var loanId = InsertDemoLoan(connection, transaction, copyId, readerId, clientName);

                if (failAfterInsert)
                    throw new InvalidOperationException("Искусственная ошибка между операциями составной операции.");

                InsertDemoFine(connection, transaction, loanId);
                transaction.Commit();
                return loanId;
            }
            catch
            {
                if (transaction.Connection != null)
                    transaction.Rollback();
                throw;
            }
        }

        private static int InsertDemoLoan(SqlConnection connection, SqlTransaction? transaction, int copyId, int readerId, string clientName)
        {
            using var command = new SqlCommand(@"
                INSERT INTO dbo.Loans (CopyId, ReaderId, BorrowDate, ReturnDate, ClientName)
                OUTPUT INSERTED.LoanId
                VALUES (@CopyId, @ReaderId, SYSUTCDATETIME(), NULL, @ClientName);", connection, transaction);
            command.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
            command.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;
            command.Parameters.Add("@ClientName", SqlDbType.NVarChar, 100).Value = clientName;
            return (int)command.ExecuteScalar();
        }

        private static void InsertDemoFine(SqlConnection connection, SqlTransaction? transaction, int loanId)
        {
            using var command = new SqlCommand(@"
                INSERT INTO dbo.Fines (LoanId, Amount, Reason)
                VALUES (@LoanId, 0.00, N'Demo transaction');", connection, transaction);
            command.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;
            command.ExecuteNonQuery();
        }

        private static void Log(string clientName, string message)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {clientName} -> {message}");
        }

        public Loan ReturnBook(int loanId)
        {
            using var connection = OpenConnection();
            using var command = new SqlCommand("dbo.usp_ReturnBook", connection)
            {
                CommandType = CommandType.StoredProcedure
            };
            command.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;
            command.ExecuteNonQuery();

            using var selectCommand = new SqlCommand(@"
                SELECT LoanId, CopyId, ReaderId, BorrowDate, ReturnDate
                FROM dbo.Loans
                WHERE LoanId = @LoanId;", connection);
            selectCommand.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;

            using var reader = selectCommand.ExecuteReader();
            if (!reader.Read())
                throw new Exception("Выдача не найдена");

            return new Loan
            {
                Id = reader.GetInt32(0),
                CopyId = reader.GetInt32(1),
                ReaderId = reader.GetInt32(2),
                BorrowDate = reader.GetDateTime(3),
                ReturnDate = reader.IsDBNull(4) ? null : reader.GetDateTime(4)
            };
        }

        public BookReservation ReserveBook(int copyId, int readerId)
        {
            using var connection = OpenConnection();
            using var command = new SqlCommand(@"
                SELECT
                    (SELECT COUNT(1) FROM dbo.Copies WHERE CopyId = @CopyId),
                    (SELECT COUNT(1) FROM dbo.Readers WHERE ReaderId = @ReaderId);", connection);
            command.Parameters.Add("@CopyId", SqlDbType.Int).Value = copyId;
            command.Parameters.Add("@ReaderId", SqlDbType.Int).Value = readerId;

            using var reader = command.ExecuteReader();
            if (!reader.Read() || reader.GetInt32(0) == 0)
                throw new InvalidOperationException("Экземпляр книги не найден.");
            if (reader.GetInt32(1) == 0)
                throw new InvalidOperationException("Читатель не найден.");

            var reservation = new BookReservation
            {
                Id = Interlocked.Increment(ref _nextReservationId),
                CopyId = copyId,
                ReaderId = readerId,
                ReservedAt = DateTime.UtcNow
            };

            lock (_reservationLock)
                _reservations.Add(reservation);
            return reservation;
        }

        private List<BookReservation> GetReservations()
        {
            lock (_reservationLock)
                return _reservations.ToList();
        }

        public Fine CalculateFine(int loanId)
        {
            using var connection = OpenConnection();
            using var existingFineCommand = new SqlCommand(@"
                SELECT TOP 1 FineId, LoanId, Amount, Reason
                FROM dbo.Fines
                WHERE LoanId = @LoanId;", connection);
            existingFineCommand.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;

            using var existingReader = existingFineCommand.ExecuteReader();
            if (existingReader.Read())
            {
                return new Fine
                {
                    Id = existingReader.GetInt32(0),
                    LoanId = existingReader.GetInt32(1),
                    Amount = existingReader.GetDecimal(2),
                    Reason = existingReader.GetString(3)
                };
            }

            using var loanCommand = new SqlCommand(@"
                SELECT TOP 1 LoanId, CopyId, ReaderId, BorrowDate, ReturnDate
                FROM dbo.Loans
                WHERE LoanId = @LoanId;", connection);
            loanCommand.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;

            using var loanReader = loanCommand.ExecuteReader();
            if (!loanReader.Read())
                throw new Exception("Выдача не найдена");

            var borrowDate = loanReader.GetDateTime(3);
            var returnDate = loanReader.IsDBNull(4) ? DateTime.Now : loanReader.GetDateTime(4);
            var days = (returnDate - borrowDate).Days;

            if (days <= 14)
                return new Fine { Id = 0, LoanId = loanId, Amount = 0m, Reason = "Штраф не начислен" };

            var fine = new Fine
            {
                LoanId = loanId,
                Amount = (decimal)((days - 14) * 10),
                Reason = $"Просрочка возврата: {days - 14} дней"
            };

            using var insertCommand = new SqlCommand(@"
                INSERT INTO dbo.Fines (LoanId, Amount, Reason)
                OUTPUT INSERTED.FineId
                VALUES (@LoanId, @Amount, @Reason);", connection);
            insertCommand.Parameters.Add("@LoanId", SqlDbType.Int).Value = loanId;
            insertCommand.Parameters.Add("@Amount", SqlDbType.Decimal, 10).Value = fine.Amount;
            insertCommand.Parameters.Add("@Reason", SqlDbType.NVarChar, 300).Value = fine.Reason;
            fine.Id = (int)insertCommand.ExecuteScalar();

            return fine;
        }

        public object GetAllInfo()
        {
            var books = new List<Book>();
            var copies = new List<Copy>();
            var readers = new List<Reader>();
            var loans = new List<Loan>();
            var fines = new List<Fine>();

            using var connection = OpenConnection();

            using (var command = new SqlCommand(@"
                SELECT b.BookId, b.Title, a.Name AS Author
                FROM dbo.Books AS b
                INNER JOIN dbo.Authors AS a ON a.AuthorId = b.AuthorId
                ORDER BY b.BookId;", connection))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    books.Add(new Book
                    {
                        Id = reader.GetInt32(0),
                        Title = reader.GetString(1),
                        Author = reader.GetString(2)
                    });
                }
            }

            using (var command = new SqlCommand(@"
                SELECT CopyId, BookId, IsAvailable, Status
                FROM dbo.Copies
                ORDER BY CopyId;", connection))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    copies.Add(new Copy
                    {
                        Id = reader.GetInt32(0),
                        BookId = reader.GetInt32(1),
                        IsAvailable = reader.GetBoolean(2),
                        Status = reader.GetString(3)
                    });
                }
            }

            using (var command = new SqlCommand(@"
                SELECT ReaderId, Name
                FROM dbo.Readers
                ORDER BY ReaderId;", connection))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    readers.Add(new Reader
                    {
                        Id = reader.GetInt32(0),
                        Name = reader.GetString(1)
                    });
                }
            }

            using (var command = new SqlCommand(@"
                SELECT LoanId, CopyId, ReaderId, BorrowDate, ReturnDate
                FROM dbo.Loans
                ORDER BY LoanId;", connection))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    loans.Add(new Loan
                    {
                        Id = reader.GetInt32(0),
                        CopyId = reader.GetInt32(1),
                        ReaderId = reader.GetInt32(2),
                        BorrowDate = reader.GetDateTime(3),
                        ReturnDate = reader.IsDBNull(4) ? null : reader.GetDateTime(4)
                    });
                }
            }

            using (var command = new SqlCommand(@"
                SELECT FineId, LoanId, Amount, Reason
                FROM dbo.Fines
                ORDER BY FineId;", connection))
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    fines.Add(new Fine
                    {
                        Id = reader.GetInt32(0),
                        LoanId = reader.GetInt32(1),
                        Amount = reader.GetDecimal(2),
                        Reason = reader.GetString(3)
                    });
                }
            }

            return new { books, copies, readers, loans, fines, reservations = GetReservations() };
        }

        public object GetBookWithCopies(int bookId)
        {
            using var connection = OpenConnection();
            using var command = new SqlCommand(@"
                SELECT b.BookId, b.Title, a.Name AS Author,
                       c.CopyId, c.IsAvailable, c.Status
                FROM dbo.Books AS b
                INNER JOIN dbo.Authors AS a ON a.AuthorId = b.AuthorId
                LEFT JOIN dbo.Copies AS c ON c.BookId = b.BookId
                WHERE b.BookId = @BookId
                ORDER BY c.CopyId;", connection);
            command.Parameters.Add("@BookId", SqlDbType.Int).Value = bookId;

            var copies = new List<Copy>();
            Book? book = null;

            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                if (book == null)
                {
                    book = new Book
                    {
                        Id = reader.GetInt32(0),
                        Title = reader.GetString(1),
                        Author = reader.GetString(2)
                    };
                }

                if (!reader.IsDBNull(3))
                {
                    copies.Add(new Copy
                    {
                        Id = reader.GetInt32(3),
                        BookId = bookId,
                        IsAvailable = reader.GetBoolean(4),
                        Status = reader.GetString(5)
                    });
                }
            }

            return book == null ? null : new
            {
                book,
                copies,
                totalCopies = copies.Count,
                availableCopies = copies.Count(c => c.IsAvailable)
            };
        }
    }
}
