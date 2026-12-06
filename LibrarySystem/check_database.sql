USE [LibrarySystem];
GO

SET NOCOUNT ON;

PRINT N'Состояние всех таблиц базы LibrarySystem';
PRINT N'Authors'; SELECT * FROM dbo.Authors ORDER BY AuthorId;
PRINT N'Books';   SELECT * FROM dbo.Books ORDER BY BookId;
PRINT N'Readers'; SELECT * FROM dbo.Readers ORDER BY ReaderId;
PRINT N'Copies';  SELECT * FROM dbo.Copies ORDER BY CopyId;
PRINT N'Loans';   SELECT * FROM dbo.Loans ORDER BY LoanId;
PRINT N'Fines';   SELECT * FROM dbo.Fines ORDER BY FineId;
GO