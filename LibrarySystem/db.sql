USE [master];
GO

IF DB_ID('LibrarySystem') IS NULL
BEGIN
    CREATE DATABASE [LibrarySystem]
    ON PRIMARY
    (
        NAME = N'LibrarySystem',
        FILENAME = N'/var/opt/mssql/data/LibrarySystem.mdf',
        SIZE = 8192KB,
        FILEGROWTH = 65536KB
    )
    LOG ON
    (
        NAME = N'LibrarySystem_log',
        FILENAME = N'/var/opt/mssql/data/LibrarySystem_log.ldf',
        SIZE = 8192KB,
        FILEGROWTH = 65536KB
    );
END
GO

USE [LibrarySystem];
GO

IF OBJECT_ID(N'dbo.usp_DemoLoanTransaction', N'P') IS NOT NULL
    DROP PROCEDURE dbo.usp_DemoLoanTransaction;
GO

IF OBJECT_ID(N'dbo.Fines', N'U') IS NOT NULL DROP TABLE dbo.Fines;
IF OBJECT_ID(N'dbo.Loans', N'U') IS NOT NULL DROP TABLE dbo.Loans;
IF OBJECT_ID(N'dbo.Copies', N'U') IS NOT NULL DROP TABLE dbo.Copies;
IF OBJECT_ID(N'dbo.Books', N'U') IS NOT NULL DROP TABLE dbo.Books;
IF OBJECT_ID(N'dbo.Readers', N'U') IS NOT NULL DROP TABLE dbo.Readers;
IF OBJECT_ID(N'dbo.Authors', N'U') IS NOT NULL DROP TABLE dbo.Authors;
GO

CREATE TABLE dbo.Authors
(
    AuthorId int IDENTITY(1,1) NOT NULL,
    Name nvarchar(200) NOT NULL,
    CONSTRAINT PK_Authors PRIMARY KEY (AuthorId)
);
GO

CREATE TABLE dbo.Books
(
    BookId int IDENTITY(1,1) NOT NULL,
    AuthorId int NOT NULL,
    Title nvarchar(300) NOT NULL,
    PublicationYear int NULL,
    CONSTRAINT PK_Books PRIMARY KEY (BookId),
    CONSTRAINT FK_Books_Authors FOREIGN KEY (AuthorId) REFERENCES dbo.Authors(AuthorId)
);
GO

CREATE TABLE dbo.Readers
(
    ReaderId int IDENTITY(1,1) NOT NULL,
    Name nvarchar(200) NOT NULL,
    Email nvarchar(254) NULL,
    CONSTRAINT PK_Readers PRIMARY KEY (ReaderId)
);
GO

CREATE TABLE dbo.Copies
(
    CopyId int IDENTITY(1,1) NOT NULL,
    BookId int NOT NULL,
    IsAvailable bit NOT NULL DEFAULT 1,
    Status nvarchar(50) NOT NULL DEFAULT N'Available',
    CONSTRAINT PK_Copies PRIMARY KEY (CopyId),
    CONSTRAINT FK_Copies_Books FOREIGN KEY (BookId) REFERENCES dbo.Books(BookId)
);
GO

CREATE TABLE dbo.Loans
(
    LoanId int IDENTITY(1,1) NOT NULL,
    CopyId int NOT NULL,
    ReaderId int NOT NULL,
    BorrowDate datetime2 NOT NULL,
    ReturnDate datetime2 NULL,
    ClientName nvarchar(100) NOT NULL,
    CONSTRAINT PK_Loans PRIMARY KEY (LoanId),
    CONSTRAINT FK_Loans_Copies FOREIGN KEY (CopyId) REFERENCES dbo.Copies(CopyId),
    CONSTRAINT FK_Loans_Readers FOREIGN KEY (ReaderId) REFERENCES dbo.Readers(ReaderId)
);
GO

CREATE TABLE dbo.Fines
(
    FineId int IDENTITY(1,1) NOT NULL,
    LoanId int NOT NULL,
    Amount decimal(10,2) NOT NULL,
    Reason nvarchar(300) NOT NULL,
    CONSTRAINT PK_Fines PRIMARY KEY (FineId),
    CONSTRAINT FK_Fines_Loans FOREIGN KEY (LoanId) REFERENCES dbo.Loans(LoanId)
);
GO

INSERT INTO dbo.Authors (Name)
VALUES
    (N'Л.Н. Толстой'),
    (N'Ф.М. Достоевский'),
    (N'М.А. Булгаков');
GO

INSERT INTO dbo.Books (AuthorId, Title, PublicationYear)
SELECT a.AuthorId, N'Война и мир', 1922
FROM dbo.Authors AS a
WHERE a.Name = N'Л.Н. Толстой';

INSERT INTO dbo.Books (AuthorId, Title, PublicationYear)
SELECT a.AuthorId, N'Преступление и наказание', 1866
FROM dbo.Authors AS a
WHERE a.Name = N'Ф.М. Достоевский';

INSERT INTO dbo.Books (AuthorId, Title, PublicationYear)
SELECT a.AuthorId, N'Мастер и Маргарита', 1954
FROM dbo.Authors AS a
WHERE a.Name = N'М.А. Булгаков';
GO

INSERT INTO dbo.Readers (Name, Email)
VALUES
    (N'Иванов И.И.', N'ivanov@example.com'),
    (N'Петров П.П.', N'petrov@example.com'),
    (N'Сидорова А.А.', N'sidorova@example.com');
GO

INSERT INTO dbo.Copies (BookId, IsAvailable, Status)
SELECT b.BookId, 1, N'Available'
FROM dbo.Books AS b
CROSS JOIN (VALUES (1), (2), (3)) AS c(n)
WHERE b.Title = N'Война и мир';

INSERT INTO dbo.Copies (BookId, IsAvailable, Status)
SELECT b.BookId, 1, N'Available'
FROM dbo.Books AS b
CROSS JOIN (VALUES (1), (2)) AS c(n)
WHERE b.Title = N'Преступление и наказание';

INSERT INTO dbo.Copies (BookId, IsAvailable, Status)
SELECT b.BookId, 1, N'Available'
FROM dbo.Books AS b
CROSS JOIN (VALUES (1), (2), (3), (4)) AS c(n)
WHERE b.Title = N'Мастер и Маргарита';
GO

CREATE PROCEDURE dbo.usp_BorrowBook
    @CopyId int,
    @ReaderId int,
    @ClientName nvarchar(100)
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        IF NOT EXISTS (SELECT 1 FROM dbo.Readers WHERE ReaderId = @ReaderId)
            THROW 50001, N'Читатель не найден', 1;

        UPDATE dbo.Copies
        SET IsAvailable = 0,
            Status = N'Borrowed'
        WHERE CopyId = @CopyId
          AND IsAvailable = 1;

        IF @@ROWCOUNT = 0
            THROW 50002, N'Экземпляр книги уже выдан или не найден', 1;

        INSERT INTO dbo.Loans (CopyId, ReaderId, BorrowDate, ReturnDate, ClientName)
        VALUES (@CopyId, @ReaderId, SYSUTCDATETIME(), NULL, @ClientName);

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0
            ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;
GO

CREATE PROCEDURE dbo.usp_ReturnBook
    @LoanId int
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        UPDATE dbo.Loans
        SET ReturnDate = SYSUTCDATETIME()
        WHERE LoanId = @LoanId
          AND ReturnDate IS NULL;

        IF @@ROWCOUNT = 0
            THROW 50004, N'Выдача не найдена или уже возвращена', 1;

        UPDATE dbo.Copies
        SET IsAvailable = 1,
            Status = N'Available'
        FROM dbo.Loans AS l
        WHERE l.LoanId = @LoanId
          AND l.CopyId = dbo.Copies.CopyId;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0
            ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;
GO

CREATE PROCEDURE dbo.usp_GetAllInfo
AS
BEGIN
    SET NOCOUNT ON;
    SELECT b.BookId, b.Title, b.PublicationYear, a.Name AS Author,
           c.CopyId, c.IsAvailable, c.Status
    FROM dbo.Books AS b
    JOIN dbo.Authors AS a ON a.AuthorId = b.AuthorId
    JOIN dbo.Copies AS c ON c.BookId = b.BookId
    ORDER BY b.BookId, c.CopyId;

    SELECT r.ReaderId, r.Name, l.LoanId, l.CopyId,
           l.BorrowDate, l.ReturnDate, l.ClientName
    FROM dbo.Readers AS r
    LEFT JOIN dbo.Loans AS l ON l.ReaderId = r.ReaderId
    ORDER BY l.LoanId;
END;
GO

CREATE INDEX IX_Loans_CopyId ON dbo.Loans(CopyId);
CREATE INDEX IX_Loans_ReaderId ON dbo.Loans(ReaderId);
GO

PRINT N'База LibrarySystem и таблицы созданы.';
GO
