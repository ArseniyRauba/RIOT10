namespace DistributedSystem.Server
{
    public class Book
    {
        public int Id { get; set; }
        public string Title { get; set; }
        public string Author { get; set; }
    }

    public class Copy
    {
        public int Id { get; set; }
        public int BookId { get; set; }
        public bool IsAvailable { get; set; } = true;
        public string Status { get; set; } = "Available";
    }

    public class Reader
    {
        public int Id { get; set; }
        public string Name { get; set; }
    }

    public class Loan
    {
        public int Id { get; set; }
        public int CopyId { get; set; }
        public int ReaderId { get; set; }
        public DateTime BorrowDate { get; set; }
        public DateTime? ReturnDate { get; set; }
    }

    public class BookReservation
    {
        public int Id { get; set; }
        public int CopyId { get; set; }
        public int ReaderId { get; set; }
        public DateTime ReservedAt { get; set; }
    }

    public class Fine
    {
        public int Id { get; set; }
        public int LoanId { get; set; }
        public decimal Amount { get; set; }
        public string Reason { get; set; }
    }
}