using System.Collections.Concurrent;

namespace DistributedSystem.Server
{
    public sealed record LibraryEvent
    {
        private static readonly HashSet<string> KnownTypes = new(StringComparer.Ordinal)
        {
            "BookBorrowed",
            "BookReturned",
            "BookReserved"
        };

        private LibraryEvent(
            string eventType,
            int entityId,
            DateTime createdAt,
            string clientId,
            IReadOnlyDictionary<string, string> data)
        {
            EventType = eventType;
            EntityId = entityId;
            CreatedAt = createdAt;
            ClientId = clientId;
            Data = data;
        }

        public string EventType { get; }
        public int EntityId { get; }
        public DateTime CreatedAt { get; }
        public string ClientId { get; }
        public IReadOnlyDictionary<string, string> Data { get; }

        public static LibraryEvent Create(
            string eventType,
            int entityId,
            string clientId,
            IReadOnlyDictionary<string, string>? data = null)
        {
            if (!KnownTypes.Contains(eventType))
                throw new ArgumentException($"Неизвестный тип события: {eventType}", nameof(eventType));
            if (entityId <= 0)
                throw new ArgumentOutOfRangeException(nameof(entityId), "Идентификатор сущности должен быть положительным.");
            if (string.IsNullOrWhiteSpace(clientId))
                throw new ArgumentException("Не указан идентификатор клиента.", nameof(clientId));

            return new LibraryEvent(
                eventType,
                entityId,
                DateTime.UtcNow,
                clientId,
                data == null
                    ? new Dictionary<string, string>()
                    : new Dictionary<string, string>(data));
        }
    }

    public interface ILibraryEventSubscriber
    {
        string Name { get; }
        IReadOnlyCollection<string> EventTypes { get; }
        bool IsAvailable { get; set; }
        Task HandleEventAsync(LibraryEvent libraryEvent);
    }

    public abstract class LibraryEventSubscriber : ILibraryEventSubscriber
    {
        private readonly int _delayMilliseconds;

        protected LibraryEventSubscriber(string name, IEnumerable<string> eventTypes, int delayMilliseconds = 0)
        {
            Name = name;
            EventTypes = eventTypes.Distinct(StringComparer.Ordinal).ToArray();
            _delayMilliseconds = Math.Max(0, delayMilliseconds);
        }

        public string Name { get; }
        public IReadOnlyCollection<string> EventTypes { get; }
        public bool IsAvailable { get; set; } = true;

        public async Task HandleEventAsync(LibraryEvent libraryEvent)
        {
            if (!IsAvailable)
                throw new InvalidOperationException($"{Name} недоступен.");

            if (_delayMilliseconds > 0)
                await Task.Delay(_delayMilliseconds);

            await ProcessEventAsync(libraryEvent);
        }

        protected abstract Task ProcessEventAsync(LibraryEvent libraryEvent);
    }

    public sealed class LoggerSubscriber : LibraryEventSubscriber
    {
        public LoggerSubscriber(int delayMilliseconds = 0)
            : base("Logger", new[] { "BookBorrowed", "BookReturned", "BookReserved" }, delayMilliseconds)
        {
        }

        protected override Task ProcessEventAsync(LibraryEvent libraryEvent)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Logger → {libraryEvent.EventType} для сущности {libraryEvent.EntityId}");
            return Task.CompletedTask;
        }
    }

    public sealed class BookServiceSubscriber : LibraryEventSubscriber
    {
        public BookServiceSubscriber(int delayMilliseconds = 0)
            : base("BookService", new[] { "BookBorrowed", "BookReturned", "BookReserved" }, delayMilliseconds)
        {
        }

        protected override Task ProcessEventAsync(LibraryEvent libraryEvent)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] BookService обработал {libraryEvent.EventType} для сущности {libraryEvent.EntityId}");
            return Task.CompletedTask;
        }
    }

    public sealed class NotificationServiceSubscriber : LibraryEventSubscriber
    {
        public NotificationServiceSubscriber(int delayMilliseconds = 0)
            : base("NotificationService", new[] { "BookBorrowed", "BookReturned" }, delayMilliseconds)
        {
        }

        protected override Task ProcessEventAsync(LibraryEvent libraryEvent)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] NotificationService: {libraryEvent.EventType}, клиент {libraryEvent.ClientId}");
            return Task.CompletedTask;
        }
    }

    public sealed class AnalyticsServiceSubscriber : LibraryEventSubscriber
    {
        private readonly ConcurrentDictionary<string, int> _eventCounts = new(StringComparer.Ordinal);

        public AnalyticsServiceSubscriber()
            : base("AnalyticsService", new[] { "BookBorrowed", "BookReturned", "BookReserved" })
        {
        }

        public IReadOnlyDictionary<string, int> GetStatistics() =>
            new Dictionary<string, int>(_eventCounts);

        protected override Task ProcessEventAsync(LibraryEvent libraryEvent)
        {
            _eventCounts.AddOrUpdate(libraryEvent.EventType, 1, (_, count) => count + 1);
            return Task.CompletedTask;
        }
    }

    public sealed record BrokerPublishResult(string BrokerName, int SubscriberCount, int DeliveredCount, int PendingCount);

    public sealed class EventBroker
    {
        private const int MaximumAttempts = 3;
        private readonly object _subscriberLock = new();
        private readonly Dictionary<string, List<ILibraryEventSubscriber>> _subscribers = new(StringComparer.Ordinal);
        private readonly ConcurrentQueue<PendingDelivery> _pendingDeliveries = new();

        public EventBroker(string name)
        {
            Name = name;
        }

        public string Name { get; }
        public bool IsAvailable { get; set; } = true;
        public int PendingCount => _pendingDeliveries.Count;

        public void RegisterSubscriber(ILibraryEventSubscriber subscriber)
        {
            ArgumentNullException.ThrowIfNull(subscriber);
            if (string.IsNullOrWhiteSpace(subscriber.Name))
                throw new ArgumentException("У подписчика должно быть имя.", nameof(subscriber));
            if (subscriber.EventTypes.Count == 0)
                throw new ArgumentException("Подписчик должен быть зарегистрирован хотя бы на один тип события.", nameof(subscriber));

            lock (_subscriberLock)
            {
                foreach (var eventType in subscriber.EventTypes)
                {
                    if (eventType is not ("BookBorrowed" or "BookReturned" or "BookReserved"))
                        throw new ArgumentException($"Неизвестный тип события подписчика: {eventType}", nameof(subscriber));

                    if (!_subscribers.TryGetValue(eventType, out var subscribers))
                    {
                        subscribers = new List<ILibraryEventSubscriber>();
                        _subscribers.Add(eventType, subscribers);
                    }

                    if (subscribers.All(existing => existing.Name != subscriber.Name))
                        subscribers.Add(subscriber);
                }
            }

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {Name} зарегистрировал {subscriber.Name}: {string.Join(", ", subscriber.EventTypes)}");
        }

        public async Task<BrokerPublishResult> PublishAsync(LibraryEvent libraryEvent)
        {
            ArgumentNullException.ThrowIfNull(libraryEvent);
            if (!IsAvailable)
                throw new InvalidOperationException($"{Name} недоступен.");

            ILibraryEventSubscriber[] subscribers;
            lock (_subscriberLock)
                subscribers = _subscribers.TryGetValue(libraryEvent.EventType, out var registered)
                    ? registered.ToArray()
                    : Array.Empty<ILibraryEventSubscriber>();

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {Name} получил {libraryEvent.EventType} от {libraryEvent.ClientId}");
            if (subscribers.Length == 0)
            {
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {Name} → Нет подписчиков на {libraryEvent.EventType}");
                return new BrokerPublishResult(Name, 0, 0, 0);
            }

            var results = await Task.WhenAll(subscribers.Select(subscriber => DeliverAsync(subscriber, libraryEvent, true)));
            return new BrokerPublishResult(Name, subscribers.Length, results.Count(delivered => delivered), results.Count(delivered => !delivered));
        }

        public async Task<int> RetryPendingAsync()
        {
            if (!IsAvailable)
                throw new InvalidOperationException($"{Name} недоступен.");

            int pendingAtStart = _pendingDeliveries.Count;
            int delivered = 0;
            for (int i = 0; i < pendingAtStart && _pendingDeliveries.TryDequeue(out var pending); i++)
            {
                if (await DeliverAsync(pending.Subscriber, pending.Event, false))
                    delivered++;
                else
                    _pendingDeliveries.Enqueue(pending);
            }

            return delivered;
        }

        public bool SetSubscriberAvailability(string subscriberName, bool isAvailable)
        {
            ILibraryEventSubscriber[] subscribers;
            lock (_subscriberLock)
                subscribers = _subscribers.Values
                    .SelectMany(subscribers => subscribers)
                    .Where(existing => existing.Name.Equals(subscriberName, StringComparison.OrdinalIgnoreCase))
                    .DistinctBy(existing => existing.Name)
                    .ToArray();

            foreach (var subscriber in subscribers)
            {
                subscriber.IsAvailable = isAvailable;
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {Name} → {subscriber.Name}: {(isAvailable ? "AVAILABLE" : "UNAVAILABLE")}");
            }
            return subscribers.Length > 0;
        }

        public object GetStatus()
        {
            lock (_subscriberLock)
            {
                return new
                {
                    name = Name,
                    state = IsAvailable ? "Available" : "Unavailable",
                    pendingDeliveries = PendingCount,
                    subscribers = _subscribers.Values.SelectMany(subscribers => subscribers)
                        .DistinctBy(subscriber => subscriber.Name)
                        .Select(subscriber => new { name = subscriber.Name, available = subscriber.IsAvailable })
                        .ToArray()
                };
            }
        }

        private async Task<bool> DeliverAsync(
            ILibraryEventSubscriber subscriber,
            LibraryEvent libraryEvent,
            bool retainFailure)
        {
            for (int attempt = 1; attempt <= MaximumAttempts; attempt++)
            {
                var startedAt = DateTime.Now;
                Console.WriteLine($"[{startedAt:HH:mm:ss.fff}] {Name} → {subscriber.Name} | {libraryEvent.EventType} | Attempt {attempt}");
                try
                {
                    await subscriber.HandleEventAsync(libraryEvent);
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {subscriber.Name} → SUCCESS | {libraryEvent.EventType} | {(DateTime.Now - startedAt).TotalMilliseconds:F0} ms");
                    return true;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {subscriber.Name} → FAIL | {libraryEvent.EventType} | {ex.Message}");
                }
            }

            if (retainFailure)
            {
                _pendingDeliveries.Enqueue(new PendingDelivery(subscriber, libraryEvent));
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {Name} сохранил {libraryEvent.EventType} для {subscriber.Name} в очереди");
            }

            return false;
        }

        private sealed record PendingDelivery(ILibraryEventSubscriber Subscriber, LibraryEvent Event);
    }

    public sealed record PublicationResult(bool Success, string? BrokerName, int DeliveredCount, int PendingCount, string? Error);

    public sealed class EventPublisher
    {
        private readonly EventBroker[] _brokers;
        private readonly AnalyticsServiceSubscriber? _analyticsService;
        private int _nextBroker;

        public EventPublisher(IEnumerable<EventBroker> brokers, AnalyticsServiceSubscriber? analyticsService = null)
        {
            _brokers = brokers?.ToArray() ?? throw new ArgumentNullException(nameof(brokers));
            if (_brokers.Length == 0)
                throw new ArgumentException("Нужен хотя бы один Broker.", nameof(brokers));
            _analyticsService = analyticsService;
        }

        public async Task<PublicationResult> PublishAsync(LibraryEvent libraryEvent)
        {
            ArgumentNullException.ThrowIfNull(libraryEvent);
            int firstBroker = (int)((uint)(Interlocked.Increment(ref _nextBroker) - 1) % (uint)_brokers.Length);
            var errors = new List<string>();
            var startedAt = DateTime.UtcNow;

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → PUBLISH {libraryEvent.EventType} | Client={libraryEvent.ClientId}");
            for (int i = 0; i < _brokers.Length; i++)
            {
                var broker = _brokers[(firstBroker + i) % _brokers.Length];
                try
                {
                    var result = await broker.PublishAsync(libraryEvent);
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → {broker.Name} | SUCCESS | {(DateTime.UtcNow - startedAt).TotalMilliseconds:F0} ms");
                    return new PublicationResult(true, broker.Name, result.DeliveredCount, result.PendingCount, null);
                }
                catch (Exception ex)
                {
                    errors.Add($"{broker.Name}: {ex.Message}");
                    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → {broker.Name} | FAIL | {ex.Message}");
                }
            }

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → ERROR | {string.Join("; ", errors)}");
            return new PublicationResult(false, null, 0, 0, string.Join("; ", errors));
        }

        public async Task<int> RetryPendingAsync()
        {
            int delivered = 0;
            var availableBrokers = _brokers.Where(broker => broker.IsAvailable).ToArray();
            if (availableBrokers.Length == 0)
                throw new InvalidOperationException("Нет доступных Broker для повторной доставки.");

            foreach (var broker in _brokers.Where(broker => !broker.IsAvailable))
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Publisher → Повторная доставка пропущена: {broker.Name} недоступен.");

            foreach (var broker in availableBrokers)
                delivered += await broker.RetryPendingAsync();
            return delivered;
        }

        public bool SetSubscriberAvailability(string subscriberName, bool isAvailable)
        {
            bool found = false;
            foreach (var broker in _brokers)
                found |= broker.SetSubscriberAvailability(subscriberName, isAvailable);
            return found;
        }

        public bool SetBrokerAvailability(string brokerName, bool isAvailable)
        {
            var broker = _brokers.FirstOrDefault(broker =>
                broker.Name.Equals(brokerName, StringComparison.OrdinalIgnoreCase));
            if (broker == null)
                return false;

            broker.IsAvailable = isAvailable;
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {broker.Name} → {(isAvailable ? "AVAILABLE" : "UNAVAILABLE")}");
            return true;
        }

        public object GetStatus() => new
        {
            brokers = _brokers.Select(broker => broker.GetStatus()).ToArray(),
            analytics = _analyticsService?.GetStatistics()
        };
    }

    public static class LibraryPubSub
    {
        public static EventPublisher CreateDefault(bool demoDelays = false)
        {
            int loggerDelay = demoDelays ? 1000 : 0;
            int bookServiceDelay = demoDelays ? 3000 : 0;
            int notificationDelay = demoDelays ? 2000 : 0;
            var analytics = new AnalyticsServiceSubscriber();
            var subscribers = new ILibraryEventSubscriber[]
            {
                new LoggerSubscriber(loggerDelay),
                new BookServiceSubscriber(bookServiceDelay),
                new NotificationServiceSubscriber(notificationDelay),
                analytics
            };
            var brokers = new[] { new EventBroker("Broker 1"), new EventBroker("Broker 2") };

            foreach (var broker in brokers)
                foreach (var subscriber in subscribers)
                    broker.RegisterSubscriber(subscriber);

            return new EventPublisher(brokers, analytics);
        }
    }
}
