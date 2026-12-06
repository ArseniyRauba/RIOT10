using System.Collections.Concurrent;
using System.Text.Json;
using DistributedSystem.Server;
using Xunit;

namespace PubSub.Tests;

public class PubSubTests
{
    [Fact]
    public void Event_requires_a_known_type_and_valid_entity()
    {
        Assert.Throws<ArgumentException>(() => LibraryEvent.Create("Unknown", 1, "Client 1"));
        Assert.Throws<ArgumentOutOfRangeException>(() => LibraryEvent.Create("BookBorrowed", 0, "Client 1"));

        var libraryEvent = LibraryEvent.Create("BookBorrowed", 12, "Client 1");
        Assert.Equal("BookBorrowed", libraryEvent.EventType);
        Assert.Equal(12, libraryEvent.EntityId);
        Assert.Equal("Client 1", libraryEvent.ClientId);
        Assert.NotEqual(default, libraryEvent.CreatedAt);
    }

    [Fact]
    public async Task Broker_delivers_only_to_subscribers_of_the_event_type()
    {
        var broker = new EventBroker("Broker");
        var subscriber = new RecordingSubscriber("BookService", "BookBorrowed");
        broker.RegisterSubscriber(subscriber);

        await broker.PublishAsync(CreateEvent("BookBorrowed"));
        var result = await broker.PublishAsync(CreateEvent("BookReturned"));

        Assert.Single(subscriber.Events);
        Assert.Equal(0, result.SubscriberCount);
    }

    [Fact]
    public async Task Broker_delivers_one_event_to_multiple_subscribers()
    {
        var broker = new EventBroker("Broker");
        var first = new RecordingSubscriber("First", "BookBorrowed");
        var second = new RecordingSubscriber("Second", "BookBorrowed");
        broker.RegisterSubscriber(first);
        broker.RegisterSubscriber(second);

        var result = await broker.PublishAsync(CreateEvent("BookBorrowed"));

        Assert.Equal(2, result.DeliveredCount);
        Assert.Single(first.Events);
        Assert.Single(second.Events);
    }

    [Fact]
    public async Task Broker_retries_failed_delivery_and_keeps_unavailable_subscriber_in_queue()
    {
        var broker = new EventBroker("Broker");
        var subscriber = new RecordingSubscriber("BookService", "BookBorrowed")
        {
            IsAvailable = false
        };
        broker.RegisterSubscriber(subscriber);

        var publishResult = await broker.PublishAsync(CreateEvent("BookBorrowed"));
        Assert.Equal(1, publishResult.PendingCount);
        Assert.Equal(1, broker.PendingCount);

        subscriber.IsAvailable = true;
        var delivered = await broker.RetryPendingAsync();

        Assert.Equal(1, delivered);
        Assert.Equal(0, broker.PendingCount);
        Assert.Single(subscriber.Events);
    }

    [Fact]
    public async Task Broker_continues_delivery_when_one_subscriber_is_unavailable()
    {
        var broker = new EventBroker("Broker");
        var unavailable = new RecordingSubscriber("Unavailable", "BookBorrowed")
        {
            IsAvailable = false
        };
        var available = new RecordingSubscriber("Available", "BookBorrowed");
        broker.RegisterSubscriber(unavailable);
        broker.RegisterSubscriber(available);

        var result = await broker.PublishAsync(CreateEvent("BookBorrowed"));

        Assert.Equal(1, result.DeliveredCount);
        Assert.Equal(1, result.PendingCount);
        Assert.Single(available.Events);
        Assert.Empty(unavailable.Events);
    }

    [Fact]
    public async Task Broker_retries_transient_failures_up_to_success()
    {
        var broker = new EventBroker("Broker");
        var subscriber = new RecordingSubscriber("BookService", "BookBorrowed")
        {
            FailuresRemaining = 2
        };
        broker.RegisterSubscriber(subscriber);

        var result = await broker.PublishAsync(CreateEvent("BookBorrowed"));

        Assert.Equal(3, subscriber.Attempts);
        Assert.Single(subscriber.Events);
        Assert.Equal(0, result.PendingCount);
    }

    [Fact]
    public async Task Publisher_fails_over_to_an_available_broker()
    {
        var primary = new EventBroker("Broker 1") { IsAvailable = false };
        var secondary = new EventBroker("Broker 2");
        var subscriber = new RecordingSubscriber("Logger", "BookBorrowed");
        secondary.RegisterSubscriber(subscriber);
        var publisher = new EventPublisher(new[] { primary, secondary });

        var result = await publisher.PublishAsync(CreateEvent("BookBorrowed"));

        Assert.True(result.Success);
        Assert.Equal("Broker 2", result.BrokerName);
        Assert.Single(subscriber.Events);
    }

    [Fact]
    public async Task Publisher_reports_error_when_all_brokers_are_unavailable()
    {
        var publisher = new EventPublisher(new[]
        {
            new EventBroker("Broker 1") { IsAvailable = false },
            new EventBroker("Broker 2") { IsAvailable = false }
        });

        var result = await publisher.PublishAsync(CreateEvent("BookBorrowed"));

        Assert.False(result.Success);
        Assert.Null(result.BrokerName);
        Assert.Contains("недоступен", result.Error);
    }

    [Fact]
    public async Task Request_handler_reports_unavailable_brokers_without_crashing()
    {
        var publisher = new EventPublisher(new[] { new EventBroker("Broker") });
        var handler = new RequestHandler(new BusinessLogic(), publisher);

        var unavailableResponse = await handler.HandleRequestAsync(
            """{"operation":"SetBrokerAvailability","parameters":{"brokerName":"Broker","available":false}}""");
        var retryResponse = await handler.HandleRequestAsync(
            """{"operation":"RetryPendingEvents","parameters":{}}""");

        using var unavailable = JsonDocument.Parse(unavailableResponse);
        using var retry = JsonDocument.Parse(retryResponse);
        Assert.True(unavailable.RootElement.GetProperty("success").GetBoolean());
        Assert.False(retry.RootElement.GetProperty("success").GetBoolean());
        Assert.Contains("Нет доступных Broker", retry.RootElement.GetProperty("message").GetString());
    }

    [Fact]
    public async Task New_subscriber_and_analytics_receive_events_without_changing_publisher()
    {
        var broker = new EventBroker("Broker");
        var analytics = new AnalyticsServiceSubscriber();
        broker.RegisterSubscriber(analytics);
        var publisher = new EventPublisher(new[] { broker });

        var newSubscriber = new RecordingSubscriber("NewSubscriber", "BookBorrowed", "BookReserved");
        broker.RegisterSubscriber(newSubscriber);
        await publisher.PublishAsync(CreateEvent("BookBorrowed"));
        await publisher.PublishAsync(CreateEvent("BookReturned"));
        await publisher.PublishAsync(CreateEvent("BookReserved"));

        Assert.Equal(2, newSubscriber.Events.Count);
        Assert.Equal(1, analytics.GetStatistics()["BookBorrowed"]);
        Assert.Equal(1, analytics.GetStatistics()["BookReturned"]);
        Assert.Equal(1, analytics.GetStatistics()["BookReserved"]);
    }

    [Fact]
    public async Task Publisher_routes_concurrent_events_from_different_clients()
    {
        var broker = new EventBroker("Broker");
        var subscriber = new RecordingSubscriber("Logger", "BookBorrowed");
        broker.RegisterSubscriber(subscriber);
        var publisher = new EventPublisher(new[] { broker });

        await Task.WhenAll(Enumerable.Range(1, 10)
            .Select(clientId => publisher.PublishAsync(CreateEvent("BookBorrowed", $"Client {clientId}"))));

        Assert.Equal(10, subscriber.Events.Count);
        Assert.Equal(10, subscriber.Events.Select(libraryEvent => libraryEvent.ClientId).Distinct().Count());
    }

    private static LibraryEvent CreateEvent(string eventType, string clientId = "Client 1") =>
        LibraryEvent.Create(eventType, 12, clientId);

    private sealed class RecordingSubscriber : ILibraryEventSubscriber
    {
        private int _failuresRemaining;
        private int _attempts;

        public RecordingSubscriber(string name, params string[] eventTypes)
        {
            Name = name;
            EventTypes = eventTypes;
        }

        public string Name { get; }
        public IReadOnlyCollection<string> EventTypes { get; }
        public bool IsAvailable { get; set; } = true;
        public ConcurrentBag<LibraryEvent> Events { get; } = new();
        public int Attempts => Volatile.Read(ref _attempts);

        public int FailuresRemaining
        {
            get => _failuresRemaining;
            set => _failuresRemaining = value;
        }

        public Task HandleEventAsync(LibraryEvent libraryEvent)
        {
            Interlocked.Increment(ref _attempts);
            if (!IsAvailable)
                throw new InvalidOperationException("Недоступен.");

            if (Interlocked.Decrement(ref _failuresRemaining) >= 0)
                throw new InvalidOperationException("Временная ошибка.");

            Events.Add(libraryEvent);
            return Task.CompletedTask;
        }
    }
}
