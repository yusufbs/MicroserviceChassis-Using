using System.Collections.Concurrent;
using System.Net.ServerSentEvents;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.AspNetCore.Http.HttpResults;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();
builder.Services.AddProblemDetails();
builder.Services.ConfigureHttpJsonOptions(options =>
{
    options.SerializerOptions.Converters.Add(new JsonStringEnumConverter());
});

builder.Services.AddSingleton<OrderStore>();
builder.Services.AddHostedService<OrderProcessingWorker>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

var orders = app.MapGroup("/api/orders")
    .WithTags("Orders");

orders.MapPost("/", async Task<Results<Created<OrderResponse>, ValidationProblem>> (
    CreateOrderRequest request,
    OrderStore store,
    CancellationToken cancellationToken) =>
{
    var errors = ValidateCreateOrderRequest(request);
    if (errors.Count > 0)
    {
        return TypedResults.ValidationProblem(errors);
    }

    var order = await store.CreateOrderAsync(request, cancellationToken);
    return TypedResults.Created($"/api/orders/{order.Id}", order);
})
.WithName("CreateOrder")
.WithSummary("Create a new order")
.WithDescription("Creates a new order, queues it for asynchronous status progression, and returns the created order.");

orders.MapGet("/", (
    OrderStatus? status,
    string? customerId,
    OrderStore store) =>
{
    var results = store.ListOrders(status, customerId);
    return TypedResults.Ok(results);
})
.WithName("ListOrders")
.WithSummary("List orders")
.WithDescription("Returns orders ordered by creation time descending, optionally filtered by status or customer ID.");

orders.MapGet("/{id:guid}", Results<Ok<OrderResponse>, NotFound> (
    Guid id,
    OrderStore store) =>
{
    return store.TryGetOrder(id, out var order)
        ? TypedResults.Ok(order)
        : TypedResults.NotFound();
})
.WithName("GetOrderById")
.WithSummary("Inspect an order")
.WithDescription("Returns full details and status history for the specified order ID.");

orders.MapGet("/{id:guid}/status", Results<Ok<OrderStatusResponse>, NotFound> (
    Guid id,
    DateTimeOffset? since,
    OrderStore store) =>
{
    return store.TryGetOrderStatus(id, since, out var status)
        ? TypedResults.Ok(status)
        : TypedResults.NotFound();
})
.WithName("GetOrderStatus")
.WithSummary("Poll order status updates")
.WithDescription("Returns the current order status and status history, optionally filtered to entries after 'since'.");

orders.MapGet("/{id:guid}/status/stream", Results<ServerSentEventsResult<OrderStatusUpdate>, NotFound> (
    Guid id,
    OrderStore store,
    CancellationToken cancellationToken) =>
{
    if (!store.Exists(id))
    {
        return TypedResults.NotFound();
    }

    return TypedResults.ServerSentEvents(
        StreamOrderStatusAsync(id, store, cancellationToken));
})
.WithName("StreamOrderStatus")
.WithSummary("Stream order status updates")
.WithDescription("Streams real-time order status updates over Server-Sent Events (SSE) until the order reaches a terminal state.");

app.Run();

static Dictionary<string, string[]> ValidateCreateOrderRequest(CreateOrderRequest request)
{
    var errors = new Dictionary<string, string[]>(StringComparer.OrdinalIgnoreCase);

    if (string.IsNullOrWhiteSpace(request.CustomerId))
    {
        errors["customerId"] = ["CustomerId is required."];
    }

    if (request.Items is null || request.Items.Count == 0)
    {
        errors["items"] = ["At least one order item is required."];
        return errors;
    }

    for (var i = 0; i < request.Items.Count; i++)
    {
        var item = request.Items[i];
        if (string.IsNullOrWhiteSpace(item.ProductId))
        {
            errors[$"items[{i}].productId"] = ["ProductId is required."];
        }

        if (item.Quantity <= 0)
        {
            errors[$"items[{i}].quantity"] = ["Quantity must be greater than zero."];
        }

        if (item.UnitPrice < 0)
        {
            errors[$"items[{i}].unitPrice"] = ["UnitPrice cannot be negative."];
        }
    }

    return errors;
}

static async IAsyncEnumerable<SseItem<OrderStatusUpdate>> StreamOrderStatusAsync(
    Guid orderId,
    OrderStore store,
    [EnumeratorCancellation] CancellationToken cancellationToken)
{
    var (subscriptionId, channel, initialUpdate) = store.Subscribe(orderId);

    try
    {
        if (initialUpdate is null)
        {
            yield break;
        }

        var lastSentVersion = initialUpdate.Version;
        yield return ToSseItem(initialUpdate);

        if (IsTerminalStatus(initialUpdate.Status))
        {
            yield break;
        }

        await foreach (var update in channel.Reader.ReadAllAsync(cancellationToken))
        {
            if (update.Version <= lastSentVersion)
            {
                continue;
            }

            lastSentVersion = update.Version;
            yield return ToSseItem(update);

            if (IsTerminalStatus(update.Status))
            {
                yield break;
            }
        }
    }
    finally
    {
        store.Unsubscribe(orderId, subscriptionId);
    }
}

static SseItem<OrderStatusUpdate> ToSseItem(OrderStatusUpdate update) =>
    new(update, "status-update")
    {
        EventId = update.Version.ToString()
    };

static bool IsTerminalStatus(OrderStatus status) =>
    status is OrderStatus.Delivered or OrderStatus.Cancelled;

public enum OrderStatus
{
    Pending,
    Confirmed,
    Processing,
    Shipped,
    Delivered,
    Cancelled
}

public sealed record CreateOrderItemRequest(
    string ProductId,
    string? ProductName,
    int Quantity,
    decimal UnitPrice);

public sealed record CreateOrderRequest(
    string CustomerId,
    IReadOnlyList<CreateOrderItemRequest> Items,
    string? Notes = null);

public sealed record OrderItemResponse(
    string ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal LineTotal);

public sealed record OrderStatusHistoryEntry(
    int Version,
    OrderStatus Status,
    string Message,
    DateTimeOffset TimestampUtc);

public sealed record OrderResponse(
    Guid Id,
    string CustomerId,
    IReadOnlyList<OrderItemResponse> Items,
    decimal TotalAmount,
    OrderStatus Status,
    string? Notes,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    IReadOnlyList<OrderStatusHistoryEntry> History);

public sealed record OrderStatusResponse(
    Guid OrderId,
    OrderStatus Status,
    int Version,
    bool IsTerminal,
    string Message,
    DateTimeOffset UpdatedAtUtc,
    IReadOnlyList<OrderStatusHistoryEntry> History);

public sealed record OrderStatusUpdate(
    Guid OrderId,
    OrderStatus Status,
    int Version,
    bool IsTerminal,
    string Message,
    DateTimeOffset TimestampUtc);

internal sealed class OrderStore
{
    private readonly ConcurrentDictionary<Guid, OrderRecord> _orders = new();
    private readonly ConcurrentDictionary<Guid, ConcurrentDictionary<Guid, Channel<OrderStatusUpdate>>> _subscribers = new();
    private readonly Channel<Guid> _processingQueue = Channel.CreateUnbounded<Guid>();

    public ChannelReader<Guid> ProcessingQueue => _processingQueue.Reader;

    public async ValueTask<OrderResponse> CreateOrderAsync(
        CreateOrderRequest request,
        CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        var items = request.Items
            .Select(i => new OrderItemResponse(
                i.ProductId.Trim(),
                string.IsNullOrWhiteSpace(i.ProductName) ? i.ProductId.Trim() : i.ProductName.Trim(),
                i.Quantity,
                i.UnitPrice,
                i.Quantity * i.UnitPrice))
            .ToList();

        var record = new OrderRecord(
            Guid.NewGuid(),
            request.CustomerId.Trim(),
            items,
            items.Sum(i => i.LineTotal),
            string.IsNullOrWhiteSpace(request.Notes) ? null : request.Notes.Trim(),
            now,
            "Order received and queued for processing.");

        _orders[record.Id] = record;
        await _processingQueue.Writer.WriteAsync(record.Id, cancellationToken);

        return record.ToResponse();
    }

    public IReadOnlyList<OrderResponse> ListOrders(OrderStatus? status, string? customerId)
    {
        var query = _orders.Values.Select(o => o.ToResponse());

        if (status.HasValue)
        {
            query = query.Where(o => o.Status == status.Value);
        }

        if (!string.IsNullOrWhiteSpace(customerId))
        {
            var normalizedCustomerId = customerId.Trim();
            query = query.Where(o => string.Equals(o.CustomerId, normalizedCustomerId, StringComparison.OrdinalIgnoreCase));
        }

        return query
            .OrderByDescending(o => o.CreatedAtUtc)
            .ToList();
    }

    public bool Exists(Guid id) => _orders.ContainsKey(id);

    public bool TryGetOrder(Guid id, out OrderResponse order)
    {
        if (_orders.TryGetValue(id, out var record))
        {
            order = record.ToResponse();
            return true;
        }

        order = default!;
        return false;
    }

    public bool TryGetOrderStatus(Guid id, DateTimeOffset? since, out OrderStatusResponse status)
    {
        if (_orders.TryGetValue(id, out var record))
        {
            status = record.ToStatusResponse(since);
            return true;
        }

        status = default!;
        return false;
    }

    public bool TryTransitionStatus(Guid id, OrderStatus nextStatus, string message)
    {
        if (!_orders.TryGetValue(id, out var record))
        {
            return false;
        }

        var update = record.TransitionTo(nextStatus, message);
        if (update is null)
        {
            return false;
        }

        PublishUpdate(id, update);
        return true;
    }

    public (Guid SubscriptionId, Channel<OrderStatusUpdate> Channel, OrderStatusUpdate? InitialUpdate) Subscribe(Guid orderId)
    {
        var subscriptionId = Guid.NewGuid();
        var channel = Channel.CreateUnbounded<OrderStatusUpdate>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false
        });

        var orderSubscribers = _subscribers.GetOrAdd(
            orderId,
            _ => new ConcurrentDictionary<Guid, Channel<OrderStatusUpdate>>());

        orderSubscribers[subscriptionId] = channel;

        if (!_orders.TryGetValue(orderId, out var record))
        {
            Unsubscribe(orderId, subscriptionId);
            return (subscriptionId, channel, null);
        }

        return (subscriptionId, channel, record.ToLatestUpdate());
    }

    public void Unsubscribe(Guid orderId, Guid subscriptionId)
    {
        if (_subscribers.TryGetValue(orderId, out var orderSubscribers) &&
            orderSubscribers.TryRemove(subscriptionId, out var channel))
        {
            channel.Writer.TryComplete();
        }
    }

    private void PublishUpdate(Guid orderId, OrderStatusUpdate update)
    {
        if (!_subscribers.TryGetValue(orderId, out var orderSubscribers))
        {
            return;
        }

        var isTerminal = update.IsTerminal;
        foreach (var subscriber in orderSubscribers.Values)
        {
            subscriber.Writer.TryWrite(update);
            if (isTerminal)
            {
                subscriber.Writer.TryComplete();
            }
        }
    }
}

internal sealed class OrderRecord
{
    private readonly Lock _sync = new();
    private readonly List<OrderStatusHistoryEntry> _history = [];

    public Guid Id { get; }
    public string CustomerId { get; }
    public IReadOnlyList<OrderItemResponse> Items { get; }
    public decimal TotalAmount { get; }
    public string? Notes { get; }
    public DateTimeOffset CreatedAtUtc { get; }

    private OrderStatus _status;
    private int _version;
    private string _latestMessage;
    private DateTimeOffset _updatedAtUtc;

    public OrderRecord(
        Guid id,
        string customerId,
        IReadOnlyList<OrderItemResponse> items,
        decimal totalAmount,
        string? notes,
        DateTimeOffset createdAtUtc,
        string initialMessage)
    {
        Id = id;
        CustomerId = customerId;
        Items = items;
        TotalAmount = totalAmount;
        Notes = notes;
        CreatedAtUtc = createdAtUtc;

        _status = OrderStatus.Pending;
        _version = 1;
        _latestMessage = initialMessage;
        _updatedAtUtc = createdAtUtc;
        _history.Add(new OrderStatusHistoryEntry(_version, _status, initialMessage, createdAtUtc));
    }

    public OrderStatusUpdate? TransitionTo(OrderStatus nextStatus, string message)
    {
        lock (_sync)
        {
            if (_status is OrderStatus.Delivered or OrderStatus.Cancelled || _status == nextStatus)
            {
                return null;
            }

            var now = DateTimeOffset.UtcNow;
            _status = nextStatus;
            _version++;
            _latestMessage = message;
            _updatedAtUtc = now;
            _history.Add(new OrderStatusHistoryEntry(_version, _status, message, now));

            return new OrderStatusUpdate(
                Id,
                _status,
                _version,
                _status is OrderStatus.Delivered or OrderStatus.Cancelled,
                _latestMessage,
                now);
        }
    }

    public OrderResponse ToResponse()
    {
        lock (_sync)
        {
            return new OrderResponse(
                Id,
                CustomerId,
                Items,
                TotalAmount,
                _status,
                Notes,
                CreatedAtUtc,
                _updatedAtUtc,
                _history.ToList());
        }
    }

    public OrderStatusResponse ToStatusResponse(DateTimeOffset? since)
    {
        lock (_sync)
        {
            var history = since.HasValue
                ? _history.Where(h => h.TimestampUtc > since.Value).ToList()
                : _history.ToList();

            return new OrderStatusResponse(
                Id,
                _status,
                _version,
                _status is OrderStatus.Delivered or OrderStatus.Cancelled,
                _latestMessage,
                _updatedAtUtc,
                history);
        }
    }

    public OrderStatusUpdate ToLatestUpdate()
    {
        lock (_sync)
        {
            return new OrderStatusUpdate(
                Id,
                _status,
                _version,
                _status is OrderStatus.Delivered or OrderStatus.Cancelled,
                _latestMessage,
                _updatedAtUtc);
        }
    }
}

internal sealed class OrderProcessingWorker : BackgroundService
{
    private static readonly (OrderStatus Status, string Message, TimeSpan Delay)[] LifecycleSteps =
    [
        (OrderStatus.Confirmed, "Order validated and confirmed.", TimeSpan.FromSeconds(1)),
        (OrderStatus.Processing, "Payment authorized and inventory reserved.", TimeSpan.FromSeconds(2)),
        (OrderStatus.Shipped, "Order packed and handed off to carrier.", TimeSpan.FromSeconds(2)),
        (OrderStatus.Delivered, "Order delivered to customer.", TimeSpan.FromSeconds(2))
    ];

    private readonly OrderStore _store;
    private readonly ILogger<OrderProcessingWorker> _logger;

    public OrderProcessingWorker(OrderStore store, ILogger<OrderProcessingWorker> logger)
    {
        _store = store;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var orderId in _store.ProcessingQueue.ReadAllAsync(stoppingToken))
        {
            _ = ProcessOrderAsync(orderId, stoppingToken);
        }
    }

    private async Task ProcessOrderAsync(Guid orderId, CancellationToken stoppingToken)
    {
        try
        {
            foreach (var step in LifecycleSteps)
            {
                await Task.Delay(step.Delay, stoppingToken);

                if (_store.TryTransitionStatus(orderId, step.Status, step.Message))
                {
                    _logger.LogInformation(
                        "Order {OrderId} transitioned to {OrderStatus}: {Message}",
                        orderId,
                        step.Status,
                        step.Message);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Host is shutting down.
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error processing order {OrderId}", orderId);
        }
    }
}
