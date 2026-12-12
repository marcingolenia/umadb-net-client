using System.Text.Json;
using UmaDb.Client;
using UmaDb.Client.Messages;
using Xunit;

namespace Tests.Csharp;

// Records are great for events, because they are immutable by default
public record OrderCreated(Guid OrderId, decimal Amount);

public record OrderShipped(Guid OrderId, string Address);

public class ReadingAppending
{
    [Fact]
    public async Task can_append_and_read_list_of_events()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var orderCreated = new OrderCreated(Guid.NewGuid(), 100.32m);
        var orderShipped = new OrderShipped(Guid.NewGuid(), "123 Main St");
        var evt1 = new UmaEvent(
            nameof(OrderCreated),
            JsonSerializer.SerializeToUtf8Bytes(orderCreated),
            [$"order-{orderCreated.OrderId}"]
        );
        var evt2 = new UmaEvent(
            nameof(OrderShipped),
            JsonSerializer.SerializeToUtf8Bytes(orderShipped),
            [$"order-{orderShipped.OrderId}"]
        );

        await umaClient.AppendAsync([evt1, evt2], ct: TestContext.Current.CancellationToken);
        var query = UmaQuery.Where([nameof(OrderCreated)], [$"order-{orderCreated.OrderId}"]).WithOptions(o => o.Limit = 1);
        var (events, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);

        var payload = JsonSerializer.Deserialize<OrderCreated>(events[0].Event.Data.ToArray());
        Assert.Single(events);
        Assert.Equal(orderCreated, payload);
    }


    [Fact]
    public async Task can_get_head_position()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var head = await umaClient.GetHeadAsync(TestContext.Current.CancellationToken);
        Assert.NotNull(head);
    }

    [Fact]
    public async Task can_get_server_info()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var info = await umaClient.GetServerInfoAsync(TestContext.Current.CancellationToken);
        Assert.Equal(new UmaServerInfo("0.8.7", 2), info);
    }

    [Fact]
    public async Task append_returns_commit_position()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var evt = new UmaEvent(nameof(OrderCreated), ReadOnlyMemory<byte>.Empty, [$"pos-{Guid.NewGuid()}"]);
        var response = await umaClient.AppendAsync([evt], ct: TestContext.Current.CancellationToken);
        Assert.True(response.Position > 0);
    }

    [Fact]
    public async Task idempotent_append_with_same_id_returns_same_commit_position()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"idem-{Guid.NewGuid()}";
        var query = UmaQuery.Where([nameof(OrderCreated)], [tag]);
        var id = Guid.NewGuid();
        var evt = new UmaEvent(nameof(OrderCreated), new ReadOnlyMemory<byte>([1, 2, 3]), [tag], null, id);
        var r1 = await umaClient.AppendAsync([evt], failIfMatch: query, ct: TestContext.Current.CancellationToken);
        var r2 = await umaClient.AppendAsync([evt], failIfMatch: query, ct: TestContext.Current.CancellationToken);
        Assert.Equal(r1.Position, r2.Position);
    }

    [Fact]
    public async Task can_read_backwards()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"back-{Guid.NewGuid()}";
        await umaClient.AppendAsync([
            new UmaEvent("A", new ReadOnlyMemory<byte>([1]), [tag]),
            new UmaEvent("B", new ReadOnlyMemory<byte>([2]), [tag]),
            new UmaEvent("C", new ReadOnlyMemory<byte>([3]), [tag]),
        ], ct: TestContext.Current.CancellationToken);
        var query = UmaQuery.Where(["A", "B", "C"], [tag]).WithOptions(o => { o.Backwards = true; o.Limit = 2; });
        var (events, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);
        Assert.Equal(2, events.Count);
        Assert.Equal("C", events[0].Event.EventType);
        Assert.Equal("B", events[1].Event.EventType);
    }

    [Theory]
    [InlineData(false, "C")]
    [InlineData(true, "A")]
    public async Task after_is_exclusive_in_the_direction_of_the_read(bool backwards, string expected)
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"after-{Guid.NewGuid()}";
        await umaClient.AppendAsync([
            new UmaEvent("A", new ReadOnlyMemory<byte>([1]), [tag]),
            new UmaEvent("B", new ReadOnlyMemory<byte>([2]), [tag]),
            new UmaEvent("C", new ReadOnlyMemory<byte>([3]), [tag]),
        ], ct: TestContext.Current.CancellationToken);
        var query = UmaQuery.Where(tags: [tag]);
        var (all, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);

        var (events, _) = await umaClient.ReadListAsync(
            query.WithOptions(o => { o.After = all[1].Position; o.Backwards = backwards; }),
            TestContext.Current.CancellationToken);

        Assert.Equal([expected], events.Select(e => e.Event.EventType));
    }

    [Fact]
    public void negative_after_in_query_options_is_rejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => UmaQuery.All.WithOptions(o => o.After = -1));
    }

    [Fact]
    public async Task negative_after_in_append_condition_is_rejected()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"neg-{Guid.NewGuid()}";
        var evt = new UmaEvent("A", new ReadOnlyMemory<byte>([1]), [tag]);
        var query = UmaQuery.Where(tags: [tag]);
        await umaClient.AppendAsync([evt], ct: TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => umaClient.AppendAsync([evt], failIfMatch: query, after: -1, ct: TestContext.Current.CancellationToken).AsTask());
    }

    [Fact]
    public async Task consistency_boundary_read_then_append_with_condition_after_head()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"cb-{Guid.NewGuid()}";
        var query = UmaQuery.Where([nameof(OrderCreated)], [tag]);
        var evt1 = new UmaEvent(nameof(OrderCreated), JsonSerializer.SerializeToUtf8Bytes(new OrderCreated(Guid.NewGuid(), 1m)), [tag]);
        await umaClient.AppendAsync([evt1], failIfMatch: query, after: null, ct: TestContext.Current.CancellationToken);
        await foreach (var _ in umaClient.ReadAsync(query.WithOptions(o => { }), TestContext.Current.CancellationToken))
        { }
        var after = await umaClient.GetHeadAsync(TestContext.Current.CancellationToken);
        var evt2 = new UmaEvent(nameof(OrderCreated), JsonSerializer.SerializeToUtf8Bytes(new OrderCreated(Guid.NewGuid(), 2m)), [tag]);
        await umaClient.AppendAsync([evt2], failIfMatch: query, after: after, ct: TestContext.Current.CancellationToken);
        var (events, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);
        Assert.Equal(2, events.Count);
    }
    
    [Fact]
    public async Task when_appending_events_conditionally_and_condition_fails_then_IntegrityException_is_thrown()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var evt1 = new OrderCreated(Guid.NewGuid(), 100m);
        var evt2 = new OrderCreated(Guid.NewGuid(), 100m);
        var query = UmaQuery.Where(types: [nameof(OrderCreated)], tags: [$"order-{evt1.OrderId}"]);
        var umaEvt1 = new UmaEvent(
            nameof(OrderCreated),
            JsonSerializer.SerializeToUtf8Bytes(evt1),
            [$"order-{evt1.OrderId}"]);
        var umaEvt2 = new UmaEvent(
            nameof(OrderCreated),
            JsonSerializer.SerializeToUtf8Bytes(evt2),
            [$"order-{evt2.OrderId}"]);
        
        await umaClient.AppendAsync(events: [umaEvt1], failIfMatch: query, ct: TestContext.Current.CancellationToken);
        
        var exception = await Assert.ThrowsAsync<UmaDbException.IntegrityException>(
            () => umaClient.AppendAsync(events: [umaEvt2], failIfMatch: query, ct: TestContext.Current.CancellationToken).AsTask());
        
        Assert.IsType<UmaDbException>(exception, exactMatch: false);
    }

    [Fact]
    public async Task metadata_roundtrips()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"meta-{Guid.NewGuid()}";
        var metadata = new Dictionary<string, string>
        {
            ["CorrelationId"] = "abc-123",
            ["Source"] = "checkout-api",
        };
        var evt1 = new UmaEvent("A", new ReadOnlyMemory<byte>([1]), [tag]);
        var evt2 = new UmaEvent("C", new ReadOnlyMemory<byte>([3]), [tag], metadata);
        await umaClient.AppendAsync([evt1, evt2], ct: TestContext.Current.CancellationToken);

        var query = UmaQuery.Where(["A", "B", "C"], [tag]);
        var (events, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);

        Assert.Equal(2, events.Count);
        Assert.Null(events[0].Event.Metadata);
        var meta = events[1].Event.Metadata;
        Assert.NotNull(meta);
        Assert.Equal(2, meta.Count);
        Assert.Equal("abc-123", meta["CorrelationId"]);
        Assert.Equal("checkout-api", meta["Source"]);
    }

    [Fact]
    public async Task tracking_info_given_on_append_roundtrips_on_the_sequenced_event()
    {
        using var umaClient = UmaClient.Connect(new UmaClientOptions().WithHost("localhost").WithPort(50051));
        var tag = $"tracking-{Guid.NewGuid()}";
        var source = $"source-{Guid.NewGuid()}";
        var existing = await umaClient.GetTrackingInfoAsync(source, TestContext.Current.CancellationToken);
        var position = (existing ?? 0) + 1;
        var evt = new UmaEvent("A", new ReadOnlyMemory<byte>([1]), [tag]);
        var trackingInfo = new UmaTrackingInfo(source, position);
        await umaClient.AppendAsync([evt], trackingInfo: trackingInfo, ct: TestContext.Current.CancellationToken);

        var query = UmaQuery.Where(["A"], [tag]);
        var (events, _) = await umaClient.ReadListAsync(query, TestContext.Current.CancellationToken);

        Assert.Single(events);
        Assert.Equal(trackingInfo, events[0].TrackingInfo);
    }
}