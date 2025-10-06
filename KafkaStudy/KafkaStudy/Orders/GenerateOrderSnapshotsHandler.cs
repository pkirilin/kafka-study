using System.Text.Json;
using KafkaStudy.Constants;
using KafkaStudy.Infrastructure;
using KafkaStudy.Outbox;

namespace KafkaStudy.Orders;

public record GenerateOrderSnapshotsRequest(int Count);

public class GenerateOrderSnapshotsHandler(
    IServiceScopeFactory scopeFactory,
    ILogger<GenerateOrderSnapshotsHandler> logger,
    TimeProvider timeProvider)
{
    public Task Handle(GenerateOrderSnapshotsRequest request, CancellationToken cancellationToken)
    {
        var range = Enumerable.Range(1, request.Count);

        return Parallel.ForEachAsync(range, cancellationToken, GenerateSnapshot);
    }

    private async ValueTask GenerateSnapshot(int snapshotNumber, CancellationToken cancellationToken)
    {
        logger.LogInformation("Generating order snapshot {SnapshotNumber}", snapshotNumber);
            
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        
        var @event = new Contracts.Order(
            Id: Guid.CreateVersion7(),
            EventId: Guid.CreateVersion7(),
            Version: 1,
            Status: OrderStatus.Created);
        
        var outboxMessage = new OutboxMessage
        {
            Id = Guid.CreateVersion7(),
            EventId = @event.EventId,
            Key = @event.Id.ToString("N"),
            Topic = KafkaTopics.Order,
            Type = typeof(Contracts.Order).ToString(),
            Data = JsonSerializer.Serialize(@event),
            Version = @event.Version,
            CreatedAt = timeProvider.GetUtcNow().UtcDateTime
        };

        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);
    }
}