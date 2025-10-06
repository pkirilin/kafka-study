using System.Text.Json;
using KafkaStudy.Constants;
using KafkaStudy.Infrastructure;
using KafkaStudy.Outbox;

namespace KafkaStudy.Orders;

public class UpdateOrderHandler(AppDbContext db, TimeProvider timeProvider)
{
    public async Task Handle(UpdateOrderRequest request, CancellationToken cancellationToken)
    {
        var order = await db.Orders.FindAsync([request.Id], cancellationToken);

        if (order is null)
        {
            throw new InvalidOperationException("Order not found");
        }

        order.Status = request.Status;
        order.Version++;
        
        var @event = new Contracts.Order(
            Id: order.Id,
            EventId: Guid.CreateVersion7(),
            Version: order.Version,
            Status: request.Status);
        
        var outboxMessage = new OutboxMessage
        {
            Id = Guid.CreateVersion7(),
            EventId = @event.EventId,
            Key = order.Id.ToString("N"),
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