using System.Text.Json;
using KafkaStudy.Constants;
using KafkaStudy.Infrastructure;
using KafkaStudy.Outbox;

namespace KafkaStudy.Orders;

public class CreateOrderHandler(ILogger<CreateOrderHandler> logger, AppDbContext db, TimeProvider timeProvider)
{
    public async Task<Guid> Handle(CreateOrderRequest _, CancellationToken cancellationToken)
    {
        var order = new Order
        {
            Id = Guid.CreateVersion7(),
            Version = 1,
            Status = OrderStatus.Created
        };
        
        var @event = new Contracts.Order(
            Id: order.Id,
            EventId: Guid.CreateVersion7(),
            Version: order.Version,
            Status: order.Status);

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

        db.Orders.Add(order);
        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);
        
        logger.LogInformation("Order {OrderId} created.", order.Id);
        
        return order.Id;
    }
}