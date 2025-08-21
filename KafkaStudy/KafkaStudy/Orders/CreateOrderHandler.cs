using System.Text.Json;
using Confluent.Kafka;
using KafkaStudy.Infrastructure;

namespace KafkaStudy.Orders;

public class CreateOrderHandler(
    IProducer<string, string> producer,
    ILogger<CreateOrderHandler> logger,
    AppDbContext db)
{
    public async Task Handle(CreateOrderRequest request, CancellationToken cancellationToken)
    {
        var order = new Order
        {
            Id = Guid.CreateVersion7(),
            Version = 1
        };

        db.Orders.Add(order);
        await db.SaveChangesAsync(cancellationToken);
        
        var @event = new Contracts.Order(
            Id: order.Id,
            EventId: Guid.CreateVersion7(),
            Version: order.Version);
        
        await producer.ProduceAsync(
            topic: "order",
            message: new Message<string, string>
            {
                Key = @event.EventId.ToString("N"),
                Value = JsonSerializer.Serialize(@event)
            },
            cancellationToken);
        
        logger.LogInformation("Order {OrderId} created.", order.Id);
    }
}