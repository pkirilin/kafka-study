using System.Diagnostics.CodeAnalysis;
using Microsoft.AspNetCore.Mvc;

namespace KafkaStudy.Orders;

[SuppressMessage("ReSharper", "UnusedMethodReturnValue.Global")]
public static class Routes
{
    public static WebApplication MapOrders(this WebApplication app)
    {
        app.MapPost("/orders", CreateOrder);
        app.MapPut("/orders", UpdateOrder);
        app.MapPost("/orders/snapshots", GenerateOrderSnapshots);
        return app;
    }

    private static Task<Guid> CreateOrder(
        [FromBody] CreateOrderRequest request,
        [FromServices] CreateOrderHandler handler,
        CancellationToken cancellationToken)
    {
        return handler.Handle(request, cancellationToken);
    }
    
    private static Task UpdateOrder(
        [FromBody] UpdateOrderRequest request,
        [FromServices] UpdateOrderHandler handler,
        CancellationToken cancellationToken)
    {
        return handler.Handle(request, cancellationToken);
    }
    
    private static Task GenerateOrderSnapshots(
        [FromBody] GenerateOrderSnapshotsRequest request,
        [FromServices] GenerateOrderSnapshotsHandler handler,
        CancellationToken cancellationToken)
    {
        return handler.Handle(request, cancellationToken);
    }
}