using System.Diagnostics.CodeAnalysis;
using Microsoft.AspNetCore.Mvc;

namespace KafkaStudy.Orders;

[SuppressMessage("ReSharper", "UnusedMethodReturnValue.Global")]
public static class Routes
{
    public static WebApplication MapOrders(this WebApplication app)
    {
        app.MapPost("/orders", CreateOrder);
        return app;
    }

    private static Task CreateOrder(
        [FromBody] CreateOrderRequest request,
        [FromServices] CreateOrderHandler handler,
        CancellationToken cancellationToken)
    {
        return handler.Handle(request, cancellationToken);
    }
}