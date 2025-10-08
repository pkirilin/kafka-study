using Confluent.Kafka;
using KafkaStudy.Constants;
using KafkaStudy.Consumers;
using KafkaStudy.Inbox;
using KafkaStudy.Infrastructure;
using KafkaStudy.Infrastructure.Messaging;
using KafkaStudy.Orders;
using KafkaStudy.Outbox;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

builder.Services.AddSingleton<IProducer<string, string>>(provider =>
{
    var configuration = provider.GetRequiredService<IConfiguration>();
    
    var config = new ProducerConfig
    {
        BootstrapServers = configuration["Kafka:BootstrapServers"],
        
        // Ensures exactly-once delivery even in the presence of retries or network errors
        // EnableIdempotence = true,
        
        // Waits for all in-sync replicas to acknowledge the message before marking it as delivered. This is required for idempotence
        // Acks = Acks.All,
        
        // Allows indefinite retries while ensuring no duplicates (when idempotence is enabled)
        // MessageSendMaxRetries = int.MaxValue,
        
        // Restricts parallel requests per connection to preserve message order in failure scenarios
        // MaxInFlight = 5
    };
    
    return new ProducerBuilder<string, string>(config).Build();
});

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddTransient<CreateOrderHandler>();
builder.Services.AddTransient<UpdateOrderHandler>();
builder.Services.AddTransient<GenerateOrderSnapshotsHandler>();
builder.Services.AddHostedService<ConsumerBackgroundService>();
builder.Services.AddHostedService<OutboxBackgroundService>();
builder.Services.AddHostedService<InboxBackgroundService>();

builder.Services.AddTypedConsumer<KafkaStudy.Contracts.Order, OrderConsumer>(
    groupId: KafkaConsumerGroups.Order,
    topic: KafkaTopics.Order,
    partitions: 2);

builder.Services.AddDbContext<AppDbContext>((provider, options) =>
{
    var configuration = provider.GetRequiredService<IConfiguration>();
    
    options.UseNpgsql(configuration["Database:ConnectionString"]);
});

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.MapOrders();

app.Run();