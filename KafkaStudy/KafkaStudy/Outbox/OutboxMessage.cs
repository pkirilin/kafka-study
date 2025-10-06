namespace KafkaStudy.Outbox;

public class OutboxMessage
{
    public required Guid Id { get; init; }
    public required Guid EventId { get; init; }
    public required string Key { get; init; }
    public required string Topic { get; init; }
    public required string Type { get; init; }
    public required string Data { get; init; }
    public required int Version { get; init; }
    public required DateTime CreatedAt { get; init; }
    public DateTime? ProcessedAt { get; set; }
    public string? Error { get; set; }
}