using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod());
});

builder.Services.AddSingleton<NotificationService>();

var app = builder.Build();
app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();

// SSE endpoint - clients connect here to receive notifications
app.MapGet("/notifications/stream", async (HttpContext context, NotificationService notificationService, CancellationToken ct) =>
{
    context.Response.Headers.ContentType = "text/event-stream";
    context.Response.Headers.CacheControl = "no-cache";
    context.Response.Headers.Connection = "keep-alive";

    var clientId = Guid.NewGuid().ToString();
    var channel = notificationService.Subscribe(clientId);

    try
    {
        await foreach (var notification in channel.ReadAllAsync(ct))
        {
            var data = JsonSerializer.Serialize(notification);
            await context.Response.WriteAsync($"data: {data}\n\n", ct);
            await context.Response.Body.FlushAsync(ct);
        }
    }
    catch (OperationCanceledException)
    {
        // Client disconnected
    }
    finally
    {
        notificationService.Unsubscribe(clientId);
    }
});

// POST endpoint to send a notification to all connected clients
app.MapPost("/notifications", (NotificationRequest request, NotificationService notificationService) =>
{
    var notification = new Notification(
        Id: Guid.NewGuid().ToString(),
        Title: request.Title,
        Message: request.Message,
        Type: request.Type ?? "info",
        Timestamp: DateTime.UtcNow
    );

    notificationService.Broadcast(notification);
    return Results.Ok(notification);
});

// GET all active connections count
app.MapGet("/notifications/connections", (NotificationService notificationService) =>
    Results.Ok(new { ActiveConnections = notificationService.ConnectionCount }));

app.Run();

// Models
public record Notification(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("title")] string Title,
    [property: JsonPropertyName("message")] string Message,
    [property: JsonPropertyName("type")] string Type,
    [property: JsonPropertyName("timestamp")] DateTime Timestamp
);

public record NotificationRequest(
    [property: JsonPropertyName("title")] string Title,
    [property: JsonPropertyName("message")] string Message,
    [property: JsonPropertyName("type")] string? Type
);

// Service to manage SSE connections and broadcasting
public class NotificationService
{
    private readonly ConcurrentDictionary<string, Channel<Notification>> _clients = new();

    public int ConnectionCount => _clients.Count;

    public ChannelReader<Notification> Subscribe(string clientId)
    {
        var channel = Channel.CreateUnbounded<Notification>();
        _clients.TryAdd(clientId, channel);
        Console.WriteLine($"Client {clientId} connected. Total: {_clients.Count}");
        return channel.Reader;
    }

    public void Unsubscribe(string clientId)
    {
        if (_clients.TryRemove(clientId, out var channel))
        {
            channel.Writer.Complete();
            Console.WriteLine($"Client {clientId} disconnected. Total: {_clients.Count}");
        }
    }

    public void Broadcast(Notification notification)
    {
        foreach (var (clientId, channel) in _clients)
        {
            if (!channel.Writer.TryWrite(notification))
            {
                Console.WriteLine($"Failed to send to client {clientId}");
            }
        }
        Console.WriteLine($"Broadcasted notification to {_clients.Count} clients");
    }
}