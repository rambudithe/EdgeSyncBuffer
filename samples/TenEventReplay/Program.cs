using EdgeSync;

var received = new List<int>();
Task<SyncResult> ReceiveAsync(IEnumerable<Reading> batch, CancellationToken cancellation)
{
    cancellation.ThrowIfCancellationRequested();
    foreach (var reading in batch)
    {
        received.Add(reading.Id);
        Console.WriteLine($"Received {reading.Id,2}   device time {reading.Timestamp:HH:mm:ss}");
    }
    return Task.FromResult(SyncResult.Ok());
}

var options = new EdgeSyncOptions { MaxCapacity = 10, BatchSize = 3 };
await using var buffer = new EdgeSyncBuffer<Reading>(options, ReceiveAsync);
buffer.OnConnectivityLost();
var start = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
var ids = Enumerable.Range(1, 10).ToArray();
foreach (int id in ids)
{
    // Simulate the device clock stepping back one minute at reading six.
    var deviceTime = start.AddSeconds(id - (id >= 6 ? 60 : 0));
    await buffer.WriteAsync(new Reading(id, deviceTime));
}

Console.WriteLine($"Offline: {buffer.PendingCount} buffered, {received.Count} received.");
if (buffer.PendingCount != ids.Length || received.Count != 0)
    throw new InvalidOperationException("Unexpected delivery while offline.");

await buffer.OnConnectivityRestoredAsync();
if (!received.SequenceEqual(ids) || buffer.PendingCount != 0)
    throw new InvalidOperationException("Replay did not match the ten original writes.");

Console.WriteLine("PASS: received IDs 1 through 10 in write order; 0 pending.");

record Reading(int Id, DateTimeOffset Timestamp) : ITimestamped;
