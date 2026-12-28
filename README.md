# EdgeSync.Buffer

Buffer .NET IoT telemetry during an outage and replay it in write order when connectivity returns. Sequence numbers preserve write order even if the device clock moves backward.

[![NuGet](https://img.shields.io/nuget/v/EdgeSync.Buffer.svg)](https://www.nuget.org/packages/EdgeSync.Buffer)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EdgeSync.Buffer.svg)](https://www.nuget.org/packages/EdgeSync.Buffer)
[![CI](https://github.com/rambudithe/EdgeSyncBuffer/actions/workflows/ci.yml/badge.svg)](https://github.com/rambudithe/EdgeSyncBuffer/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Try offline replay

What happens if the device clock jumps back one minute halfway through an outage? Run this local example with Git and the .NET 8 SDK. It restores [EdgeSync.Buffer 1.0.2 from NuGet](https://www.nuget.org/packages/EdgeSync.Buffer/1.0.2) and uses an in-memory receiver. No broker or cloud account is needed.

```sh
git clone https://github.com/rambudithe/EdgeSyncBuffer.git
cd EdgeSyncBuffer
dotnet run --project samples/TenEventReplay/TenEventReplay.csproj
```

Watch the timestamps at readings 5 and 6. The clock moves from 12:00:05 to 11:59:06, but the receiver still gets IDs 1 through 10 in sequence. The [sample](https://github.com/rambudithe/EdgeSyncBuffer/tree/main/samples/TenEventReplay) checks that no readings arrived while offline and none remain pending after replay.

## Install in your project

Version 1.1.0 targets .NET 10 and .NET 8. Use .NET 10 for supported production deployments; .NET 8 is retained for legacy compatibility.

```sh
dotnet add package EdgeSync.Buffer
```

In a .NET 10 or .NET 8 console app, replace `Program.cs` with this example.

```csharp
using EdgeSync;

Task<SyncResult> ReceiveAsync(IEnumerable<Reading> batch, CancellationToken ct)
{
    ct.ThrowIfCancellationRequested();
    foreach (var reading in batch)
        Console.WriteLine(reading.Id);
    return Task.FromResult(SyncResult.Ok());
}

await using var buffer = new EdgeSyncBuffer<Reading>(new EdgeSyncOptions(), ReceiveAsync);
buffer.OnConnectivityLost();
var now = DateTimeOffset.UtcNow;
await buffer.WriteAsync(new Reading(1, now));
await buffer.WriteAsync(new Reading(2, now.AddMinutes(-1)));
await buffer.OnConnectivityRestoredAsync();

record Reading(int Id, DateTimeOffset Timestamp) : ITimestamped;
```

Expect 1 followed by 2. Replace the console receiver with your upload operation and report success only after the destination accepts the batch. Your app signals connectivity changes. For MQTT connection retries, see the [EdgeSync.Polly reconnect example](https://github.com/rambudithe/EdgeSync.Polly/tree/main/samples/ReconnectTrace).

The default buffer lives in memory. Configure `PersistPath` for disk storage and size `MaxCapacity` for the expected outage. When the buffer fills, older entries can be evicted.

## Configuration

```csharp
var options = new EdgeSyncOptions
{
    // Maximum entries in memory before oldest are evicted
    MaxCapacity = 100_000,          // default

    // Entries per cloud upload batch
    BatchSize = 500,                // default

    // JSON Lines file for disk persistence (null = memory-only)
    PersistPath = null,             // default — set a path to enable

    // Evictions before dead-letter alert fires
    DeadLetterThreshold = 1_000,    // default
};

// Convenience factory methods
var memoryOnly   = EdgeSyncOptions.Default;
var withDisk     = EdgeSyncOptions.WithPersistence("/var/iot/buffer.jsonl");
```

---

## Dead-Letter Alerting

```csharp
// Raise an alert when entries are being evicted (buffer pressure)
buffer.OnDeadLetterThresholdExceeded += async stats =>
{
    await alertService.SendAsync(
        $"IoT buffer under pressure: {stats.EvictionRate}% eviction rate. " +
        $"Pending: {stats.CurrentPending}");
};
```

---

## Statistics

```csharp
var stats = buffer.Stats;

Console.WriteLine($"Written:  {stats.TotalWritten}");
Console.WriteLine($"Synced:   {stats.TotalSynced}");
Console.WriteLine($"Evicted:  {stats.TotalEvicted}");
Console.WriteLine($"Pending:  {stats.CurrentPending}");
Console.WriteLine($"SyncRate: {stats.SyncRate}%");
```

---

## Custom Logging

Implement `IEdgeSyncLogger` to route to your existing logging infrastructure:

```csharp
// With Microsoft.Extensions.Logging
public class MsExtLogger<T> : IEdgeSyncLogger
{
    private readonly ILogger<T> _inner;
    public MsExtLogger(ILogger<T> logger) => _inner = logger;
    public void LogDebug(string msg)       => _inner.LogDebug(msg);
    public void LogInformation(string msg) => _inner.LogInformation(msg);
    public void LogWarning(string msg)     => _inner.LogWarning(msg);
    public void LogError(string msg)       => _inner.LogError(msg);
}
```

---

## Design Decisions

### Why JSON Lines for persistence?

- Zero dependencies beyond `System.Text.Json` (already in .NET)
- Append-only — each write is a single file operation
- Human-readable for debugging
- Simple compaction — rewrite file minus synced entries

For high-throughput scenarios, replace with SQLite via `Microsoft.Data.Sqlite`.

### Why `ConcurrentQueue<T>` not `Channel<T>`?

`Channel<T>` is excellent for producer/consumer pipelines but requires a dedicated consumer task. `ConcurrentQueue<T>` allows the buffer to be written from any thread without a background consumer — matching IoT scenarios where writes come from device event callbacks on arbitrary threads.

### Why not use the cloud SDK's built-in retry?

Cloud SDK retries address transient HTTP failures. EdgeSyncBuffer addresses **connectivity outages** — periods where no network path exists. These are different failure modes requiring different solutions.

---

## Contributing

Issues and pull requests are welcome. Please open an issue describing the problem before submitting a PR for significant changes.

```bash
# Run tests on both target frameworks (install both SDKs)
dotnet test

# Build package locally
dotnet pack src/EdgeSyncBuffer/EdgeSync.Buffer.csproj --configuration Release
```

---

## License

MIT — see [LICENSE](LICENSE)

---

## Author

**Ram Budithe** — Lead Software Engineer, Global Security Technology  
[LinkedIn](https://linkedin.com/in/rambudithe) · [GitHub](https://github.com/rambudithe)
