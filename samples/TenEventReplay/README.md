# Replay ten offline readings with EdgeSync.Buffer

With the .NET 8 SDK installed, run this command from the repository root:

    dotnet run --project samples/TenEventReplay/TenEventReplay.csproj

The first restore downloads EdgeSync.Buffer 1.0.2 from NuGet. The sample uses an in-memory receiver and requires no service credentials. It buffers ten synthetic readings while offline, steps the simulated device clock backwards at reading six, and reconnects. With a batch size of three, replay spans four uploads. The console prints each received ID and its device time. A failed check exits with an error.

Expected final line:

    PASS: received IDs 1 through 10 in write order; 0 pending.

This demonstrates a single writer and a successful reconnect in one process. The sample uses memory-only buffering.

Package: https://www.nuget.org/packages/EdgeSync.Buffer/1.0.2
