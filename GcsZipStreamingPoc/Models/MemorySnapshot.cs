using System.Diagnostics;

namespace GcsZipStreamingPoc.Services;

public sealed record MemorySnapshot(
    long ManagedHeapBytes,
    long WorkingSetBytes,
    long PrivateMemoryBytes,
    int Gen0Collections,
    int Gen1Collections,
    int Gen2Collections)
{
    public static MemorySnapshot Capture()
    {
        using var process = Process.GetCurrentProcess();

        return new MemorySnapshot(
            ManagedHeapBytes: GC.GetTotalMemory(forceFullCollection: false),
            WorkingSetBytes: process.WorkingSet64,
            PrivateMemoryBytes: process.PrivateMemorySize64,
            Gen0Collections: GC.CollectionCount(0),
            Gen1Collections: GC.CollectionCount(1),
            Gen2Collections: GC.CollectionCount(2));
    }
}