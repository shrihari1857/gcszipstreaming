namespace GcsZipStreamingPoc.Models;

public sealed record ZipOfZipsResult
{
    public required string DestinationUri { get; init; }

    public required int EntryCount { get; init; }

    public required ulong TotalSourceBytesFromMetadata { get; init; }

    public required long UploadedBytesReportedByClient { get; init; }

    public required long ManagedHeapDeltaBytes { get; init; }

    public required long WorkingSetDeltaBytes { get; init; }

    public required long PrivateMemoryDeltaBytes { get; init; }
}