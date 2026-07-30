namespace GcsZipStreamingPoc.Models;

public sealed record ZipOfZipsRequest
{
    public required string SourceBucket { get; init; }

    public required string DestinationBucket { get; init; }

    public required string DestinationObjectName { get; init; }

    public required IReadOnlyList<string> SourceObjectNames { get; init; }
}