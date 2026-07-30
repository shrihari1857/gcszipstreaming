using System.IO.Compression;
using System.IO.Pipelines;
using Google.Apis.Download;
using Google.Apis.Upload;
using Google.Cloud.Storage.V1;
using GcsZipStreamingPoc.Models;

namespace GcsZipStreamingPoc.Services;

public sealed class GcsZipEnvelopeService
{
    private const ulong MaxSingleEntryBytesForThisPoc = uint.MaxValue;

    private const long PipePauseWriterThresholdBytes = 8L * 1024 * 1024;
    private const long PipeResumeWriterThresholdBytes = 4L * 1024 * 1024;
    private const long ProgressLogIntervalBytes = 128L * 1024 * 1024;

    private readonly StorageClient _storageClient;
    private readonly ILogger<GcsZipEnvelopeService> _logger;

    public GcsZipEnvelopeService(
        StorageClient storageClient,
        ILogger<GcsZipEnvelopeService> logger)
    {
        _storageClient = storageClient;
        _logger = logger;
    }

    public async Task<ZipOfZipsResult> CreateZipOfZipsAsync(
        ZipOfZipsRequest request,
        CancellationToken cancellationToken)
    {
        var startMemory = MemorySnapshot.Capture();

        _logger.LogInformation(
            "ZIP_POC_BEGIN SourceBucket={SourceBucket} DestinationBucket={DestinationBucket} DestinationObjectName={DestinationObjectName} EntryCount={EntryCount} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes}",
            request.SourceBucket,
            request.DestinationBucket,
            request.DestinationObjectName,
            request.SourceObjectNames.Count,
            startMemory.ManagedHeapBytes,
            startMemory.WorkingSetBytes,
            startMemory.PrivateMemoryBytes);

        var pipe = new Pipe(new PipeOptions(
            pauseWriterThreshold: PipePauseWriterThresholdBytes,
            resumeWriterThreshold: PipeResumeWriterThresholdBytes));

        await using var uploadReadStream = pipe.Reader.AsStream(leaveOpen: true);
        await using var zipWriteStream = pipe.Writer.AsStream(leaveOpen: true);

        _logger.LogInformation(
            "ZIP_POC_PIPE_CREATED PauseWriterThresholdBytes={PauseWriterThresholdBytes} ResumeWriterThresholdBytes={ResumeWriterThresholdBytes}",
            PipePauseWriterThresholdBytes,
            PipeResumeWriterThresholdBytes);

        _logger.LogInformation(
            "ZIP_POC_STREAM_CAPABILITIES ZipWriteStreamCanWrite={CanWrite} ZipWriteStreamCanRead={CanRead} ZipWriteStreamCanSeek={CanSeek}",
            zipWriteStream.CanWrite,
            zipWriteStream.CanRead,
            zipWriteStream.CanSeek);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        long uploadedBytesReportedByClient = 0;

        var uploadProgress = new Progress<IUploadProgress>(progress =>
        {
            if (progress.Status == UploadStatus.Uploading)
            {
                uploadedBytesReportedByClient = progress.BytesSent;
            }
        });

        var uploadTask = Task.Run(async () =>
        {
            try
            {
                var memory = MemorySnapshot.Capture();

                _logger.LogInformation(
                    "ZIP_POC_UPLOAD_BEGIN Destination=gs://{DestinationBucket}/{DestinationObjectName} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes}",
                    request.DestinationBucket,
                    request.DestinationObjectName,
                    memory.ManagedHeapBytes,
                    memory.WorkingSetBytes,
                    memory.PrivateMemoryBytes);

                var uploadedObject = await _storageClient.UploadObjectAsync(
                    bucket: request.DestinationBucket,
                    objectName: request.DestinationObjectName,
                    contentType: "application/zip",
                    source: uploadReadStream,
                    cancellationToken: linkedCts.Token,
                    progress: uploadProgress);

                memory = MemorySnapshot.Capture();

                _logger.LogInformation(
                    "ZIP_POC_UPLOAD_END Destination=gs://{DestinationBucket}/{DestinationObjectName} UploadedBytesReportedByClient={UploadedBytesReportedByClient} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes}",
                    request.DestinationBucket,
                    request.DestinationObjectName,
                    uploadedBytesReportedByClient,
                    memory.ManagedHeapBytes,
                    memory.WorkingSetBytes,
                    memory.PrivateMemoryBytes);

                return uploadedObject;
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "ZIP_POC_UPLOAD_FAILED Destination=gs://{DestinationBucket}/{DestinationObjectName}",
                    request.DestinationBucket,
                    request.DestinationObjectName);

                linkedCts.Cancel();
                throw;
            }
        }, CancellationToken.None);

        ulong totalSourceBytesFromMetadata = 0;
        Exception? writerException = null;

        try
        {
            using (var archive = new ZipArchive(
                zipWriteStream,
                ZipArchiveMode.Create,
                leaveOpen: true))
            {
                foreach (var sourceObjectName in request.SourceObjectNames)
                {
                    linkedCts.Token.ThrowIfCancellationRequested();

                    var sourceObject = await _storageClient.GetObjectAsync(
                        bucket: request.SourceBucket,
                        objectName: sourceObjectName,
                        cancellationToken: linkedCts.Token);

                    var sourceSize = sourceObject.Size ?? 0UL;

                    if (sourceSize > MaxSingleEntryBytesForThisPoc)
                    {
                        throw new InvalidOperationException(
                            $"Source object gs://{request.SourceBucket}/{sourceObjectName} is {sourceSize:N0} bytes. " +
                            "This POC assumes each individual ZIP is less than 4 GB.");
                    }

                    totalSourceBytesFromMetadata += sourceSize;

                    var entryName = ToSafeZipEntryName(sourceObjectName);

                    var beforeEntryMemory = MemorySnapshot.Capture();

                    _logger.LogInformation(
                        "ZIP_POC_ENTRY_BEGIN Source=gs://{SourceBucket}/{SourceObjectName} EntryName={EntryName} SourceSizeBytes={SourceSizeBytes} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes}",
                        request.SourceBucket,
                        sourceObjectName,
                        entryName,
                        sourceSize,
                        beforeEntryMemory.ManagedHeapBytes,
                        beforeEntryMemory.WorkingSetBytes,
                        beforeEntryMemory.PrivateMemoryBytes);

                    long downloadedBytesForEntry = 0;
                    long lastDownloadProgressLog = 0;

                    var downloadProgress = new Progress<IDownloadProgress>(progress =>
                    {
                        if (progress.Status == DownloadStatus.Downloading)
                        {
                            downloadedBytesForEntry = progress.BytesDownloaded;

                            if (progress.BytesDownloaded - lastDownloadProgressLog >= ProgressLogIntervalBytes)
                            {
                                lastDownloadProgressLog = progress.BytesDownloaded;

                                var memory = MemorySnapshot.Capture();

                                _logger.LogInformation(
                                    "ZIP_POC_DOWNLOAD_PROGRESS Source=gs://{SourceBucket}/{SourceObjectName} DownloadedBytes={DownloadedBytes} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes}",
                                    request.SourceBucket,
                                    sourceObjectName,
                                    progress.BytesDownloaded,
                                    memory.ManagedHeapBytes,
                                    memory.WorkingSetBytes,
                                    memory.PrivateMemoryBytes);
                            }
                        }
                    });

                    var entry = archive.CreateEntry(
                        entryName,
                        CompressionLevel.NoCompression);

                    await using (var entryStream = entry.Open())
                    {
                        await _storageClient.DownloadObjectAsync(
                            bucket: request.SourceBucket,
                            objectName: sourceObjectName,
                            destination: entryStream,
                            cancellationToken: linkedCts.Token,
                            progress: downloadProgress);
                    }

                    var afterEntryMemory = MemorySnapshot.Capture();

                    _logger.LogInformation(
                        "ZIP_POC_ENTRY_END Source=gs://{SourceBucket}/{SourceObjectName} EntryName={EntryName} SourceSizeBytes={SourceSizeBytes} DownloadedBytesForEntry={DownloadedBytesForEntry} ManagedHeapBytes={ManagedHeapBytes} WorkingSetBytes={WorkingSetBytes} PrivateMemoryBytes={PrivateMemoryBytes} ManagedHeapDeltaFromEntryStart={ManagedHeapDeltaFromEntryStart} WorkingSetDeltaFromEntryStart={WorkingSetDeltaFromEntryStart}",
                        request.SourceBucket,
                        sourceObjectName,
                        entryName,
                        sourceSize,
                        downloadedBytesForEntry,
                        afterEntryMemory.ManagedHeapBytes,
                        afterEntryMemory.WorkingSetBytes,
                        afterEntryMemory.PrivateMemoryBytes,
                        afterEntryMemory.ManagedHeapBytes - beforeEntryMemory.ManagedHeapBytes,
                        afterEntryMemory.WorkingSetBytes - beforeEntryMemory.WorkingSetBytes);
                }
            }

            await zipWriteStream.FlushAsync(linkedCts.Token);
        }
        catch (Exception ex)
        {
            writerException = ex;
            linkedCts.Cancel();

            _logger.LogError(
                ex,
                "ZIP_POC_ZIP_CREATION_FAILED Destination=gs://{DestinationBucket}/{DestinationObjectName}",
                request.DestinationBucket,
                request.DestinationObjectName);

            throw;
        }
        finally
        {
            await pipe.Writer.CompleteAsync(writerException);
        }

        await uploadTask;

        var endMemory = MemorySnapshot.Capture();

        _logger.LogInformation(
            "ZIP_POC_END Destination=gs://{DestinationBucket}/{DestinationObjectName} EntryCount={EntryCount} TotalSourceBytesFromMetadata={TotalSourceBytesFromMetadata} UploadedBytesReportedByClient={UploadedBytesReportedByClient} ManagedHeapDeltaBytes={ManagedHeapDeltaBytes} WorkingSetDeltaBytes={WorkingSetDeltaBytes} PrivateMemoryDeltaBytes={PrivateMemoryDeltaBytes} Gen0CollectionsDelta={Gen0CollectionsDelta} Gen1CollectionsDelta={Gen1CollectionsDelta} Gen2CollectionsDelta={Gen2CollectionsDelta}",
            request.DestinationBucket,
            request.DestinationObjectName,
            request.SourceObjectNames.Count,
            totalSourceBytesFromMetadata,
            uploadedBytesReportedByClient,
            endMemory.ManagedHeapBytes - startMemory.ManagedHeapBytes,
            endMemory.WorkingSetBytes - startMemory.WorkingSetBytes,
            endMemory.PrivateMemoryBytes - startMemory.PrivateMemoryBytes,
            endMemory.Gen0Collections - startMemory.Gen0Collections,
            endMemory.Gen1Collections - startMemory.Gen1Collections,
            endMemory.Gen2Collections - startMemory.Gen2Collections);

        return new ZipOfZipsResult
        {
            DestinationUri = $"gs://{request.DestinationBucket}/{request.DestinationObjectName}",
            EntryCount = request.SourceObjectNames.Count,
            TotalSourceBytesFromMetadata = totalSourceBytesFromMetadata,
            UploadedBytesReportedByClient = uploadedBytesReportedByClient,
            ManagedHeapDeltaBytes = endMemory.ManagedHeapBytes - startMemory.ManagedHeapBytes,
            WorkingSetDeltaBytes = endMemory.WorkingSetBytes - startMemory.WorkingSetBytes,
            PrivateMemoryDeltaBytes = endMemory.PrivateMemoryBytes - startMemory.PrivateMemoryBytes
        };
    }

    private static string ToSafeZipEntryName(string objectName)
    {
        var normalized = objectName
            .Replace('\\', '/')
            .TrimStart('/');

        var safeParts = normalized
            .Split('/', StringSplitOptions.RemoveEmptyEntries)
            .Where(part => part != "." && part != "..");

        var safeName = string.Join('/', safeParts);

        return string.IsNullOrWhiteSpace(safeName)
            ? $"entry-{Guid.NewGuid():N}.zip"
            : safeName;
    }
}