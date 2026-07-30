using Google.Cloud.Storage.V1;
using GcsZipStreamingPoc.Models;
using GcsZipStreamingPoc.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddSingleton(StorageClient.Create());
builder.Services.AddScoped<GcsZipEnvelopeService>();

builder.Logging.ClearProviders();
builder.Logging.AddConsole();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();

app.MapPost("/zip-of-zips", async (
    ZipOfZipsRequest request,
    GcsZipEnvelopeService service,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(request.SourceBucket))
    {
        return Results.BadRequest("SourceBucket is required.");
    }

    if (string.IsNullOrWhiteSpace(request.DestinationBucket))
    {
        return Results.BadRequest("DestinationBucket is required.");
    }

    if (string.IsNullOrWhiteSpace(request.DestinationObjectName))
    {
        return Results.BadRequest("DestinationObjectName is required.");
    }

    if (request.SourceObjectNames is null || request.SourceObjectNames.Count == 0)
    {
        return Results.BadRequest("At least one source object is required.");
    }

    var result = await service.CreateZipOfZipsAsync(request, cancellationToken);

    return Results.Ok(result);
});

app.Logger.LogInformation("APP_STARTED_LOG_TEST");

app.Run();