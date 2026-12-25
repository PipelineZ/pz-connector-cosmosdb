using System.Net;
using System.Text.Json;
using Microsoft.Azure.Cosmos;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.CosmosDb;

/// <summary>Fetching and parsing one response page, shared by the query and the change feed read.</summary>
internal sealed class CosmosPages(CosmosConnectionConfig connection)
{
    public JsonElement.ArrayEnumerator Documents(JsonDocument page, string context) =>
        page.RootElement.TryGetProperty("Documents", out var documents)
            ? documents.EnumerateArray()
            : throw CosmosErrors.Fatal($"{context}: the response carried no 'Documents' array", connection.Redactor);

    /// <summary>The page body, classified like every other failure: a truncated or non-JSON
    /// response is the service's text reaching us, so it goes through the redactor and the
    /// connector prefix rather than out as a raw <see cref="JsonException"/>.</summary>
    public async Task<JsonDocument> ParseAsync(ResponseMessage page, string context, CancellationToken ct)
    {
        try
        {
            return await JsonDocument.ParseAsync(page.Content, cancellationToken: ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw CosmosErrors.Wrap(ex, connection.Redactor, context);
        }
    }

    /// <summary>The next page, or the change feed's <c>NotModified</c>; every other failure is thrown.</summary>
    public async Task<ResponseMessage> NextAsync(FeedIterator iterator, string context, IConnectorStats stats, CancellationToken ct)
    {
        ResponseMessage page;
        try
        {
            page = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (ex is CosmosException cosmos)
            {
                CosmosStats.ReportThrottle(cosmos, stats);
            }

            throw CosmosErrors.Wrap(ex, connection.Redactor, context);
        }

        CosmosStats.Report(page, 0, stats);
        if (!page.IsSuccessStatusCode && page.StatusCode != HttpStatusCode.NotModified)
        {
            var failure = CosmosErrors.FromResponse(page, connection.Redactor, context);
            page.Dispose();
            throw failure;
        }

        return page;
    }
}
