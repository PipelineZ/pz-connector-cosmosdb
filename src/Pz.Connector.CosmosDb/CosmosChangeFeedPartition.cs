using System.Globalization;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Logging;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.CosmosDb;

/// <summary>A container's change feed in latest-version mode: every document created or changed since the
/// position saved by the last run, or every document when there is none. The position is the service's own
/// continuation token, which covers all feed ranges at once and survives partition splits, so the read is
/// one pz partition. The engine saves it only after the run's writes have succeeded, so a failed run reads
/// the same changes again.
///
/// The feed ends at the first <c>NotModified</c>. A container written to faster than it is read would never
/// say that, so the read also stops after a run of pages that hold nothing but documents written since it
/// began; the token keeps the place, and the next run goes on from there.</summary>
internal sealed class CosmosChangeFeedPartition(
    CosmosConnectionConfig connection, Container container, CosmosDatasetConfig dataset, ColumnPlan plan,
    DatasetSpec spec, ILogger logger) : IDatasetPartition, ISyncStatePartition
{
    internal const int MaxNewPages = 100;

    private readonly CosmosPages _pages = new(connection);
    private string? _token;

    public bool TryGetSyncStateCandidate(out string? candidate) => (candidate = _token) is not null;

    public async IAsyncEnumerable<RecordBatch> ReadAsync(BatchOptions options, [EnumeratorCancellation] CancellationToken ct)
    {
        _token = null;
        var resumed = spec.PriorSyncState is not null;
        var context = $"dataset '{spec.Dataset}': reading the change feed of '{dataset.Container}'"
            + (resumed ? " (if the container was recreated, the saved position no longer fits it: run once with --full-refresh)" : "");
        var start = resumed ? ChangeFeedStartFrom.ContinuationToken(spec.PriorSyncState) : ChangeFeedStartFrom.Beginning();
        var builder = new DocumentBatchBuilder(plan, options, spec.Dataset, connection.Redactor);
        var stats = ConnectorStats.Current;
        using var iterator = container.GetChangeFeedStreamIterator(
            start, ChangeFeedMode.LatestVersion, new ChangeFeedRequestOptions { PageSizeHint = dataset.PageSize });
        long? began = null;
        string? position = null;
        var newPages = 0;
        var pages = 0L;
        var rows = 0L;
        while (newPages < MaxNewPages)
        {
            ct.ThrowIfCancellationRequested();
            using var page = await _pages.NextAsync(iterator, context, stats, ct).ConfigureAwait(false);
            position = page.ContinuationToken;
            if (page.StatusCode == HttpStatusCode.NotModified)
            {
                break;
            }

            pages++;
            began ??= ServerTime(page);
            using var document = await _pages.ParseAsync(page, context, ct).ConfigureAwait(false);
            var oldest = long.MaxValue;
            foreach (var item in _pages.Documents(document, context))
            {
                oldest = Math.Min(oldest, item.TryGetProperty("_ts", out var ts) && ts.TryGetInt64(out var seconds) ? seconds : 0);
                builder.Append(item);
                rows++;
                if (builder.TryTakeBatch(out var batch))
                {
                    yield return batch!;
                }
            }

            // An empty page says nothing either way.
            newPages = oldest == long.MaxValue ? newPages : oldest > began ? newPages + 1 : 0;
        }

        if (builder.Flush() is { } tail)
        {
            yield return tail;
        }

        _token = position;
        logger.LogDebug("cosmosdb: dataset {Dataset}: {Rows} changed document(s) in {Pages} page(s)", spec.Dataset, rows, pages);
    }

    /// <summary>The service's clock, which <c>_ts</c> is taken from, or this machine's when the response has
    /// none. A clock that is off can only end the read early, and the next run goes on from there.</summary>
    private static long ServerTime(ResponseMessage page) =>
        (DateTimeOffset.TryParse(page.Headers["Date"], CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var now)
            ? now : DateTimeOffset.UtcNow).ToUnixTimeSeconds();
}
