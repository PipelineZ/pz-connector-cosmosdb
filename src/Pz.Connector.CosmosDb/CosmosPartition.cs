using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Logging;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.CosmosDb;

/// <summary>One pz partition: one or more feed ranges read one after another, each through the
/// query's own continuation. Every page is parsed straight from the response stream; the
/// <c>Documents</c> array is the only thing read. A non-success page is classified by status
/// (410 -- the range split or moved -- is transient, and the engine's retry re-plans the ranges).
/// Cancellation is observed per page; a cancelled call is rethrown as cancellation, never
/// classified as a transient failure.</summary>
internal sealed class CosmosPartition(
    CosmosConnectionConfig connection, Container container, CosmosDatasetConfig dataset, ColumnPlan plan,
    QueryDefinition query, IReadOnlyList<FeedRange> ranges, DatasetSpec spec, ILogger logger) : IDatasetPartition
{
    private readonly CosmosPages _pages = new(connection);

    public async IAsyncEnumerable<RecordBatch> ReadAsync(BatchOptions options, [EnumeratorCancellation] CancellationToken ct)
    {
        var context = $"dataset '{spec.Dataset}': reading '{dataset.Container}'";
        var builder = new DocumentBatchBuilder(plan, options, spec.Dataset, connection.Redactor);
        var requestOptions = new QueryRequestOptions { MaxItemCount = dataset.PageSize };
        // Captured here: the iterator may resume on a thread whose ambient context is not this operation's.
        var stats = ConnectorStats.Current;
        var pages = 0L;
        var rows = 0L;
        foreach (var range in ranges)
        {
            using var iterator = container.GetItemQueryStreamIterator(range, query, null, requestOptions);
            while (iterator.HasMoreResults)
            {
                ct.ThrowIfCancellationRequested();
                using var page = await _pages.NextAsync(iterator, context, stats, ct).ConfigureAwait(false);
                pages++;
                using var document = await _pages.ParseAsync(page, context, ct).ConfigureAwait(false);
                foreach (var item in _pages.Documents(document, context))
                {
                    builder.Append(item);
                    rows++;
                    if (builder.TryTakeBatch(out var batch))
                    {
                        yield return batch!;
                    }
                }
            }
        }

        if (builder.Flush() is { } tail)
        {
            yield return tail;
        }

        logger.LogDebug("cosmosdb: dataset {Dataset}: {Rows} documents in {Pages} pages over {Ranges} feed range(s)", spec.Dataset, rows, pages, ranges.Count);
    }
}
