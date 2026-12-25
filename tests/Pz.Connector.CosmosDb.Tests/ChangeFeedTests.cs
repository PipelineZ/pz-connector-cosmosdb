using Apache.Arrow;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.CosmosDb.Tests;

public sealed class ChangeFeedConfigTests
{
    private static (CosmosDatasetConfig? Config, List<string> Errors) Parse(params (string Key, object? Value)[] options)
    {
        var errors = new List<string>();
        return (CosmosDatasetConfig.Parse(new DatasetSpec("cosmosdb", "c", options.ToDictionary(o => o.Key, o => o.Value)), errors), errors);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData("true", true)]
    [InlineData(false, false)]
    public void Change_feed_takes_a_boolean(object value, bool expected) => Assert.Equal(expected, Parse(("change_feed", value)).Config!.ChangeFeed);

    [Fact]
    public void Change_feed_is_refused_with_what_it_cannot_honour()
    {
        Assert.Contains("remove 'query'", Assert.Single(Parse(("change_feed", true), ("query", "SELECT * FROM c")).Errors));
        Assert.Contains("remove 'partitions'", Assert.Single(Parse(("change_feed", true), ("partitions", 2)).Errors));
        Assert.Contains("'change_feed' must be true or false", Assert.Single(Parse(("change_feed", "yes")).Errors));
        Assert.Empty(Parse(("change_feed", false), ("query", "SELECT * FROM c")).Errors);
    }
}

[Collection("cosmosdb")]
[Trait("Category", "Docker")]
public sealed class ChangeFeedFacts(CosmosFixture cosmos)
{
    private static DatasetSpec Spec(string container, string? position = null, int pageSize = 2) => new("cosmosdb", container, new Dictionary<string, object?>
    {
        ["change_feed"] = true,
        ["page_size"] = pageSize,
        ["fields"] = new Dictionary<string, object?> { ["id"] = "string", ["n"] = "int64" },
    }) { PriorSyncState = position };

    private static string Doc(int id, int n) => $$"""{"id":"{{id}}","n":{{n}}}""";

    private async Task<(List<(string Id, long N)> Rows, string? Position)> ReadAsync(DatasetSpec spec)
    {
        await using var source = await ((ISourceConnector)new CosmosConnector()).OpenAsync(new ConnectorConfig(cosmos.ConnectionConfig()), default);
        Assert.Equal(NaturalReadShape.Feed, ((INaturalReadShapeSource)source).GetNaturalReadShape(spec));
        var partition = Assert.Single(await source.PlanReadAsync(spec, ReadHints.None, default));
        var state = Assert.IsAssignableFrom<ISyncStatePartition>(partition);
        Assert.False(state.TryGetSyncStateCandidate(out _)); // nothing to save before the read is complete
        var rows = new List<(string, long)>();
        await foreach (var batch in partition.ReadAsync(BatchOptions.Default, default))
        {
            for (var i = 0; i < batch.Length; i++)
            {
                rows.Add((((StringArray)batch.Column(0)).GetString(i), ((Int64Array)batch.Column(1)).GetValue(i)!.Value));
            }

            batch.Dispose();
        }

        return (rows, state.TryGetSyncStateCandidate(out var position) ? position : null);
    }

    [SkippableFact]
    public async Task Each_run_reads_what_changed_since_the_last()
    {
        DockerFacts.SkipUnlessDocker();
        var name = await cosmos.SeedAsync(Enumerable.Range(0, 7).Select(i => Doc(i, i)));

        var first = await ReadAsync(Spec(name));
        Assert.Equal(Enumerable.Range(0, 7).Select(i => ($"{i}", (long)i)), first.Rows.Order());

        var idle = await ReadAsync(Spec(name, first.Position));
        Assert.Empty(idle.Rows);

        await cosmos.UpsertAsync(cosmos.Db.GetContainer(name), [Doc(3, 33), Doc(9, 9)]);
        var next = await ReadAsync(Spec(name, idle.Position));
        Assert.Equal([("3", 33L), ("9", 9L)], next.Rows.Order());

        // The engine keeps the old position when a run fails, and then reads the same changes again.
        Assert.Equal(next.Rows.Order(), (await ReadAsync(Spec(name, idle.Position))).Rows.Order());
    }

    [SkippableFact]
    public async Task An_empty_container_still_gives_a_position_to_go_on_from()
    {
        DockerFacts.SkipUnlessDocker();
        var name = await cosmos.SeedAsync([]);
        var (rows, position) = await ReadAsync(Spec(name));
        Assert.Empty(rows);
        Assert.False(string.IsNullOrEmpty(position));

        await cosmos.UpsertAsync(cosmos.Db.GetContainer(name), [Doc(1, 1)]);
        Assert.Equal([("1", 1L)], (await ReadAsync(Spec(name, position))).Rows);
    }

    /// <summary>One document a page, rewritten without a pause: such a feed never reports its end.</summary>
    [SkippableFact]
    public async Task A_container_that_never_rests_does_not_keep_the_read_going()
    {
        DockerFacts.SkipUnlessDocker();
        var name = await cosmos.SeedAsync([Doc(0, 0)]);
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var writer = Task.Run(async () =>
        {
            for (var n = 1; !stop.IsCancellationRequested; n++)
            {
                await cosmos.UpsertAsync(cosmos.Db.GetContainer(name), Enumerable.Range(0, 20).Select(i => Doc((n * 20) + i, n)));
            }
        });

        var (rows, position) = await ReadAsync(Spec(name, pageSize: 1)).WaitAsync(TimeSpan.FromSeconds(50));
        await stop.CancelAsync();
        await writer;

        Assert.NotNull(position);
        var rest = await ReadAsync(Spec(name, position, pageSize: 1000));
        var written = (await cosmos.AllAsync(name)).Select(d => d.GetProperty("id").GetString()!);
        Assert.Equal(written.Order(), rows.Concat(rest.Rows).Select(r => r.Id).Distinct().Order());
    }

    [SkippableFact]
    public async Task A_position_the_container_does_not_know_says_how_to_start_over()
    {
        DockerFacts.SkipUnlessDocker();
        var name = await cosmos.SeedAsync([Doc(1, 1)]);
        var ex = await Assert.ThrowsAsync<PzConnectorException>(() => ReadAsync(Spec(name, "not a position")));
        Assert.Contains("--full-refresh", ex.Message);
        Assert.False(ex.IsTransient);
    }

    [SkippableFact]
    public async Task A_read_without_the_option_stays_a_full_read()
    {
        DockerFacts.SkipUnlessDocker();
        await using var source = await ((ISourceConnector)new CosmosConnector()).OpenAsync(new ConnectorConfig(cosmos.ConnectionConfig()), default);
        var spec = new DatasetSpec("cosmosdb", "any", new Dictionary<string, object?>());
        Assert.Equal(NaturalReadShape.Full, ((INaturalReadShapeSource)source).GetNaturalReadShape(spec));
    }
}
