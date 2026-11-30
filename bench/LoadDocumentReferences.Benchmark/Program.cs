using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace LoadDocumentReferences.Benchmark;

// Measures what one write to a document loaded by LoadDocument costs an index,
// with and without Indexing.CompareLoadedFieldsOnReferenceChange.
//
// usage: LoadDocumentReferences.Benchmark [Corax|Lucene] [orders] [runs] [comparing-first|storage-only]
public static class Program
{
    public static void Main(string[] args)
    {
        var engine = args.Length > 0 ? args[0] : "Corax";
        var orders = args.Length > 1 ? int.Parse(args[1]) : 200_000;
        var runs = args.Length > 2 ? int.Parse(args[2]) : 3;
        var comparingFirst = args.Length > 3 && args[3] == "comparing-first";
        var storageOnly = args.Length > 3 && args[3] == "storage-only";

        var results = new StringBuilder();
        results.AppendLine($"engine: {engine}, orders: {orders:#,#}, runs per case: {runs}, {RuntimeInfo()}");

        // the first run in the process pays for the server startup and JIT
        if (storageOnly == false)
            Run(compareLoadedFields: false, Math.Min(orders, 5_000), runsCount: 1, new StringBuilder());

        foreach (var compareLoadedFields in comparingFirst ? new[] { true, false } : new[] { false, true })
            Run(compareLoadedFields, orders, runs, results);

        void Run(bool compareLoadedFields, int ordersCount, int runsCount, StringBuilder output)
        {
            var harness = new Harness();
            try
            {
                harness.Run(engine, ordersCount, runsCount, compareLoadedFields, storageOnly, output);
            }
            finally
            {
                harness.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }

        Console.WriteLine();
        Console.WriteLine(results);

        File.WriteAllText($"results-{engine}-{orders}.md", results.ToString());
    }

    private static string RuntimeInfo()
    {
#if DEBUG
        const string configuration = "Debug";
#else
        const string configuration = "Release";
#endif
        return $"{configuration}, {Environment.ProcessorCount} cores, .NET {Environment.Version}";
    }
}

public class Harness : RavenTestBase
{
    private const string IndexName = "Orders/ByCustomer";
    private const int WordsInProfile = 600;

    private static readonly TimeSpan Timeout = TimeSpan.FromMinutes(60);
    private static readonly int[] Referrers = { 100, 1_000, 10_000, 100_000 };

    private IDocumentStore _store;

    // ConsoleTestOutputHelper marks the RavenTestBase instance as running outside of xUnit
    public Harness() : base(new ConsoleTestOutputHelper())
    {
    }

    public void Run(string engine, int orders, int runs, bool compareLoadedFields, bool storageOnly, StringBuilder results)
    {
        var mode = compareLoadedFields ? "comparing loaded fields" : "regular";
        Log($"--- {engine}, {mode} ---");

        _store = GetDocumentStore(new Options
        {
            RunInMemory = false,
            Path = NewDataPath(),
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Indexing.StaticIndexingEngineType)] = engine
        });

        var referrers = Referrers.Where(x => x <= orders / 2).ToArray();
        var documents = Seed(orders, referrers);

        var sw = Stopwatch.StartNew();
        new Orders_ByCustomer(compareLoadedFields).Execute(_store);
        WaitForNonStale();
        var initialIndexing = sw.Elapsed;

        results.AppendLine();
        results.AppendLine($"## {mode}");
        results.AppendLine();
        results.AppendLine($"initial indexing of {orders:#,#} orders ({documents.Customers:#,#} customers): {initialIndexing.TotalSeconds:0.0} s, index data file: {IndexDataFileSize() / 1024.0 / 1024.0:#,#} MB");
        results.AppendLine();
        AppendStorageReport(results);

        if (storageOnly)
            return;

        results.AppendLine();
        results.AppendLine("| case | orders referring to the written customer | orders indexed again | index stale for (median, range) | allocated by the indexing thread (managed / unmanaged) |");
        results.AppendLine("| --- | --- | --- | --- | --- |");

        Measure("write to a field the index doesn't read", 0, customer => customer.Notes = Guid.NewGuid().ToString(), CustomerWithoutOrders);

        foreach (var count in referrers)
            Measure("write to a field the index doesn't read", count, customer => customer.Notes = Guid.NewGuid().ToString());

        Measure("write to a field the index doesn't read", 1, customer => customer.Notes = Guid.NewGuid().ToString(), CustomerOfSingleOrder);

        MeasureMetadataWrite(referrers.Last());

        foreach (var count in referrers)
            Measure("write to a field the index reads", count, customer => customer.Country = customer.Country == "PL" ? "DE" : "PL");

        Measure("write to a field the index doesn't read, after the above", referrers.Last(), customer => customer.Notes = Guid.NewGuid().ToString());

        void Measure(string name, int count, Action<Customer> change, string id = null)
        {
            id ??= CustomerWithOrders(count);

            Report(name, count, () =>
            {
                using (var session = _store.OpenSession())
                {
                    change(session.Load<Customer>(id));
                    session.SaveChanges();
                }
            });
        }

        void MeasureMetadataWrite(int count)
        {
            Report("write to metadata only", count, () =>
            {
                using (var session = _store.OpenSession())
                {
                    var customer = session.Load<Customer>(CustomerWithOrders(count));
                    session.Advanced.GetMetadataFor(customer)["Reviewed"] = Guid.NewGuid().ToString();
                    session.SaveChanges();
                }
            });
        }

        void Report(string name, int count, Action write)
        {
            var durations = new List<double>();
            long attempts = 0, managed = 0, unmanaged = 0;

            for (var i = 0; i < runs; i++)
            {
                var attemptsBefore = GetMapReferenceAttempts();
                var started = DateTime.UtcNow;

                write();

                var stale = Stopwatch.StartNew();
                WaitForNonStale();
                durations.Add(stale.Elapsed.TotalSeconds);

                attempts = GetMapReferenceAttempts() - attemptsBefore;

                managed = unmanaged = 0;
                foreach (var batch in _store.Maintenance.Send(new GetIndexPerformanceStatisticsOperation(new[] { IndexName }))[0].Performance)
                {
                    if (batch.Started < started)
                        continue;

                    managed += batch.AllocatedManagedBytes?.SizeInBytes ?? 0;
                    unmanaged += batch.AllocatedUnmanagedBytes?.SizeInBytes ?? 0;
                }
            }

            durations.Sort();

            var line = $"| {name} | {count:#,0} | {attempts:#,0} | {durations[durations.Count / 2]:0.000} s ({durations[0]:0.000} to {durations[^1]:0.000}) | {Format(managed)} / {Format(unmanaged)} |";
            results.AppendLine(line);
            Log(line);
        }
    }

    private static string Format(long bytes)
    {
        if (bytes >= 1024L * 1024 * 1024)
            return $"{bytes / 1024.0 / 1024 / 1024:0.00} GB";

        if (bytes >= 1024 * 1024)
            return $"{bytes / 1024.0 / 1024:0.0} MB";

        return $"{bytes / 1024.0:0} KB";
    }

    private const string CustomerWithoutOrders = "customers/without-orders";

    private const string CustomerOfSingleOrder = "customers/single/0";

    private static string CustomerWithOrders(int count) => "customers/with-orders/" + count;

    private (int Customers, int Orders) Seed(int orders, int[] referrers)
    {
        var random = new Random(357);
        var words = Enumerable.Range(0, 5_000).Select(_ => Word(random)).ToArray();
        var customers = 0;
        var stored = 0;

        var sw = Stopwatch.StartNew();

        using (var bulk = _store.BulkInsert())
        {
            bulk.Store(NewCustomer(), CustomerWithoutOrders);
            customers++;

            foreach (var count in referrers)
            {
                var id = CustomerWithOrders(count);
                bulk.Store(NewCustomer(), id);
                customers++;

                for (var i = 0; i < count; i++)
                    bulk.Store(new Order { CustomerId = id, Total = random.Next(1, 1000) }, $"orders/{stored++}");
            }

            // every other order has its own customer
            for (var i = 0; stored < orders; i++)
            {
                var id = "customers/single/" + i;
                bulk.Store(NewCustomer(), id);
                customers++;

                bulk.Store(new Order { CustomerId = id, Total = random.Next(1, 1000) }, $"orders/{stored++}");
            }
        }

        Log($"stored {customers:#,#} customers and {stored:#,#} orders in {sw.Elapsed.TotalSeconds:0.0} s");

        return (customers, stored);

        Customer NewCustomer()
        {
            var profile = new StringBuilder();
            for (var i = 0; i < WordsInProfile; i++)
                profile.Append(words[random.Next(words.Length)]).Append(' ');

            return new Customer { Country = "PL", Notes = "notes", Profile = profile.ToString() };
        }

        static string Word(Random random)
        {
            var chars = new char[random.Next(3, 11)];
            for (var i = 0; i < chars.Length; i++)
                chars[i] = (char)('a' + random.Next(26));

            return new string(chars);
        }
    }

    private IndexStats GetStats() => _store.Maintenance.Send(new GetIndexStatisticsOperation(IndexName));

    private long GetMapReferenceAttempts()
    {
        // the counter can be updated a moment after the index stopped being stale
        var attempts = GetStats().MapReferenceAttempts ?? 0;

        while (true)
        {
            Thread.Sleep(100);

            var current = GetStats().MapReferenceAttempts ?? 0;
            if (current == attempts)
                return attempts;

            attempts = current;
        }
    }

    private void WaitForNonStale()
    {
        var sw = Stopwatch.StartNew();

        while (true)
        {
            var stats = GetStats();
            if (stats.IsStale == false)
                return;

            if (stats.State == IndexState.Error || sw.Elapsed > Timeout)
                throw new InvalidOperationException($"Index is {stats.State} and stale after {sw.Elapsed}");

            Thread.Sleep(1);
        }
    }

    // trees that keep what LoadDocument needs: the existing references and, when the loaded fields are compared, their hashes
    private void AppendStorageReport(StringBuilder results)
    {
        var url = $"{_store.Urls[0]}/databases/{_store.Database}/debug/storage/environment/report?name={Uri.EscapeDataString(IndexName)}&type=Index&details=true";
        string json;
        using (var response = _store.GetRequestExecutor().HttpClient.GetAsync(url).GetAwaiter().GetResult())
        {
            json = response.Content.ReadAsStringAsync().GetAwaiter().GetResult();

            if (response.IsSuccessStatusCode == false)
            {
                results.AppendLine($"storage report failed with {(int)response.StatusCode}: {json.Substring(0, Math.Min(json.Length, 1500))}");
                return;
            }
        }

        var trees = new List<(string Name, long Entries, long Allocated, long Used)>();
        long allTrees = 0;

        using (var document = JsonDocument.Parse(json))
            Collect(document.RootElement);

        results.AppendLine("| tree | entries | allocated | used |");
        results.AppendLine("| --- | --- | --- | --- |");

        foreach (var (name, entries, allocated, used) in trees.OrderBy(x => x.Name, StringComparer.Ordinal))
        {
            if (name.StartsWith("&") || name.StartsWith("#") || name == "References" || name == "LoadedDocumentFields")
                results.AppendLine($"| {name} | {entries:#,0} | {Format(allocated)} | {Format(used)} |");
        }

        results.AppendLine($"| all {trees.Count} trees of the index | | {Format(allTrees)} | |");

        void Collect(JsonElement element)
        {
            switch (element.ValueKind)
            {
                case JsonValueKind.Object:
                    if (element.TryGetProperty("Name", out var name) && name.ValueKind == JsonValueKind.String &&
                        element.TryGetProperty("NumberOfEntries", out var entries) &&
                        element.TryGetProperty("AllocatedSpaceInBytes", out var allocated))
                    {
                        var used = element.TryGetProperty("UsedSpaceInBytes", out var usedProperty) && usedProperty.ValueKind == JsonValueKind.Number ? usedProperty.GetInt64() : 0;
                        trees.Add((name.GetString(), entries.GetInt64(), allocated.GetInt64(), used));
                        allTrees += allocated.GetInt64();
                        return;
                    }

                    foreach (var property in element.EnumerateObject())
                        Collect(property.Value);
                    break;

                case JsonValueKind.Array:
                    foreach (var item in element.EnumerateArray())
                        Collect(item);
                    break;
            }
        }
    }

    private long IndexDataFileSize()
    {
        var database = GetDatabase(_store.Database).GetAwaiter().GetResult();
        var path = database.Configuration.Indexing.StoragePath.FullPath;

        return Directory.EnumerateFiles(path, "*.voron", SearchOption.AllDirectories).Sum(file => new FileInfo(file).Length);
    }

    private static void Log(string message)
    {
        Console.WriteLine($"{DateTime.Now:HH:mm:ss} {message}");
    }

    private class Customer
    {
        public string Country { get; set; }

        public string Notes { get; set; }

        public string Profile { get; set; }
    }

    private class Order
    {
        public string CustomerId { get; set; }

        public int Total { get; set; }
    }

    private class Orders_ByCustomer : AbstractIndexCreationTask<Order>
    {
        public override string IndexName => Harness.IndexName;

        public Orders_ByCustomer(bool compareLoadedFields)
        {
            Map = orders => from order in orders
                            let customer = LoadDocument<Customer>(order.CustomerId)
                            select new
                            {
                                order.Total,
                                customer.Country,
                                customer.Profile
                            };

            Index("Profile", FieldIndexing.Search);

            if (compareLoadedFields)
                Configuration[RavenConfiguration.GetKey(x => x.Indexing.CompareLoadedFieldsOnReferenceChange)] = "true";
        }
    }
}
