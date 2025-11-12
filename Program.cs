using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

public class DataObject
{
    public int Id { get; set; }
    public string Payload { get; set; } = string.Empty;
}

// Value object - result of processing
public class Result
{
    public int Id { get; set; }
    public string Message { get; set; } = string.Empty;
}

// Singleton GPU processor (simulated)
public sealed class DataProcessor
{
    private static readonly Lazy<DataProcessor> _instance = new(() => new DataProcessor());
    public static DataProcessor Instance => _instance.Value;
    private DataProcessor() { }

    public Result[] ProcessData(DataObject[] data)
    {
        Console.WriteLine($"Processing {data.Length} items...");
        Thread.Sleep(1000); // simulate GPU work for 1 second

        return data.Select(d => new Result
        {
            Id = d.Id,
            Message = $"Processed: {d.Payload}"
        }).ToArray();
    }
}

// Service used by worker threads
public class DataProcessingService
{
    private record Request(DataObject Data, TaskCompletionSource<Result> Tcs);

    private readonly BlockingCollection<Request> _queue = new();
    private readonly Thread _workerThread;

    public DataProcessingService()
    {
        _workerThread = new Thread(ProcessLoop)
        {
            IsBackground = true
        };
        _workerThread.Start();
    }

    // Method used by worker threads
    public Task<Result> ProcessAsync(DataObject data)
    {
        var tcs = new TaskCompletionSource<Result>();
        _queue.Add(new Request(data, tcs));
        return tcs.Task;
    }

    private void ProcessLoop()
    {
        var processor = DataProcessor.Instance;

        while (true)
        {
            List<Request> batch = new();

            // Wait for first item (max 2 seconds)
            if (!_queue.TryTake(out var first, 2000))
                continue;

            batch.Add(first);

            // Try to add up to 3 more if available
            while (batch.Count < 4 && _queue.TryTake(out var next))
                batch.Add(next);

            var dataItems = batch.Select(x => x.Data).ToArray();
            var results = processor.ProcessData(dataItems);

            // Send result back to each caller
            for (int i = 0; i < batch.Count; i++)
                batch[i].Tcs.SetResult(results[i]);
        }
    }
}

class Program
{
    static async Task Main()
    {
        Console.WriteLine("=== Simple Data Processor Demo (.NET 8) ===");
        var service = new DataProcessingService();

        // Simulate 4 worker threads
        var tasks = new List<Task>();

        for (int i = 1; i <= 4; i++)
        {
            int id = i;
            tasks.Add(Task.Run(async () =>
            {
                var data = new DataObject { Id = id, Payload = $"Data-{id}" };
                var sw = Stopwatch.StartNew();

                Result result = await service.ProcessAsync(data);
                sw.Stop();

                Console.WriteLine($"Worker {id} got result in {sw.Elapsed.TotalSeconds:F2}s: {result.Message}");
            }));
        }

        await Task.WhenAll(tasks);
        Console.WriteLine("=== All done ===");
    }
}
