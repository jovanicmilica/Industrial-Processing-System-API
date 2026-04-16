using Industrial_Processing_System_API.Config;
using Industrial_Processing_System_API.Models;
using Industrial_Processing_System_API.Services;

class Program
{
    // thread-safe lock za log fajl
    private static readonly object _fileLock = new();

    static async Task Main(string[] args)
    {
        // ucitavanje konfiguracije iz xml fajla
        var config = ConfigLoader.Load("SystemConfig.xml");

        var system = new ProcessingSystem(
            config.workerCount,
            config.maxQueueSize
        );

        // eventovi za logovanje zavrsenih i neuspjesnih poslova
        system.JobCompleted += (id, result) =>
        {
            lock (_fileLock)
            {
                File.AppendAllText(
                    "events.txt",
                    $"{DateTime.Now} COMPLETED {id}, {result}{Environment.NewLine}"
                );
            }
        };

        system.JobFailed += (id, reason) =>
        {
            lock (_fileLock)
            {
                File.AppendAllText(
                    "events.txt",
                    $"{DateTime.Now} FAILED {id}, {reason}{Environment.NewLine}"
                );
            }
        };

        // inicijalno submitovanje poslova iz konfiguracije
        foreach (var job in config.jobs)
        {
            system.Submit(job);
        }

        // simulacija dodatnih poslova koji se submituju tokom rada sistema
        var cts = new CancellationTokenSource();
        var tasks = new List<Task>();

        for (int i = 0; i < config.workerCount; i++)
        {
            tasks.Add(Task.Run(async () =>
            {
                var rnd = new Random();

                while (!cts.IsCancellationRequested)
                {
                    try
                    {
                        var job = new Job(
                            Guid.NewGuid(),
                            rnd.Next(0, 2) == 0 ? JobType.Prime : JobType.IO,
                            rnd.Next(0, 2) == 0
                                ? "numbers:10000,threads:4"
                                : "delay:2000",
                            rnd.Next(1, 4)
                        );

                        system.Submit(job);
                    }
                    catch
                    {
                        // ignorisemo gresku submitovanja i nastavljamo dalje 
                    }

                    await Task.Delay(300);  // pauza izmedju submitovanja novih poslova
                }
            }, cts.Token));
        }

        Console.WriteLine("System running... press ENTER to stop");
        Console.ReadLine();

        // shutdown 
        cts.Cancel();

        await Task.WhenAll(tasks);
        await system.ShutdownAsync();
    }
}