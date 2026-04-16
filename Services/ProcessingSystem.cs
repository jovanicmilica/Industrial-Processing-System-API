using Industrial_Processing_System_API.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Industrial_Processing_System_API.Services
{
    public class ProcessingSystem
    {
        private readonly object _lock = new object();
        private readonly PriorityQueue<Job, int> _queue = new();  // red poslova  
        private readonly Dictionary<Guid, TaskCompletionSource<int>> _handles = new();  // Job Id - Task rezultat
        private readonly Dictionary<Guid, Job> _jobs = new(); // cuva poslove po id-u za GetJob
        private readonly HashSet<Guid> _seenJobs = new();   // za provjeru duplikata

        private readonly int _maxQueueSize;
        private readonly int _workerCount;
        private readonly List<Task> _workers;
        private readonly CancellationTokenSource _cts = new(); // za kontrolu zatvaranja workera

        // eventovi za obavjestavanje o poslovima koji su zavrseni ili su imali problem
        public event Action<Guid, int>? JobCompleted;
        public event Action<Guid, string>? JobFailed;

        // istorija zavrsenih poslova za izvjestaje
        private readonly List<(Guid Id, JobType Type, long Duration, bool Success)> _history = new();
        private readonly object _historyLock = new(); 
        private readonly Timer _reportTimer;
        private int _reportIndex = 0;

        private static readonly object _logLock = new();

        public ProcessingSystem(int workerCount, int maxQueueSize)
        {
            _workerCount = workerCount;
            _maxQueueSize = maxQueueSize;
            _workers = new List<Task>();

            // kreiranje workera i pokretanje procesa obrade poslova
            for (int i = 0; i < _workerCount; i++)
            {
                _workers.Add(Task.Run(() => ProcessJobsAsync(_cts.Token))); // worker dobija CancellationToken da zna kada treba da se zaustavi
            }

            // timer svaki minut generise izvjestaj o zavrsenim poslovima
            _reportTimer = new Timer(
                GenerateReport,
                null,
                TimeSpan.FromMinutes(1),
                TimeSpan.FromMinutes(1)
            );
        }

        public JobHandle Submit(Job job)
        {
            lock (_lock)
            {
                if (_seenJobs.Contains(job.Id))     
                    throw new InvalidOperationException("Job already submitted");

                if (_queue.Count >= _maxQueueSize) 
                    throw new InvalidOperationException("Queue is full");

                _seenJobs.Add(job.Id);

                var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                _handles[job.Id] = tcs;
                _jobs[job.Id] = job;

                _queue.Enqueue(job, job.Priority);

                return new JobHandle(job.Id, tcs.Task);
            }
        }

        // worker 
        private async Task ProcessJobsAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                Job job = null;
                TaskCompletionSource<int> tcs = null;

                lock (_lock)
                {
                    if (_queue.Count > 0)
                    {
                        job = _queue.Dequeue();
                        _handles.TryGetValue(job.Id, out tcs);
                        _handles.Remove(job.Id);
                    }
                }

                if (job == null)
                {
                    await Task.Delay(100, token);
                    continue;
                }

                // mjerenje vremena obrade jednog posla
                var sw = System.Diagnostics.Stopwatch.StartNew();

                int result = -1;
                bool success = false;

                // pokusavamo da obradimo posao, ako ne uspije nakon 3 pokusaja, tretiramo kao neuspjeh
                for (int attempt = 1; attempt <= 3; attempt++)
                {
                    try
                    {
                        var task = job.Type switch
                        {
                            JobType.Prime => ProcessPrimeJob(job.Payload),
                            JobType.IO => ProcessIOJob(job.Payload),
                            _ => Task.FromResult(-1)
                        };

                        // ako posao traje duze od 2 sekunde, prekidamo i tretiramo kao neuspjeh
                        var completed = await Task.WhenAny(task, Task.Delay(2000, token));

                        if (completed != task)
                            throw new TimeoutException();

                        result = await task;
                        success = true;
                        break;
                    }
                    catch
                    {
                        if (attempt == 3)
                        {
                            LogAbort(job.Id);
                            JobFailed?.Invoke(job.Id, "ABORT");
                            result = -1;
                        }
                        else
                        {
                            JobFailed?.Invoke(job.Id, "RETRY");
                        }
                    }
                }

                sw.Stop();

                lock (_historyLock)
                {
                    _history.Add((job.Id, job.Type, sw.ElapsedMilliseconds, success));
                }

                tcs?.SetResult(result);

                if (success)
                {
                    JobCompleted?.Invoke(job.Id, result);
                }
            }
        }

        // vraca Job po id ili null ako ne postoji
        public Job GetJob(Guid id)
        {
            lock (_lock)
            {
                _jobs.TryGetValue(id, out var job);
                return job;
            }
        }

        // vraca top n poslova iz reda sortirane po prioritetu
        public IEnumerable<Job> GetTopJobs(int n)
        {
            lock (_lock)
            {
                return _queue.UnorderedItems
                    .Select(x => x.Element)
                    .OrderBy(x => x.Priority)
                    .Take(n)
                    .ToList();
            }
        }

        private void GenerateReport(object state)
        {
            lock (_historyLock)
            {
                var grouped = _history
                    .GroupBy(x => x.Type)
                    .Select(g => new
                    {
                        Type = g.Key,
                        Count = g.Count(),
                        AvgTime = g.Average(x => x.Duration),
                        Failed = g.Count(x => !x.Success)
                    });

                var fileName = $"report_{_reportIndex}.xml";
                _reportIndex = (_reportIndex + 1) % 10;

                using var writer = new StreamWriter(fileName);

                writer.WriteLine("<Report>");

                foreach (var g in grouped)
                {
                    writer.WriteLine("<JobType>");
                    writer.WriteLine($"<Type>{g.Type}</Type>");
                    writer.WriteLine($"<Count>{g.Count}</Count>");
                    writer.WriteLine($"<AvgTime>{g.AvgTime}</AvgTime>");
                    writer.WriteLine($"<Failed>{g.Failed}</Failed>");
                    writer.WriteLine("</JobType>");
                }

                writer.WriteLine("</Report>");
            }
        }

        private void LogAbort(Guid jobId)
        {
            lock (_logLock)
            {
                File.AppendAllText(
                    "log.txt",
                    $"{DateTime.Now} ABORT {jobId}{Environment.NewLine}"
                );
            }
        }

        private Task<int> ProcessPrimeJob(string payload)
        {
            // format: "numbers:10_000,threads:3"  
            var parts = payload.Split(',');
            var numbersPart = parts[0].Split(':')[1].Replace("_", "");
            var threadsPart = parts[1].Split(':')[1];

            int maxNumber = int.Parse(numbersPart);
            int threadCount = Math.Clamp(int.Parse(threadsPart), 1, 8);

            return Task.Run(() =>
            {
                var range = maxNumber / threadCount;    // dijelimo posao na jednake dijelove za svaki thread
                var tasks = new List<Task<int>>();

                for (int i = 0; i < threadCount; i++)
                {
                    int start = i * range + 1;
                    int end = (i == threadCount - 1) ? maxNumber : (i + 1) * range;

                    tasks.Add(Task.Run(() => CountPrimesInRange(start, end)));
                }

                // cekamo da svi threadovi zavrse i sabiramo rezultate
                Task.WaitAll(tasks.ToArray());  
                return tasks.Sum(t => t.Result);
            });
        }

        private int CountPrimesInRange(int start, int end)
        {
            int count = 0;

            for (int i = start; i <= end; i++)
                if (IsPrime(i))
                    count++;

            return count;
        }

        private bool IsPrime(int number)
        {
            if (number < 2) return false;

            for (int i = 2; i <= Math.Sqrt(number); i++)
                if (number % i == 0)
                    return false;

            return true;
        }

        private async Task<int> ProcessIOJob(string payload)
        {
            var delayPart = payload.Split(':')[1].Replace("_", "");
            int delayMs = int.Parse(delayPart);

            await Task.Delay(delayMs);
            return Random.Shared.Next(0, 101);
        }

        public async Task ShutdownAsync()
        {
            _cts.Cancel();
            await Task.WhenAll(_workers);
        }
    }
}