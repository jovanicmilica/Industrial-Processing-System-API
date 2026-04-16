using Industrial_Processing_System_API.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace Industrial_Processing_System_API.Services
{
    public class ProcessingSystem
    {
        private readonly object _lock = new object();
        private readonly PriorityQueue<Job, int> _queue = new PriorityQueue<Job, int>();
        private readonly Dictionary<Guid, TaskCompletionSource<int>> _handles = new();
        private readonly HashSet<Guid> _seenJobs = new HashSet<Guid>();
        private readonly int _maxQueueSize;
        private readonly int _workerCount;
        private readonly List<Task> _workers;
        private readonly CancellationTokenSource _cts = new(); 

        public ProcessingSystem(int workerCount, int maxQueueSize)
        {
            _workerCount = workerCount;
            _maxQueueSize = maxQueueSize;
            _workers = new List<Task>();

            // pokrece workere
            for (int i = 0; i < _workerCount; i++) { 
                var workerTask = Task.Run(() => ProcessJobsAsync(_cts.Token));
                _workers.Add(workerTask);
            }
        }

        public JobHandle Submit(Job job)
        {
            lock (_lock)
            {
                // idempotentnost
                if (_seenJobs.Contains(job.Id))
                {
                    throw new InvalidOperationException("Job already submitted");
                }

                // queue pun
                if (_queue.Count >= _maxQueueSize)
                {
                    throw new InvalidOperationException("Queue is full");
                }

                _seenJobs.Add(job.Id);

                // pravimo TaskCompletionSource
                var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                _handles[job.Id] = tcs;

                _queue.Enqueue(job, job.Priority);

                return new JobHandle(job.Id, tcs.Task);
            }
        }

        // worker task koji procesira poslove
        // async jer ne zelimo blokirati thread dok cekamo IO ili dugotrajne operacije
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

                int result = -1;
                bool success = false;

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

                        var completed = await Task.WhenAny(task, Task.Delay(2000, token));

                        if (completed != task)
                            throw new TimeoutException("Job timeout");

                        result = await task;
                        success = true;
                        break;
                    }
                    catch
                    {
                        if (attempt == 3)
                        {
                            LogAbort(job.Id);
                            result = -1;
                        }
                    }
                }

                tcs?.SetResult(result);
            }
        }

        private void LogAbort(Guid jobId)
        {
            File.AppendAllText("log.txt", $"{DateTime.Now} ABORT {jobId}{Environment.NewLine}");
        }

        private Task<int> ProcessPrimeJob(string payload)
        {
            var parts = payload.Split(',');
            var numbersPart = parts[0].Split(':')[1].Replace("_", "");
            var threadsPart = parts[1].Split(':')[1];

            int maxNumber = int.Parse(numbersPart);
            int threadCount = int.Parse(threadsPart);

            // ogranicavanje na [1, 8]
            threadCount = Math.Clamp(threadCount, 1, 8);

            return Task.Run(() =>
            {
                var range = maxNumber / threadCount;
                var tasks = new List<Task<int>>();

                for (int i = 0; i < threadCount; i++)
                {
                    int start = i * range + 1;
                    int end = (i == threadCount - 1) ? maxNumber : (i + 1) * range;
                    tasks.Add(Task.Run(() => CountPrimesInRange(start, end)));
                }

                Task.WaitAll(tasks.ToArray());
                return tasks.Sum(t => t.Result);
            });
        }

        private int CountPrimesInRange(int start, int end)
        {
            int count = 0;
            for (int i = start; i <= end; i++)
            {
                if (IsPrime(i))
                    count++;
            }
            return count;
        }

        private bool IsPrime(int number)
        {
            if (number < 2) return false;
            for (int i = 2; i <= Math.Sqrt(number); i++)
            {
                if (number % i == 0)
                    return false;
            }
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