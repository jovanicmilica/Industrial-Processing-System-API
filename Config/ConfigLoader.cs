using Industrial_Processing_System_API.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Xml.Linq;

namespace Industrial_Processing_System_API.Config
{
    public class ConfigLoader
    {
        public static (int workerCount, int maxQueueSize, List<Job> jobs) Load(string path)
        {
            var doc = XDocument.Load(path);

            int workerCount = int.Parse(doc.Root.Element("WorkerCount").Value);
            int maxQueueSize = int.Parse(doc.Root.Element("MaxQueueSize").Value);

            var jobs = doc.Root.Element("Jobs")
                .Elements("Job")
                .Select(x => new Job(
                    Guid.NewGuid(),
                    Enum.Parse<JobType>(x.Attribute("Type").Value, true),
                    x.Attribute("Payload").Value,
                    int.Parse(x.Attribute("Priority").Value)
                ))
                .ToList();

            return (workerCount, maxQueueSize, jobs);
        }
    }
}
