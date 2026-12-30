// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//  
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System.Collections.Concurrent;

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    internal sealed class OutputFile : IDisposable
    {
        private readonly FileStream _stream;

        public OutputFile(string path, int batch, string name)
        {
            Batch = batch;
            Name = name;
            // Rows are already collected in large buffers, so the stream does not need its own.
            _stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 0);
        }

        public int Batch { get; }

        public string Name { get; }

        public long Rows { get; private set; }

        public long Bytes { get; private set; }

        public void Append(Utf8Buffer buffer)
        {
            _stream.Write(buffer.Written);
            Rows += buffer.Rows;
            Bytes += buffer.Length;
            buffer.Clear();
        }

        public void Dispose()
        {
            _stream.Dispose();
        }
    }

    internal sealed class OutputDirectory
    {
        public const string ExpectedName = "Expected";

        private readonly string _root;
        private readonly ConcurrentBag<OutputFile> _files = new();

        public OutputDirectory(string root, int parallelism)
        {
            _root = root;
            Parallelism = parallelism;
        }

        public int Parallelism { get; }

        public IEnumerable<OutputFile> Files => _files.OrderBy(x => x.Batch).ThenBy(x => x.Name, StringComparer.Ordinal);

        public OutputFile Create(int batch, string name)
        {
            var directory = Path.Combine(_root, $"Batch{batch}");
            Directory.CreateDirectory(directory);
            var file = new OutputFile(Path.Combine(directory, name), batch, name);
            _files.Add(file);
            return file;
        }

        /// <summary>
        /// Creates a file for the expected output, it is not a part of any batch and not included in the report.
        /// </summary>
        public OutputFile CreateExpected(string name, string header)
        {
            var directory = Path.Combine(_root, ExpectedName);
            Directory.CreateDirectory(directory);
            var file = new OutputFile(Path.Combine(directory, name), 0, name);
            var buffer = new Utf8Buffer();
            buffer.Add(header).NewLine();
            file.Append(buffer);
            return file;
        }

        public void Write(int batch, string name, Action<Utf8Buffer> write)
        {
            using var file = Create(batch, name);
            var buffer = new Utf8Buffer();
            write(buffer);
            file.Append(buffer);
        }

        /// <summary>
        /// Produces chunks in parallel and appends them to the files in chunk order.
        /// Memory use is limited to one chunk per worker.
        /// </summary>
        public void WriteChunks(long chunkCount, OutputFile[] files, Action<long, Utf8Buffer[]> produce)
        {
            var gate = new object();
            long nextToProduce = 0;
            long nextToWrite = 0;
            bool failed = false;

            void Work()
            {
                var buffers = files.Select(_ => new Utf8Buffer()).ToArray();
                try
                {
                    while (true)
                    {
                        var chunk = Interlocked.Increment(ref nextToProduce) - 1;
                        if (chunk >= chunkCount)
                        {
                            return;
                        }
                        produce(chunk, buffers);
                        lock (gate)
                        {
                            while (nextToWrite != chunk && !failed)
                            {
                                Monitor.Wait(gate);
                            }
                            if (failed)
                            {
                                return;
                            }
                            for (int i = 0; i < files.Length; i++)
                            {
                                files[i].Append(buffers[i]);
                            }
                            nextToWrite++;
                            Monitor.PulseAll(gate);
                        }
                    }
                }
                catch
                {
                    // Release the workers that wait for this chunk, the exception is thrown by WaitAll
                    lock (gate)
                    {
                        failed = true;
                        Monitor.PulseAll(gate);
                    }
                    throw;
                }
            }

            var workers = (int)Math.Min(Parallelism, chunkCount);
            var tasks = new Task[workers];
            for (int i = 0; i < workers; i++)
            {
                tasks[i] = Task.Factory.StartNew(Work, TaskCreationOptions.LongRunning);
            }
            Task.WaitAll(tasks);
        }

        /// <summary>
        /// Same as WriteChunks but splits a number of rows into chunks
        /// </summary>
        public void WriteRows(int batch, string name, long rowCount, int rowsPerChunk, Action<long, Utf8Buffer> writeRow)
        {
            using var file = Create(batch, name);
            WriteChunks((rowCount + rowsPerChunk - 1) / rowsPerChunk, [file], (chunk, buffers) =>
            {
                var end = Math.Min(rowCount, (chunk + 1) * rowsPerChunk);
                for (long row = chunk * rowsPerChunk; row < end; row++)
                {
                    writeRow(row, buffers[0]);
                }
            });
        }
    }
}
