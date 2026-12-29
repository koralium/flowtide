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

using BenchmarkDotNet.Running;
using DifferntialCompute.Benchmarks;
using FlowtideDotNet.Benchmarks;
using FlowtideDotNet.Benchmarks.Stream;

//BatchSortBenchmark batchSortBenchmark = new BatchSortBenchmark();
//batchSortBenchmark.GlobalSetup();

//for (int i = 0; i < 10000; i++)
//{
//    batchSortBenchmark.BeforeIteration();
//    batchSortBenchmark.SortMethod();
//}


//BPlusTreeBulkSearchBenchmark bPlusTreeBulkSearchBenchmark = new BPlusTreeBulkSearchBenchmark();
//bPlusTreeBulkSearchBenchmark.TreeSize = 1_000_000;
//bPlusTreeBulkSearchBenchmark.SearchKeyCount = 1000;
//bPlusTreeBulkSearchBenchmark.GlobalSetup();
//await bPlusTreeBulkSearchBenchmark.BulkSearchPreSorted();

//ColumnStoreTreeBenchmark columnStore = new ColumnStoreTreeBenchmark();
//columnStore.GlobalSetup();
//columnStore.IterationSetup();
//await columnStore.ColumnarInsertBulkInOrder();
//BPlusTreeBulkInsertBenchmark bPlusTreeBulkInsertBenchmark = new BPlusTreeBulkInsertBenchmark();
//bPlusTreeBulkInsertBenchmark.ElementCount = 1_000_000;
//bPlusTreeBulkInsertBenchmark.GlobalSetup();
//bPlusTreeBulkInsertBenchmark.IterationSetup();
//await bPlusTreeBulkInsertBenchmark.BulkInsert_Batched();

if (FlowtideDotNet.Benchmarks.SpillStoreBenchModule.ConfiguredOverride is bool spillOverride)
{
    Console.WriteLine(spillOverride
        ? "[Bench] SpillStore enabled via FLOWTIDE_USE_SPILL_STORE"
        : "[Bench] SpillStore disabled via FLOWTIDE_USE_SPILL_STORE");
}

//Console.WriteLine("hello");
if (args.FirstOrDefault() == "--separator-proxy")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.SeparatorStudy.KeyOnlyProxyBench.Run(args);
    return;
}

if (args.FirstOrDefault() == "--checkpoint-finality")
{
    await CheckpointFinalityProbe.Run(args);
    return;
}
if (args.FirstOrDefault() == "--page-client")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.ReservoirReaders.PageClientBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--reservoir-readers")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.ReservoirReaders.ReservoirReaderBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--row-heap")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.LateMaterialization.RowHeapBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--row-host")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.LateMaterialization.RowStoreHostBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--row-hash")
{
    Environment.ExitCode = FlowtideDotNet.Benchmarks.LateMaterialization.RowIdentityHashBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--late-materialization")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.LateMaterialization.LmProgram.Run(args);
    return;
}
if (args.FirstOrDefault() == "--multi-join-scale")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.MultiJoin.MultiJoinScaleBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--sink-bepsilon")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.Write.SinkBEpsilonBench.Run(args);
    return;
}
if (args.FirstOrDefault() == "--remote-spill")
{
    Environment.ExitCode = await FlowtideDotNet.Benchmarks.RemoteSpillLatencyBench.Run(args);
    return;
}
var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
