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

using FlowtideDotNet.Base;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using System.Diagnostics;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Join.MultiJoin
{
    /// <summary>
    /// Joins several inputs and stores every input once, no join results are stored.
    /// </summary>
    internal sealed class MultiJoinOperator : MultipleInputRoundVertex<StreamEventBatch>
    {
        public const int DefaultRowBudget = 1024;

        /// <summary>
        /// Rows a lookup collects before it hands them on, lowered by tests.
        /// </summary>
        internal static int RowBudget = DefaultRowBudget;

        /// <summary>
        /// Store a batch while it is being joined, when nothing reads its own input before that is done.
        /// </summary>
        internal static bool ParallelInserts = true;

        // Below this a task costs more than it saves
        internal static int ParallelInsertMinRows = 256;

        /// <summary>
        /// When a lookup has to wait for a page, look up the later joins whose key rows are known beside it.
        /// </summary>
        internal static bool ParallelLookups = true;

        // Tests: every lookup counts as one that waits
        internal static bool ParallelLookupsAlways;

        // A lookup beside another keeps its rows, one that finds more than this is looked up in its turn instead
        internal static int ParallelLookupMaxRows = 65536;

        /// <summary>
        /// Take the batches that are queued together as a round: the inputs work side by side, the trees of an input serve them one at a time.
        /// </summary>
        internal static bool Rounds = true;

        // The most messages of a round, and the most rows it takes from one input
        internal static int RoundMessages = 256;
        internal static int RoundRowsPerInput = 4096;

        // A lookup of a round gives this many row budgets at a time: a batch in one part lets go of its trees for the next batch
        internal static int RoundPartBudgets = 8;

        private readonly MultiJoinPlan _plan;
        private readonly TaskScheduler _scheduler;
        private readonly IFunctionsRegister _functionsRegister;
        private readonly MultiJoinInputState[] _inputs;
        private readonly MultiJoinPadTable[] _tables;

        // Per input the cursor that carries its changes up
        private MultiJoinCursor[] _cursors = Array.Empty<MultiJoinCursor>();

        // One per input for the batches of a round, with lookups of their own. Empty when the plan has joins that keep unmatched rows
        private MultiJoinCursor[] _roundCursors = Array.Empty<MultiJoinCursor>();
        private ICounter<long>? _roundBatches;

        /// <summary>
        /// Holds every batch back until a flush, for tests.
        /// </summary>
        internal static bool DeferEveryBatch;

        /// <summary>
        /// Forces every batch into the staged temporary B+ trees immediately, for tests.
        /// </summary>
        internal static bool StageEveryBatch;

        /// <summary>
        /// Escalates scattered inputs past the flat deferred buffer into double-buffered temporary B+ trees.
        /// </summary>
        internal static bool StagedTreeBuffering = true;

        /// <summary>
        /// Minimum bytes in the active staged tree before starting a drain when the drainer is idle.
        /// </summary>
        internal static long StagedTreeMinSwapBytes = 32L * 1024 * 1024;

        /// <summary>
        /// Optional active staged tree byte ceiling while draining; 0 lets it grow until the drainer finishes.
        /// </summary>
        internal static long StagedTreeMaxBytes = 0;

        /// <summary>
        /// Consecutive sorted leaf pages drained per chunk from the swapped temporary B+ tree.
        /// </summary>
        internal static int StagedTreeDrainPages = 32;

        private SemaphoreSlim? _l1Lock;
        private readonly L1LockToken _l1LockToken = new L1LockToken();
        private readonly List<Task> _drainWaits = new List<Task>();
        private CancellationTokenSource? _abandonCts;
        private int _stagedActiveCount;
        private int _drainingCount;
        private bool _hasStagedData;
        private ICounter<long>? _stagedSwaps;
        private IHistogram<float>? _stagedInsertMs;
        private long _stagedSwapsCount;
        private long _l1LockContentions;
        private long _stagedChannelWaitReuses;
        private long _finishStagedDrainEntries;
        private long _channelWritesBlocked;

        /// <summary>
        /// Number of staged temporary tree swaps performed, for tests.
        /// </summary>
        internal long StagedSwapsCount => Volatile.Read(ref _stagedSwapsCount);

        /// <summary>
        /// Number of times direct processing contended on the main-tree lock with a staged drainer, for tests.
        /// </summary>
        internal long L1LockContentionsForTests => Volatile.Read(ref _l1LockContentions);

        /// <summary>
        /// Number of times a still-pending drain channel wait was reused instead of registering a duplicate reader, for tests.
        /// </summary>
        internal long StagedChannelWaitReusesForTests => Volatile.Read(ref _stagedChannelWaitReuses);

        /// <summary>
        /// Number of times FinishStagedDrain entered its active drain wait loop, for tests.
        /// </summary>
        internal long FinishStagedDrainEntriesForTests => Volatile.Read(ref _finishStagedDrainEntries);

        /// <summary>
        /// Number of times a staged drainer hit full channel backpressure on output write, for tests.
        /// </summary>
        internal long ChannelWritesBlockedForTests => Volatile.Read(ref _channelWritesBlocked);

        /// <summary>
        /// True when the main-tree lock is currently unlocked and available, for tests.
        /// </summary>
        internal bool L1LockAvailableForTests => _l1Lock != null && _l1Lock.CurrentCount == 1;

        /// <summary>
        /// Whether the given input is currently escalated to Tier-3 staging, for tests.
        /// </summary>
        internal bool IsStagedActiveForTests(int input) => _inputs[input].Staged.Active;

        /// <summary>
        /// Whether the given input's primary flush heuristic has signaled escalation, for tests.
        /// </summary>
        internal bool ShouldEscalateForTests(int input) => _inputs[input].Staged.ShouldEscalate;

        /// <summary>
        /// Whether the given input currently has an active staged background drain, for tests.
        /// </summary>
        internal bool IsStagedDrainingForTests(int input) => _inputs[input].Staged.IsDraining;

        /// <summary>
        /// Whether the given input is currently in Tier-2 deferred buffering mode, for tests.
        /// </summary>
        internal bool IsBufferingForTests(int input) => _inputs[input].Defer.Buffering;

        /// <summary>
        /// Total primary tree cache misses recorded for the given input, for tests.
        /// </summary>
        internal long PrimaryCacheMissesForTests(int input) => _inputs[input].PrimaryCacheMissesForTests;

        /// <summary>
        /// Total secondary index tree cache misses recorded for the given input, for tests.
        /// </summary>
        internal long SecondaryCacheMissesForTests(int input) => _inputs[input].SecondaryCacheMissesForTests;

        /// <summary>
        /// Called when direct processing contends on the main-tree lock with a staged drainer, for tests.
        /// </summary>
        internal static Action? L1LockContendedHookForTests;

        /// <summary>
        /// Called when waiting on active staged drain channels, for tests.
        /// </summary>
        internal static Action? WaitDrainChannelHookForTests;

        /// <summary>
        /// Called when a staged drainer hits full channel backpressure before awaiting WriteAsync, for tests.
        /// </summary>
        internal static Action? ChannelWriteBlockedHookForTests;

        /// <summary>
        /// Called inside a pre-sorted staged insert right before writing to the input's primary tree, for tests.
        /// </summary>
        internal static Action<int>? StagedInsertHookForTests;

        /// <summary>
        /// Called when a batch taken on its own is about to be joined, for tests.
        /// </summary>
        internal static Action? JoinHookForTests;

        private ICounter<long>? _eventsCounter;
        /// <summary>
        /// Batches whose indexes were updated side by side, for tests.
        /// </summary>
        internal long ParallelIndexUpdates => _inputs.Sum(x => (long)x.ParallelIndexUpdates);

        private IHistogram<float>? _lookupMs;
        private IHistogram<float>? _insertMs;
        private IHistogram<float>? _padCorrectionMs;
        private ICounter<long>? _parallelLookups;
        private bool _deferredRowsGauge;
        private long _deferredRows;

        // The order the stored trees were written in, so rows are never read back in another one
        private IObjectState<string>? _storedLayout;
        private ICounter<long>? _eventsProcessed;

        public MultiJoinOperator(MultiJoinPlan plan, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions executionDataflowBlockOptions)
            : base(plan.Inputs.Count, executionDataflowBlockOptions)
        {
            _functionsRegister = functionsRegister;
            CompileChecks(plan.Root, functionsRegister);
            _plan = plan;
            _scheduler = executionDataflowBlockOptions.TaskScheduler;
            _inputs = new MultiJoinInputState[plan.Inputs.Count];
            for (int i = 0; i < _inputs.Length; i++)
            {
                _inputs[i] = new MultiJoinInputState(plan.Inputs[i], i);
            }
            _tables = new MultiJoinPadTable[plan.PadTables.Count];
            for (int i = 0; i < _tables.Length; i++)
            {
                _tables[i] = new MultiJoinPadTable(plan.PadTables[i].Join, plan.PadTables[i].KeptLeft, i);
            }
        }

        private static void CompileChecks(MultiJoinNode node, IFunctionsRegister functionsRegister)
        {
            if (node.IsLeaf)
            {
                return;
            }
            foreach (var check in node.Checks)
            {
                check.Compile(functionsRegister);
            }
            node.KeptOnlyCheck?.Compile(functionsRegister);
            CompileChecks(node.Left!, functionsRegister);
            CompileChecks(node.Right!, functionsRegister);
        }

        /// <summary>
        /// The pad tables, one per left join, for tests.
        /// </summary>
        internal IReadOnlyList<MultiJoinPadTable> PadTables => _tables;

        // Tests: step runs that compared before the copy, over every cursor
        internal long FilteredRunsForTests
        {
            get
            {
                long runs = 0;
                foreach (var cursor in _cursors)
                {
                    runs += cursor.FilteredRuns;
                }
                foreach (var cursor in _roundCursors)
                {
                    runs += cursor.FilteredRuns;
                }
                foreach (var table in _tables)
                {
                    runs += table.MatchTotals.FilteredRuns + table.PaddedRows.FilteredRuns;
                }
                return runs;
            }
        }

        /// <summary>
        /// Whether a batch is held back for a later flush, for tests.
        /// </summary>
        internal bool HasDeferredRows => _inputs.Any(x => x.Defer.HasPending || x.Staged.HasActiveData || x.Staged.IsDraining || x.Staged.DrainingIndex >= 0);

        /// <summary>
        /// The most rows one lookup part has given in any cursor, for tests.
        /// </summary>
        internal int MaxPartRows
        {
            get
            {
                int max = 0;
                foreach (var cursor in _cursors)
                {
                    max = Math.Max(max, cursor.MaxPartRows);
                }
                foreach (var cursor in _roundCursors)
                {
                    max = Math.Max(max, cursor.MaxPartRows);
                }
                foreach (var table in _tables)
                {
                    max = Math.Max(max, Math.Max(table.MatchTotals.MaxPartRows, table.PaddedRows.MaxPartRows));
                }
                return max;
            }
        }

        public override string DisplayName => "Multi Join";

        public override Task Compact() => Task.CompletedTask;

        public override Task DeleteAsync() => Task.CompletedTask;

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            _eventsCounter ??= Metrics.CreateCounter<long>("events");
            _eventsProcessed ??= Metrics.CreateCounter<long>("events_processed");
            _lookupMs ??= Metrics.CreateHistogram<float>("lookup_ms");
            _insertMs ??= Metrics.CreateHistogram<float>("insert_ms");
            _padCorrectionMs ??= Metrics.CreateHistogram<float>("pad_correction_ms");
            _roundBatches ??= Metrics.CreateCounter<long>("round_batches");
            _parallelLookups ??= Metrics.CreateCounter<long>("parallel_lookups");
            _stagedSwaps ??= Metrics.CreateCounter<long>("staged_swaps");
            _stagedInsertMs ??= Metrics.CreateHistogram<float>("staged_insert_ms");
            if (!_deferredRowsGauge)
            {
                _deferredRowsGauge = true;
                Metrics.CreateObservableGauge<long>("deferred_rows", () => Volatile.Read(ref _deferredRows));
            }
            // A message cut short by the failure may have left lookups or staged drains open
            await AbandonStagedDrainsAsync();
            Volatile.Write(ref _deferredRows, 0);
            _abandonCts?.Dispose();
            _abandonCts = new CancellationTokenSource();
            _l1Lock?.Dispose();
            _l1Lock = new SemaphoreSlim(1, 1);
            AbandonLookups();
            _storedLayout = await stateManagerClient.GetOrCreateObjectStateAsync<string>("layout");
            string layout = DescribeLayout();
            if (_storedLayout.Value == null)
            {
                _storedLayout.Value = layout;
            }
            else if (_storedLayout.Value != layout)
            {
                throw new InvalidOperationException("The rows this multi join has stored are ordered for other lookups than its plan now makes. The stream has to be started under a new version.");
            }
            foreach (var input in _inputs)
            {
                // Nothing buffered before a rollback may be applied after it
                input.Defer.ReturnPending();
                input.Defer.ExitBuffering();
                await input.Initialize(stateManagerClient, MemoryAllocator);
            }
            DisposeCursors();
            _cursors = new MultiJoinCursor[_inputs.Length];
            for (int i = 0; i < _cursors.Length; i++)
            {
                _cursors[i] = new MultiJoinCursor(_plan, MultiJoinProgram.ForChange(_plan, i), _inputs, _tables, MemoryAllocator, RowBudget, _scheduler);
            }
            if (_tables.Length == 0)
            {
                int partRows = (int)Math.Min((long)RowBudget * RoundPartBudgets, 1 << 30);
                _roundCursors = new MultiJoinCursor[_inputs.Length];
                for (int i = 0; i < _roundCursors.Length; i++)
                {
                    _roundCursors[i] = new MultiJoinCursor(_plan, MultiJoinProgram.ForChange(_plan, i), _inputs, _tables, MemoryAllocator, partRows, _scheduler, true);
                    _roundCursors[i].CompileOwnConditions(_functionsRegister);
                }
            }
            foreach (var table in _tables)
            {
                await table.Initialize(stateManagerClient, MemoryAllocator);
                table.MatchTotals = new MultiJoinCursor(_plan, MultiJoinProgram.ForMatchTotals(_plan, table.Join, table.KeptLeft), _inputs, _tables, MemoryAllocator, RowBudget);
                table.PaddedRows = new MultiJoinCursor(_plan, MultiJoinProgram.ForPaddedRows(_plan, table.Join, table.KeptLeft), _inputs, _tables, MemoryAllocator, RowBudget);
            }
        }

        public override async Task OnCheckpoint()
        {
            foreach (var input in _inputs)
            {
                if (input.Defer.HasPending || input.Staged.HasActiveData || input.Staged.IsDraining || input.Staged.DrainingIndex >= 0)
                {
                    throw new InvalidOperationException("Deferred join data pending at checkpoint, OnCheckpointFlush should have flushed it.");
                }
                input.ReleaseScratch();
                await input.Commit();
            }
            await _storedLayout!.Commit();
        }

        private string DescribeLayout()
        {
            var parts = new List<string>(_plan.Inputs.Count);
            foreach (var input in _plan.Inputs)
            {
                parts.Add($"{input.ColumnCount}:{string.Join(",", input.PrimaryOrder)}|{string.Join("|", input.SecondaryLayouts.Select(x => string.Join(",", x)))}");
            }
            return string.Join(";", parts);
        }

        protected override int MaxRoundMessages => Rounds && !DeferEveryBatch && !StageEveryBatch ? RoundMessages : 1;

        protected override long MaxRoundCostPerInput => RoundRowsPerInput;

        protected override long RoundCost(StreamEventBatch message) => message.Data.Weights.Count;

        public override IAsyncEnumerable<StreamEventBatch> OnRecieveRound(IReadOnlyList<RoundMessage<StreamEventBatch>> messages, long time)
        {
            if (_drainingCount != 0 || _hasStagedData || (StageEveryBatch && StagedTreeBuffering))
            {
                return base.OnRecieveRound(messages, time);
            }
            for (int i = 0; i < messages.Count; i++)
            {
                var input = _inputs[messages[i].TargetId];
                if (input.Defer.Buffering || (_stagedActiveCount > 0 && input.Staged.Active))
                {
                    // An input that holds its batches back takes them one by one
                    return base.OnRecieveRound(messages, time);
                }
            }
            return ProcessRound(messages);
        }

        // The batches of one input as one batch, the rows in the order they arrived
        private StreamEventBatch Merge(List<StreamEventBatch> batches)
        {
            int rows = 0;
            for (int b = 0; b < batches.Count; b++)
            {
                rows += batches[b].Data.Weights.Count;
            }
            var columns = new IColumn[batches[0].Data.EventBatchData.Columns.Count];
            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iterations = null;
            try
            {
                for (int c = 0; c < columns.Length; c++)
                {
                    var column = Column.Create(MemoryAllocator);
                    columns[c] = column;
                    for (int b = 0; b < batches.Count; b++)
                    {
                        var data = batches[b].Data;
                        MultiJoinTreeLookup.AppendRows(column, data.EventBatchData.Columns[c], data.Weights.Count, ref _mergePositions);
                    }
                }
                weights = new PrimitiveList<int>(MemoryAllocator, rows);
                iterations = new PrimitiveList<uint>(MemoryAllocator, rows);
                for (int b = 0; b < batches.Count; b++)
                {
                    var data = batches[b].Data;
                    weights.AddRangeFrom(data.Weights, 0, data.Weights.Count);
                    iterations.AddRangeFrom(data.Iterations, 0, data.Weights.Count);
                }
            }
            catch
            {
                for (int c = 0; c < columns.Length; c++)
                {
                    columns[c]?.Dispose();
                }
                weights?.Dispose();
                iterations?.Dispose();
                throw;
            }
            var merged = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
            merged.Rent(1);
            return merged;
        }

        private int[] _mergePositions = Array.Empty<int>();

        /// <summary>
        /// Rounds whose batches worked side by side, for tests.
        /// </summary>
        internal long RoundsSideBySide { get; private set; }

        // Tests: called by the store and by the read of a batch in a round, with its input
        internal static Action<int>? RoundStoreHookForTests;
        internal static Action<int>? RoundReadHookForTests;

        private async IAsyncEnumerable<StreamEventBatch> ProcessRound(IReadOnlyList<RoundMessage<StreamEventBatch>> messages)
        {
            var batches = new StreamEventBatch?[_inputs.Length];
            List<StreamEventBatch>?[]? several = null;
            int participants = 0;
            int taken = 0;
            for (int i = 0; i < messages.Count; i++)
            {
                var message = messages[i].Message;
                int input = messages[i].TargetId;
                _eventsProcessed!.Add(message.Data.Weights.Count);
                if (message.Data.Weights.Count == 0)
                {
                    continue;
                }
                taken++;
                if (batches[input] == null)
                {
                    batches[input] = message;
                    participants++;
                    continue;
                }
                several ??= new List<StreamEventBatch>?[_inputs.Length];
                (several[input] ??= new List<StreamEventBatch>() { batches[input]! }).Add(message);
            }
            if (participants == 0)
            {
                yield break;
            }
            _roundBatches!.Add(taken);
            try
            {
                for (int i = 0; several != null && i < several.Length; i++)
                {
                    if (several[i] != null)
                    {
                        batches[i] = Merge(several[i]!);
                    }
                }
                if (participants == 1 || _roundCursors.Length == 0)
                {
                    // A join that keeps unmatched rows comes back to its trees to correct the rows it filled with nulls, its batches are taken in turn
                    for (int input = 0; input < batches.Length; input++)
                    {
                        if (batches[input] == null)
                        {
                            continue;
                        }
                        await foreach (var output in Process(input, batches[input]!))
                        {
                            yield return output;
                        }
                    }
                    yield break;
                }

                RoundsSideBySide++;
                var turns = new MultiJoinTreeTurn[_inputs.Length];
                for (int t = 0; t < turns.Length; t++)
                {
                    turns[t] = new MultiJoinTreeTurn(participants);
                }
                // A cursor that waits for a tree should not also wait for room here longer than it has to
                var parts = Channel.CreateBounded<StreamEventBatch>(new BoundedChannelOptions(participants * 2) { SingleReader = true });
                var work = new List<Task>(participants * 2);
                Exception? notStarted = null;
                try
                {
                    StartRound(batches, turns, parts.Writer, work);
                }
                catch (Exception e)
                {
                    // The tasks that did start read the batches of the round, they end before the failure is told
                    notStarted = e;
                }
                var ended = EndRound(work, parts.Writer);
                if (notStarted != null)
                {
                    await LetGoOfUnread(parts.Reader);
                    var alsoFailed = await ended;
                    if (alsoFailed != null)
                    {
                        // The cause first, a task that failed after it second
                        throw new AggregateException(notStarted, alsoFailed);
                    }
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(notStarted).Throw();
                }
                // True while a part is with whoever reads: leaving then is not a failure of the round
                bool handedOut = false;
                try
                {
                    await foreach (var part in parts.Reader.ReadAllAsync())
                    {
                        _eventsCounter!.Add(part.Data.Weights.Count);
                        handedOut = true;
                        try
                        {
                            yield return part;
                            handedOut = false;
                        }
                        finally
                        {
                            // Whoever took the part has rented it by now, also when nobody reads on
                            part.Return();
                        }
                    }
                }
                finally
                {
                    await LetGoOfUnread(parts.Reader);
                    var failure = await ended;
                    if (handedOut && failure != null)
                    {
                        // Nobody read on, so nobody was told that a batch of the round failed
                        System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
                    }
                }
            }
            finally
            {
                for (int i = 0; several != null && i < several.Length; i++)
                {
                    if (several[i] != null && batches[i] != null && !ReferenceEquals(batches[i], several[i]![0]))
                    {
                        batches[i]!.Return();
                    }
                }
            }
        }

        private void StartRound(StreamEventBatch?[] batches, MultiJoinTreeTurn[] turns, ChannelWriter<StreamEventBatch> parts, List<Task> work)
        {
            int place = 0;
            for (int i = 0; i < batches.Length; i++)
            {
                var batch = batches[i];
                if (batch == null)
                {
                    continue;
                }
                var columns = batch.Data.EventBatchData.Columns;
                for (int c = 0; c < columns.Count; c++)
                {
                    // A view works out on first use whether it holds nulls and keeps the answer, two threads may not do that at once
                    if (columns[c] is ColumnWithOffset view && view.InnerColumn is Column)
                    {
                        view.GetColumnState();
                    }
                }
                int input = i;
                int own = place++;
                work.Add(Task.Factory.StartNew(() => ReadInRound(input, own, batch, turns, parts), CancellationToken.None, TaskCreationOptions.None, _scheduler).Unwrap());
                work.Add(Task.Factory.StartNew(() => StoreInRound(input, own, batch, turns), CancellationToken.None, TaskCreationOptions.None, _scheduler).Unwrap());
            }
        }

        // The parts end when every task of the round has: with its failure, also when a task ends canceled. Gives that failure
        private static async Task<Exception?> EndRound(List<Task> work, ChannelWriter<StreamEventBatch> parts)
        {
            try
            {
                await Task.WhenAll(work).ConfigureAwait(false);
                parts.TryComplete();
                return null;
            }
            catch (Exception e)
            {
                parts.TryComplete(e);
                return e;
            }
        }

        // Reached early when nobody reads on, or after a failure: the tasks of the round still end, what they give is let go of
        private static async ValueTask LetGoOfUnread(ChannelReader<StreamEventBatch> parts)
        {
            try
            {
                while (await parts.WaitToReadAsync().ConfigureAwait(false))
                {
                    while (parts.TryRead(out var unread))
                    {
                        unread.Return();
                    }
                }
            }
            catch
            {
                // The failure of the round was given to the one who read it, or is not the one being told now
            }
        }

        private async Task ReadInRound(int input, int place, StreamEventBatch batch, MultiJoinTreeTurn[] turns, ChannelWriter<StreamEventBatch> parts)
        {
            var cursor = _roundCursors[input];
            long lookupTicks = 0;
            cursor.EnterRound(turns, place);
            try
            {
                RoundReadHookForTests?.Invoke(input);
                if (cursor.Start(batch.Data))
                {
                    while (true)
                    {
                        // Only the time spent here is counted, not what the parts wait for downstream
                        long started = Stopwatch.GetTimestamp();
                        bool more = await cursor.MoveNext();
                        lookupTicks += Stopwatch.GetTimestamp() - started;
                        if (!more)
                        {
                            break;
                        }
                        var part = cursor.Current;
                        // The columns of a part go back when the cursor moves on
                        part.Rent(1);
                        try
                        {
                            await parts.WriteAsync(part);
                        }
                        catch
                        {
                            part.Return();
                            throw;
                        }
                    }
                }
            }
            catch
            {
                cursor.Reset();
                throw;
            }
            finally
            {
                cursor.LeaveRound();
                // Also the trees the batch never came to
                for (int t = 0; t < turns.Length; t++)
                {
                    if (t != input)
                    {
                        turns[t].Release(place);
                    }
                }
                long beside = cursor.TakeLookupsRunBeside();
                if (beside > 0)
                {
                    _parallelLookups!.Add(beside);
                }
            }
            _lookupMs!.Record((float)Stopwatch.GetElapsedTime(0, lookupTicks).TotalMilliseconds);
        }

        private async Task StoreInRound(int input, int place, StreamEventBatch batch, MultiJoinTreeTurn[] turns)
        {
            try
            {
                // The batches ahead read this input as it was, the ones behind find these rows stored
                await turns[input].Enter(place);
                RoundStoreHookForTests?.Invoke(input);
                await Insert(input, batch, batch.Data.Weights.Count, false);
            }
            finally
            {
                turns[input].Release(place);
            }
        }

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(int targetId, StreamEventBatch msg, long time)
        {
            _eventsProcessed!.Add(msg.Data.Weights.Count);
            if ((_hasStagedData || _drainingCount > 0) && HasNonZeroIterations(msg.Data.Iterations))
            {
                return FlushAllAndProcess(targetId, msg);
            }
            if (_stagedActiveCount > 0 && _inputs[targetId].Staged.Active)
            {
                return StageBatch(targetId, msg);
            }
            if (StageEveryBatch && StagedTreeBuffering)
            {
                return StageBatch(targetId, msg);
            }
            if (_inputs[targetId].Defer.Buffering || DeferEveryBatch)
            {
                return BufferBatch(targetId, msg);
            }
            return _drainingCount > 0 ? ProcessWithL1Lock(targetId, msg) : Process(targetId, msg);
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushAllAndProcess(int targetId, StreamEventBatch msg)
        {
            await foreach (var part in FlushAll())
            {
                yield return part;
            }
            await foreach (var part in Process(targetId, msg))
            {
                yield return part;
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> BufferBatch(int targetId, StreamEventBatch msg)
        {
            if (msg.Data.Weights.Count == 0)
            {
                yield break;
            }
            if (_drainingCount > 0)
            {
                while (TryTakeAvailableOutput(out var ready))
                {
                    _eventsCounter!.Add(ready!.Data.Weights.Count);
                    try
                    {
                        yield return ready;
                    }
                    finally
                    {
                        ready.Return();
                    }
                }
            }
            Interlocked.Add(ref _deferredRows, msg.Data.Weights.Count);
            if (_inputs[targetId].Defer.Add(msg.Data))
            {
                await foreach (var batch in FlushPending(targetId))
                {
                    yield return batch;
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushPending(int targetId)
        {
            var buffer = _inputs[targetId].Defer;
            if (!buffer.HasPending)
            {
                yield break;
            }
            var staged = _inputs[targetId].Staged;
            staged.NextFlushHitByteCeiling = buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes;
            var combined = buffer.TakePending(MemoryAllocator);
            Interlocked.Add(ref _deferredRows, -combined.Count);
            try
            {
                var batchMsg = new StreamEventBatch(combined);
                var stream = _drainingCount > 0
                    ? ProcessWithL1Lock(targetId, batchMsg)
                    : Process(targetId, batchMsg);
                await foreach (var batch in stream)
                {
                    yield return batch;
                }
            }
            finally
            {
                staged.NextFlushHitByteCeiling = false;
                combined.Return();
            }
            if (StagedTreeBuffering && !DeferEveryBatch && staged.ShouldEscalate)
            {
                ActivateStaged(targetId);
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushAll()
        {
            if (_hasStagedData || _drainingCount > 0)
            {
                for (int i = 0; i < _inputs.Length; i++)
                {
                    await foreach (var batch in FlushStaged(i))
                    {
                        yield return batch;
                    }
                }
                _hasStagedData = false;
            }
            for (int i = 0; i < _inputs.Length; i++)
            {
                await foreach (var batch in FlushPending(i))
                {
                    yield return batch;
                }
            }
        }

        protected override async IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            await foreach (var batch in FlushAll())
            {
                yield return batch;
            }
            foreach (var input in _inputs)
            {
                input.Defer.ExitBuffering();
                input.Staged.ClearEscalation();
            }
            _stagedActiveCount = 0;
        }

        // Checkpoints arrive independently of watermarks
        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            return FlushAll();
        }

        // Buffered rows must be visible to a loop before it can settle
        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            return FlushAll();
        }

        private sealed class L1LockToken
        {
            public bool Held;
        }

        private void ActivateStaged(int targetId)
        {
            var staged = _inputs[targetId].Staged;
            if (!staged.Active)
            {
                staged.Active = true;
                _stagedActiveCount++;
            }
        }

        private static bool HasNonZeroIterations(PrimitiveList<uint> iterations)
        {
            return iterations.Span.IndexOfAnyExcept(0u) >= 0;
        }

        private async IAsyncEnumerable<StreamEventBatch> StageBatch(int targetId, StreamEventBatch msg)
        {
            int count = msg.Data.Weights.Count;
            if (count == 0)
            {
                yield break;
            }
            if (HasNonZeroIterations(msg.Data.Iterations))
            {
                await foreach (var part in FlushAllAndProcess(targetId, msg))
                {
                    yield return part;
                }
                yield break;
            }

            // Pump ready outputs before adding to avoid stalling a full channel during staging
            while (TryTakeAvailableOutput(out var preReady))
            {
                _eventsCounter!.Add(preReady!.Data.Weights.Count);
                try
                {
                    yield return preReady;
                }
                finally
                {
                    preReady.Return();
                }
            }

            var staged = _inputs[targetId].Staged;
            long started = Stopwatch.GetTimestamp();
            await staged.AddBatch(msg.Data.EventBatchData, msg.Data.Weights, count, MemoryAllocator);
            _hasStagedData = true;
            _stagedInsertMs!.Record((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            Interlocked.Add(ref _deferredRows, count);

            // Drain any joined outputs already produced by background drainers without blocking
            while (TryTakeAvailableOutput(out var ready))
            {
                _eventsCounter!.Add(ready!.Data.Weights.Count);
                try
                {
                    yield return ready;
                }
                finally
                {
                    ready.Return();
                }
            }

            if (staged.IsDraining)
            {
                if (staged.DrainTask!.IsCompleted)
                {
                    // Drainer finished: collect any remaining outputs and immediately swap if enough data is staged
                    await foreach (var part in FinishStagedDrain(targetId))
                    {
                        yield return part;
                    }
                    if (staged.ActiveBytes >= StagedTreeMinSwapBytes)
                    {
                        StartStagedDrain(targetId);
                    }
                }
                else if (StagedTreeMaxBytes > 0 && staged.ActiveBytes >= StagedTreeMaxBytes)
                {
                    // Optional backpressure cap reached while drainer is still busy
                    await foreach (var part in FinishStagedDrain(targetId))
                    {
                        yield return part;
                    }
                    StartStagedDrain(targetId);
                }
            }
            else if (staged.ActiveBytes >= StagedTreeMinSwapBytes)
            {
                StartStagedDrain(targetId);
            }
        }

        private bool TryTakeAvailableOutput(out StreamEventBatch? ready)
        {
            if (_drainingCount == 0)
            {
                ready = null;
                return false;
            }
            for (int i = 0; i < _inputs.Length; i++)
            {
                var channel = _inputs[i].Staged.DrainChannel;
                if (channel != null && channel.Reader.TryRead(out ready))
                {
                    return true;
                }
            }
            ready = null;
            return false;
        }

        private Task WaitAnyDrainChannelOrTask(Task primary)
        {
            _drainWaits.Clear();
            for (int i = 0; i < _inputs.Length; i++)
            {
                var staged = _inputs[i].Staged;
                var channel = staged.DrainChannel;
                if (channel == null)
                {
                    continue;
                }
                var pending = staged.PendingWaitToRead;
                if (pending != null)
                {
                    if (!pending.IsCompleted)
                    {
                        Interlocked.Increment(ref _stagedChannelWaitReuses);
                        if (_drainWaits.Count == 0)
                        {
                            _drainWaits.Add(primary);
                        }
                        _drainWaits.Add(pending);
                        continue;
                    }
                    // Observe any faulted wait task before discarding
                    _ = pending.Exception;
                    staged.PendingWaitToRead = null;
                }
                if (!channel.Reader.Completion.IsCompleted)
                {
                    var waitTask = channel.Reader.WaitToReadAsync().AsTask();
                    staged.PendingWaitToRead = waitTask;
                    if (_drainWaits.Count == 0)
                    {
                        _drainWaits.Add(primary);
                    }
                    _drainWaits.Add(waitTask);
                }
            }
            if (_drainWaits.Count == 0)
            {
                return primary;
            }
            var wait = Task.WhenAny(_drainWaits);
            _drainWaits.Clear();
            WaitDrainChannelHookForTests?.Invoke();
            return wait;
        }

        private static async ValueTask DrainAndClearChannel(Channel<StreamEventBatch> channel, Task<bool>? pendingWait)
        {
            if (pendingWait != null)
            {
                try
                {
                    await pendingWait.ConfigureAwait(false);
                }
                catch
                {
                    // Observed here; the drainer task itself carries the failure
                }
            }
            await LetGoOfUnread(channel.Reader).ConfigureAwait(false);
        }

        private async IAsyncEnumerable<StreamEventBatch> AcquireL1LockAndDrain(L1LockToken token)
        {
            var l1Lock = _l1Lock!;
            if (l1Lock.Wait(0))
            {
                token.Held = true;
                yield break;
            }

            Interlocked.Increment(ref _l1LockContentions);
            L1LockContendedHookForTests?.Invoke();

            using var waitCts = new CancellationTokenSource();
            var waitTask = l1Lock.WaitAsync(waitCts.Token);
            try
            {
                while (!waitTask.IsCompleted)
                {
                    bool drainedAny = false;
                    while (TryTakeAvailableOutput(out var ready))
                    {
                        drainedAny = true;
                        _eventsCounter!.Add(ready!.Data.Weights.Count);
                        try
                        {
                            yield return ready;
                        }
                        finally
                        {
                            ready.Return();
                        }
                    }
                    if (waitTask.IsCompleted)
                    {
                        break;
                    }
                    if (!drainedAny)
                    {
                        await WaitAnyDrainChannelOrTask(waitTask);
                    }
                }
                await waitTask;
                token.Held = true;
            }
            finally
            {
                if (!token.Held)
                {
                    waitCts.Cancel();
                    if (waitTask.IsCompletedSuccessfully)
                    {
                        l1Lock.Release();
                    }
                    else
                    {
                        _ = waitTask.ContinueWith(static (t, state) =>
                        {
                            _ = t.Exception;
                            if (t.IsCompletedSuccessfully)
                            {
                                try
                                {
                                    ((SemaphoreSlim)state!).Release();
                                }
                                catch (ObjectDisposedException)
                                {
                                }
                            }
                        }, l1Lock, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                    }
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessWithL1Lock(int targetId, StreamEventBatch msg)
        {
            if (_drainingCount == 0)
            {
                await foreach (var part in Process(targetId, msg))
                {
                    yield return part;
                }
                yield break;
            }

            var l1Lock = _l1Lock!;
            _l1LockToken.Held = false;
            try
            {
                await foreach (var ready in AcquireL1LockAndDrain(_l1LockToken))
                {
                    yield return ready;
                }
                await foreach (var part in Process(targetId, msg))
                {
                    yield return part;
                }
            }
            finally
            {
                if (_l1LockToken.Held)
                {
                    _l1LockToken.Held = false;
                    l1Lock.Release();
                }
            }
        }

        private void StartStagedDrain(int targetId)
        {
            var staged = _inputs[targetId].Staged;
            long prevBytes = staged.ActiveBytes;
            var (drainingTree, rows) = staged.SwapForDrain();
            var channel = Channel.CreateBounded<StreamEventBatch>(new BoundedChannelOptions(64) { SingleReader = true, SingleWriter = true });
            var abandonCts = _abandonCts ??= new CancellationTokenSource();
            var drainCts = CancellationTokenSource.CreateLinkedTokenSource(abandonCts.Token);
            var ct = drainCts.Token;
            var l1Lock = _l1Lock ??= new SemaphoreSlim(1, 1);
            Task task;
            try
            {
                task = Task.Factory.StartNew(
                    () => DrainStagedTreeAsync(targetId, drainingTree, rows, channel.Writer, l1Lock, ct),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _scheduler).Unwrap();
            }
            catch
            {
                drainCts.Dispose();
                staged.RevertSwap(prevBytes);
                throw;
            }
            staged.DrainCts = drainCts;
            staged.DrainChannel = channel;
            staged.DrainTask = task;
            _drainingCount++;
            Interlocked.Increment(ref _stagedSwapsCount);
            _stagedSwaps!.Add(1);
        }

        private async Task DrainStagedTreeAsync(int targetId, MultiJoinTreeWriter draining, long stagedRows, ChannelWriter<StreamEventBatch> output, SemaphoreSlim l1Lock, CancellationToken ct)
        {
            long drainedRows = 0;
            try
            {
                using (var iter = draining.Tree.CreateIterator())
                {
                    await iter.SeekFirst();
                    await using var enumerator = iter.GetAsyncEnumerator(ct);
                    int columnCount = _inputs[targetId].Plan.ColumnCount;

                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var chunk = await MultiJoinStagedTree.ReadSortedChunk(enumerator, columnCount, StagedTreeDrainPages, MemoryAllocator);
                        if (chunk == null)
                        {
                            break;
                        }
                        try
                        {
                            await l1Lock.WaitAsync(ct);
                            try
                            {
                                await ProcessPreSortedChunkToChannel(targetId, chunk, output, ct);
                                drainedRows += chunk.Count;
                                Interlocked.Add(ref _deferredRows, -chunk.Count);
                            }
                            finally
                            {
                                l1Lock.Release();
                            }
                        }
                        finally
                        {
                            chunk.Return();
                        }
                    }
                }

                long canceled = stagedRows - drainedRows;
                if (canceled != 0)
                {
                    Interlocked.Add(ref _deferredRows, -canceled);
                }
                await _inputs[targetId].Staged.ClearDraining();
                output.TryComplete();
            }
            catch (Exception ex)
            {
                output.TryComplete(ex);
                throw;
            }
        }

        private async Task ProcessPreSortedChunkToChannel(int targetId, EventBatchWeighted chunk, ChannelWriter<StreamEventBatch> output, CancellationToken ct)
        {
            int count = chunk.Weights.Count;
            if (count == 0)
            {
                return;
            }
            var msg = new StreamEventBatch(chunk);
            var cursor = _cursors[targetId];
            bool joined = false;
            bool canceled = false;
            Task? insert = null;
            if (ParallelInserts && count >= ParallelInsertMinRows && cursor.Program.TableJoins.Length == 0)
            {
                insert = StartStagedInsert(targetId, msg, count);
            }
            long lookupTicks = 0;
            long padTicks = 0;
            try
            {
                JoinHookForTests?.Invoke();
                if (cursor.Start(chunk))
                {
                    while (true)
                    {
                        long started = Stopwatch.GetTimestamp();
                        bool more = await cursor.MoveNext();
                        lookupTicks += Stopwatch.GetTimestamp() - started;
                        if (!more)
                        {
                            break;
                        }
                        var part = cursor.Current;
                        part.Rent(1);
                        try
                        {
                            ct.ThrowIfCancellationRequested();
                            if (!output.TryWrite(part))
                            {
                                Interlocked.Increment(ref _channelWritesBlocked);
                                ChannelWriteBlockedHookForTests?.Invoke();
                                await output.WriteAsync(part, ct);
                            }
                        }
                        catch
                        {
                            part.Return();
                            throw;
                        }
                    }

                    var tableJoins = cursor.Program.TableJoins;
                    for (int t = 0; t < tableJoins.Length; t++)
                    {
                        var table = _tables[tableJoins[t]];
                        if (!table.HasRows)
                        {
                            continue;
                        }
                        await using var drained = table.Drain().GetAsyncEnumerator();
                        while (true)
                        {
                            long started = Stopwatch.GetTimestamp();
                            bool more = await drained.MoveNextAsync();
                            padTicks += Stopwatch.GetTimestamp() - started;
                            if (!more)
                            {
                                break;
                            }
                            var padPart = drained.Current;
                            padPart.Rent(1);
                            try
                            {
                                ct.ThrowIfCancellationRequested();
                                if (!output.TryWrite(padPart))
                                {
                                    Interlocked.Increment(ref _channelWritesBlocked);
                                    ChannelWriteBlockedHookForTests?.Invoke();
                                    await output.WriteAsync(padPart, ct);
                                }
                            }
                            catch
                            {
                                padPart.Return();
                                throw;
                            }
                        }
                    }

                    _lookupMs!.Record((float)Stopwatch.GetElapsedTime(0, lookupTicks).TotalMilliseconds);
                    long beside = cursor.TakeLookupsRunBeside();
                    if (beside > 0)
                    {
                        _parallelLookups!.Add(beside);
                    }
                    if (tableJoins.Length > 0)
                    {
                        _padCorrectionMs!.Record((float)Stopwatch.GetElapsedTime(0, padTicks).TotalMilliseconds);
                    }
                }
                joined = true;
            }
            catch (OperationCanceledException)
            {
                canceled = true;
                throw;
            }
            finally
            {
                if (!joined)
                {
                    AbandonLookups();
                    if (insert != null)
                    {
                        await insert.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                        if (canceled && insert.IsFaulted)
                        {
                            // Cancellation must not mask a real parallel insert failure
                            await insert;
                        }
                    }
                }
            }
            if (insert != null)
            {
                await insert;
            }
            else
            {
                await InsertStaged(targetId, msg, count, false);
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FinishStagedDrain(int targetId)
        {
            var staged = _inputs[targetId].Staged;
            if (!staged.IsDraining)
            {
                yield break;
            }
            Interlocked.Increment(ref _finishStagedDrainEntries);
            var task = staged.DrainTask!;
            var channel = staged.DrainChannel!;
            var drainCts = staged.DrainCts;
            bool finished = false;
            bool handedOut = false;
            try
            {
                // Pump ALL active drain channels while waiting so another drainer holding _l1Lock can never stall
                while (!task.IsCompleted)
                {
                    bool drainedAny = false;
                    while (TryTakeAvailableOutput(out var ready))
                    {
                        drainedAny = true;
                        _eventsCounter!.Add(ready!.Data.Weights.Count);
                        handedOut = true;
                        try
                        {
                            yield return ready;
                            handedOut = false;
                        }
                        finally
                        {
                            ready.Return();
                        }
                    }
                    if (task.IsCompleted)
                    {
                        break;
                    }
                    if (!drainedAny)
                    {
                        await WaitAnyDrainChannelOrTask(task);
                    }
                }

                // Drain any remaining items written to this input's channel before task completed
                while (channel.Reader.TryRead(out var tail))
                {
                    _eventsCounter!.Add(tail.Data.Weights.Count);
                    handedOut = true;
                    try
                    {
                        yield return tail;
                        handedOut = false;
                    }
                    finally
                    {
                        tail.Return();
                    }
                }
                finished = true;
            }
            finally
            {
                var pendingWait = staged.PendingWaitToRead;
                staged.PendingWaitToRead = null;
                staged.DrainCts = null;
                if (staged.DrainTask != null)
                {
                    staged.DrainTask = null;
                    staged.DrainChannel = null;
                    _drainingCount--;
                }
                try
                {
                    if (!finished)
                    {
                        // Consumer stopped early or threw while holding a batch: cancel only this drain
                        drainCts?.Cancel();
                        await DrainAndClearChannel(channel, pendingWait);
                        await task.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                        if (handedOut && task.IsFaulted)
                        {
                            // Consumer stopped before seeing a non-cancellation drainer or parallel insert failure
                            _abandonCts?.Cancel();
                            await task;
                        }
                    }
                    else
                    {
                        await DrainAndClearChannel(channel, pendingWait);
                        if (task.IsFaulted)
                        {
                            _abandonCts?.Cancel();
                        }
                        await task;
                    }
                }
                finally
                {
                    drainCts?.Dispose();
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushStaged(int targetId)
        {
            var staged = _inputs[targetId].Staged;
            if (staged.IsDraining)
            {
                await foreach (var part in FinishStagedDrain(targetId))
                {
                    yield return part;
                }
            }
            if (staged.HasActiveData)
            {
                StartStagedDrain(targetId);
                await foreach (var part in FinishStagedDrain(targetId))
                {
                    yield return part;
                }
            }
        }

        private async Task AbandonStagedDrainsAsync()
        {
            _abandonCts?.Cancel();
            _drainWaits.Clear();
            List<Task>? pending = null;
            List<CancellationTokenSource>? drainCtsList = null;
            for (int i = 0; i < _inputs.Length; i++)
            {
                var staged = _inputs[i].Staged;
                var channel = staged.DrainChannel;
                var task = staged.DrainTask;
                var pendingWait = staged.PendingWaitToRead;
                var drainCts = staged.DrainCts;
                staged.DrainChannel = null;
                staged.DrainTask = null;
                staged.PendingWaitToRead = null;
                staged.DrainCts = null;
                if (drainCts != null)
                {
                    (drainCtsList ??= new List<CancellationTokenSource>()).Add(drainCts);
                }
                if (channel != null)
                {
                    (pending ??= new List<Task>()).Add(DrainAndClearChannel(channel, pendingWait).AsTask());
                }
                else if (pendingWait != null)
                {
                    (pending ??= new List<Task>()).Add(pendingWait.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default));
                }
                if (task != null)
                {
                    (pending ??= new List<Task>()).Add(task.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default));
                }
            }
            _drainingCount = 0;
            if (pending != null)
            {
                await Task.WhenAll(pending);
            }
            if (drainCtsList != null)
            {
                foreach (var cts in drainCtsList)
                {
                    cts.Dispose();
                }
            }
            for (int i = 0; i < _inputs.Length; i++)
            {
                _inputs[i].Staged.ResetInMemory();
            }
            _stagedActiveCount = 0;
            _hasStagedData = false;
        }

        public override async ValueTask DisposeAsync()
        {
            await AbandonStagedDrainsAsync();
            _abandonCts?.Dispose();
            _abandonCts = null;
            AbandonLookups();
            foreach (var input in _inputs)
            {
                input.Defer.ReturnPending();
                input.Defer.ExitBuffering();
                input.ReleaseScratch();
            }
            Volatile.Write(ref _deferredRows, 0);
            DisposeCursors();
            _l1Lock?.Dispose();
            _l1Lock = null;
            await base.DisposeAsync();
        }

        private Task StartInsert(int targetId, StreamEventBatch msg, int count)
        {
            var columns = msg.Data.EventBatchData.Columns;
            for (int i = 0; i < columns.Count; i++)
            {
                // A view works out on first use whether it holds nulls and keeps the answer, two threads may not do that at once
                if (columns[i] is ColumnWithOffset view && view.InnerColumn is Column)
                {
                    view.GetColumnState();
                }
            }
            return Task.Factory.StartNew(
                () => Insert(targetId, msg, count, true),
                CancellationToken.None,
                TaskCreationOptions.None,
                _scheduler).Unwrap();
        }

        private async Task Insert(int targetId, StreamEventBatch msg, int count, bool parallel)
        {
            long started = Stopwatch.GetTimestamp();
            // A large batch updates the indexes of its input side by side
            await _inputs[targetId].Insert(msg.Data.EventBatchData, msg.Data.Weights, count, MemoryAllocator, parallel || (ParallelInserts && count >= ParallelInsertMinRows) ? _scheduler : null);
            _insertMs!.Record((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        private Task StartStagedInsert(int targetId, StreamEventBatch msg, int count)
        {
            var columns = msg.Data.EventBatchData.Columns;
            for (int i = 0; i < columns.Count; i++)
            {
                if (columns[i] is ColumnWithOffset view && view.InnerColumn is Column)
                {
                    view.GetColumnState();
                }
            }
            return Task.Factory.StartNew(
                () => InsertStaged(targetId, msg, count, true),
                CancellationToken.None,
                TaskCreationOptions.None,
                _scheduler).Unwrap();
        }

        private async Task InsertStaged(int targetId, StreamEventBatch msg, int count, bool parallel)
        {
            long started = Stopwatch.GetTimestamp();
            StagedInsertHookForTests?.Invoke(targetId);
            await _inputs[targetId].Insert(msg.Data.EventBatchData, msg.Data.Weights, count, MemoryAllocator, parallel || (ParallelInserts && count >= ParallelInsertMinRows) ? _scheduler : null, preSorted: true, updateDeferSignal: false);
            _insertMs!.Record((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        private void AbandonLookups()
        {
            foreach (var cursor in _cursors)
            {
                cursor.Reset();
            }
            foreach (var cursor in _roundCursors)
            {
                cursor.Reset();
            }
            foreach (var table in _tables)
            {
                table.MatchTotals?.Reset();
                table.PaddedRows?.Reset();
                table.Abandon();
            }
            foreach (var input in _inputs)
            {
                input.AbandonLookups();
            }
        }

        private void DisposeCursors()
        {
            foreach (var cursor in _cursors)
            {
                cursor.Dispose();
            }
            _cursors = Array.Empty<MultiJoinCursor>();
            foreach (var cursor in _roundCursors)
            {
                cursor.Dispose();
            }
            _roundCursors = Array.Empty<MultiJoinCursor>();
            foreach (var table in _tables)
            {
                table.MatchTotals?.Dispose();
                table.PaddedRows?.Dispose();
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> Process(int targetId, StreamEventBatch msg)
        {
            int count = msg.Data.Weights.Count;
            if (count == 0)
            {
                yield break;
            }
            var cursor = _cursors[targetId];
            bool joined = false;
            bool handedOut = false;
            // A pad table reads the rows of this input as they were, the batch may not be stored before it is drained
            Task? insert = null;
            if (ParallelInserts && count >= ParallelInsertMinRows && cursor.Program.TableJoins.Length == 0)
            {
                insert = StartInsert(targetId, msg, count);
            }
            long lookupTicks = 0;
            long padTicks = 0;
            try
            {
                JoinHookForTests?.Invoke();
                if (cursor.Start(msg.Data))
                {
                    // Only the time spent here is counted, not what the rows wait for downstream
                    while (true)
                    {
                        long started = Stopwatch.GetTimestamp();
                        bool more = await cursor.MoveNext();
                        lookupTicks += Stopwatch.GetTimestamp() - started;
                        if (!more)
                        {
                            break;
                        }
                        _eventsCounter!.Add(cursor.CurrentCount);
                        handedOut = true;
                        yield return cursor.Current;
                        handedOut = false;
                    }
                    // Lowest join first: the padded rows one left join adds or removes are a change for the ones above it
                    var tableJoins = cursor.Program.TableJoins;
                    for (int t = 0; t < tableJoins.Length; t++)
                    {
                        var table = _tables[tableJoins[t]];
                        if (!table.HasRows)
                        {
                            continue;
                        }
                        await using var drained = table.Drain().GetAsyncEnumerator();
                        while (true)
                        {
                            long started = Stopwatch.GetTimestamp();
                            bool more = await drained.MoveNextAsync();
                            padTicks += Stopwatch.GetTimestamp() - started;
                            if (!more)
                            {
                                break;
                            }
                            _eventsCounter!.Add(drained.Current.Data.Weights.Count);
                            handedOut = true;
                            yield return drained.Current;
                            handedOut = false;
                        }
                    }
                    _lookupMs!.Record((float)Stopwatch.GetElapsedTime(0, lookupTicks).TotalMilliseconds);
                    long beside = cursor.TakeLookupsRunBeside();
                    if (beside > 0)
                    {
                        _parallelLookups!.Add(beside);
                    }
                    if (tableJoins.Length > 0)
                    {
                        _padCorrectionMs!.Record((float)Stopwatch.GetElapsedTime(0, padTicks).TotalMilliseconds);
                    }
                }
                joined = true;
            }
            finally
            {
                // A catch cannot hold a yield, so the flag tells a run that was cut short
                if (!joined)
                {
                    AbandonLookups();
                    if (insert != null && handedOut)
                    {
                        // Nobody took the rest of the rows, there is no failure of the join to report before the one of the insert
                        await insert;
                    }
                    else if (insert != null)
                    {
                        // The batch is not let go of while it is being stored, the failure of the join is the one reported
                        await insert.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                    }
                }
            }
            if (insert != null)
            {
                await insert;
            }
            else
            {
                // The other inputs were read as they were before this batch, now it becomes part of the stored rows
                await Insert(targetId, msg, count, false);
            }
        }
    }
}
