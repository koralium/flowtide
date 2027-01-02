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
using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.ObjectConverter.Resolvers;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Tests.GenericDataTests
{
    public class GenericRepeatedWatermarkTests
    {
        // A delta load sends a batch per 100 rows
        private const int UserCount = 250;

        private const string OnEachBatch = "ON_EACH_BATCH";
        private const string AfterAllData = "AFTER_ALL_DATA";

        private sealed class TwoSourceStream : GenericDataTestStream<User>
        {
            private readonly TestDataSource _names;

            public TwoSourceStream(TestDataSource users, TestDataSource names, string testName) : base(users, testName)
            {
                _names = names;
            }

            protected override void AddReadResolvers(IConnectorManager manager)
            {
                base.AddReadResolvers(manager);
                manager.AddCustomSource("names", (rel) => _names);
            }
        }

        /// <summary>
        /// One table that several reads can load, each at its own position.
        /// </summary>
        private sealed class SharedTableSource : GenericDataSource<User>
        {
            private readonly List<FlowtideGenericObject<User>> _changes;
            private readonly int _failAt;
            private bool _failed;
            private int _index;
            // Saved with the checkpoint, so a rollback also takes the read position back
            private IObjectState<int>? _savedIndex;

            public SharedTableSource(List<FlowtideGenericObject<User>> changes, int failAt = -1)
            {
                _changes = changes;
                _failAt = failAt;
            }

            public override TimeSpan? DeltaLoadInterval => default;

            public override async Task Initialize(ReadRelation readRelation, IStateManagerClient stateManagerClient)
            {
                _savedIndex = await stateManagerClient.GetOrCreateObjectStateAsync<int>("index");
                _index = _savedIndex.Value;
                await base.Initialize(readRelation, stateManagerClient);
            }

            public override async Task Checkpoint()
            {
                _savedIndex!.Value = _index;
                await _savedIndex.Commit();
                await base.Checkpoint();
            }

            protected override IEnumerable<FlowtideGenericObject<User>> DeltaLoad(long lastWatermark)
            {
                while (_index < _changes.Count)
                {
                    if (_index == _failAt && !_failed)
                    {
                        _failed = true;
                        throw new CrashException("Failed in the middle of a load");
                    }
                    yield return _changes[_index++];
                }
            }

            protected override IEnumerable<FlowtideGenericObject<User>> FullLoad()
            {
                _index = 0;
                return DeltaLoad(0);
            }

            public override IEnumerable<IObjectColumnResolver> GetCustomConverters()
            {
                yield return new EnumResolver(enumAsStrings: true);
            }
        }

        /// <summary>
        /// Runs the pushes in order until one returns false.
        /// </summary>
        private sealed class PushSource : GenericDataSourceAsync<User>
        {
            private readonly Channel<Func<IDeltaLoadContext<User>, CancellationToken, Task<bool>>> _pushes = Channel.CreateUnbounded<Func<IDeltaLoadContext<User>, CancellationToken, Task<bool>>>();
            private readonly SemaphoreSlim _initialized = new SemaphoreSlim(0);
            private readonly SemaphoreSlim _started = new SemaphoreSlim(0);

            public override bool IsPushBased => true;

            public override TimeSpan? DeltaLoadInterval => default;

            public void Push(Func<IDeltaLoadContext<User>, CancellationToken, Task<bool>> push)
            {
                Assert.True(_pushes.Writer.TryWrite(push));
            }

            public void Push(int rowCount, string firstName)
            {
                Push(async (context, cancellationToken) =>
                {
                    await context.SubmitBatchAsync(Rows(rowCount, firstName), cancellationToken);
                    return true;
                });
            }

            public override Task Initialize(ReadRelation readRelation, IStateManagerClient stateManagerClient)
            {
                _initialized.Release();
                return base.Initialize(readRelation, stateManagerClient);
            }

            /// <summary>
            /// Starts the load once in each run of the stream, a trigger that is not registered yet is ignored.
            /// </summary>
            public async Task Start(FlowtideTestStream stream)
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                // After a failure this waits for the rollback
                await _initialized.WaitAsync(timeout.Token);
                do
                {
                    await stream.Trigger("delta_load_users");
                } while (!await _started.WaitAsync(100, timeout.Token));
            }

            public override async Task RunDeltaLoad(IDeltaLoadContext<User> context, CancellationToken cancellationToken)
            {
                _started.Release();
                while (await (await _pushes.Reader.ReadAsync(cancellationToken))(context, cancellationToken))
                {
                }
            }

            public override IAsyncEnumerable<FlowtideGenericObject<User>> FullLoadAsync()
            {
                return new[] { Row(1, "Before", 1) }.ToAsyncEnumerable();
            }

            public override IEnumerable<IObjectColumnResolver> GetCustomConverters()
            {
                yield return new EnumResolver(enumAsStrings: true);
            }
        }

        private sealed class SharedTableStream : FlowtideTestStream
        {
            private readonly Func<GenericDataSourceAsync<User>> _createSource;
            private readonly List<LongWatermarkValue> _watermarks = new List<LongWatermarkValue>();
            private long _latestValue;
            private long _publishedValue;

            public int ReadCount { get; private set; }

            /// <summary>
            /// The watermark value of the rows the sink last published.
            /// </summary>
            public long PublishedValue => Volatile.Read(ref _publishedValue);

            public SharedTableStream(List<FlowtideGenericObject<User>> users, string testName) : this(() => new SharedTableSource(users), testName)
            {
            }

            public SharedTableStream(Func<GenericDataSourceAsync<User>> createSource, string testName) : base(testName)
            {
                _createSource = createSource;
                RegisterTableProviders(builder => builder.AddGenericDataTable<User>("users"));
            }

            /// <summary>
            /// The watermarks that reached the sink since the last call.
            /// </summary>
            public LongWatermarkValue[] TakeWatermarks()
            {
                lock (_watermarks)
                {
                    var watermarks = _watermarks.ToArray();
                    _watermarks.Clear();
                    return watermarks;
                }
            }

            public long[] TakeBatchIds()
            {
                return TakeWatermarks().Select(x => x.BatchID).ToArray();
            }

            protected override void AddReadResolvers(IConnectorManager manager)
            {
                manager.AddCustomSource("users", (rel) =>
                {
                    ReadCount++;
                    return _createSource();
                });
            }

            protected override void OnWatermark(Watermark watermark)
            {
                base.OnWatermark(watermark);
                if (watermark.Watermarks.TryGetValue("users", out var value) && value is LongWatermarkValue users)
                {
                    lock (_watermarks)
                    {
                        _watermarks.Add(users);
                    }
                    _latestValue = users.Value;
                }
            }

            protected override void OnDataUpdate(EventBatchData actualData)
            {
                base.OnDataUpdate(actualData);
                Volatile.Write(ref _publishedValue, _latestValue);
            }
        }

        /// <summary>
        /// Triggers until the update arrives, a source ignores a trigger until it has started.
        /// </summary>
        private static async Task DeltaLoadUsers(FlowtideTestStream stream)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var update = stream.WaitForUpdate();
            while (!update.IsCompleted)
            {
                await stream.Trigger("delta_load_users");
                await Task.WhenAny(update, Task.Delay(100, timeout.Token));
                timeout.Token.ThrowIfCancellationRequested();
            }
            await update;
        }

        private static IEnumerable<FlowtideGenericObject<User>> Rows(int count, string firstName)
        {
            return Enumerable.Range(1, count).Select(i => Row(i, firstName, 2));
        }

        private static FlowtideGenericObject<User> Row(int key, string firstName, long watermark)
        {
            return new FlowtideGenericObject<User>(key.ToString(), new User { UserKey = key, FirstName = firstName, LastName = $"Last{key}" }, watermark, false);
        }

        private static async Task<TwoSourceStream> StartAndUpdateAllUsers(string testName, string sql)
        {
            var users = new TestDataSource(default);
            var names = new TestDataSource(default);
            for (int i = 1; i <= UserCount; i++)
            {
                users.AddChange(Row(i, "Before", 1));
                names.AddChange(Row(i, "Name", 1));
            }

            var stream = new TwoSourceStream(users, names, testName);
            stream.RegisterTableProviders(builder =>
            {
                builder.AddGenericDataTable<User>("users");
                builder.AddGenericDataTable<User>("names");
            });
            await stream.StartStream(sql);
            await stream.WaitForUpdate();

            // The source holds the checkpoint lock over the whole load, so the next update covers all batches
            for (int i = 1; i <= UserCount; i++)
            {
                users.AddChange(Row(i, "After", 2));
            }
            await DeltaLoadUsers(stream);
            return stream;
        }

        [Fact]
        public async Task WindowAfterJoinKeepsRowsOfEveryDeltaBatch()
        {
            await using var stream = await StartAndUpdateAllUsers(nameof(WindowAfterJoinKeepsRowsOfEveryDeltaBatch), @"
                INSERT INTO output
                SELECT
                    u.UserKey,
                    u.FirstName,
                    ROW_NUMBER() OVER (PARTITION BY u.UserKey ORDER BY n.LastName) AS rn
                FROM users u
                JOIN names n ON u.UserKey = n.UserKey
            ");

            stream.AssertCurrentDataEqual(Enumerable.Range(1, UserCount).Select(i => new { UserKey = i, FirstName = "After", rn = 1L }));
        }

        [Fact]
        public async Task AggregateAfterJoinSeesEveryDeltaBatch()
        {
            await using var stream = await StartAndUpdateAllUsers(nameof(AggregateAfterJoinSeesEveryDeltaBatch), @"
                INSERT INTO output
                SELECT
                    u.FirstName,
                    COUNT(*) AS cnt
                FROM users u
                JOIN names n ON u.UserKey = n.UserKey
                GROUP BY u.FirstName
            ");

            stream.AssertCurrentDataEqual(new[] { new { FirstName = "After", cnt = (long)UserCount } });
        }

        private static async Task<SharedTableStream> StartSelfJoin(List<FlowtideGenericObject<User>> users, string testName, bool oneReadPerTable, int parallelism, string firstMode, string secondMode)
        {
            var stream = new SharedTableStream(users, testName);
            await stream.StartStream(SelfJoin(firstMode, secondMode), parallelism, planOptimizerSettings: new PlanOptimizerSettings { OneReadPerTable = oneReadPerTable });
            await stream.WaitForUpdate();
            return stream;
        }

        private static string SelfJoin(string firstMode, string secondMode)
        {
            return $@"
                INSERT INTO output
                SELECT
                    u.FirstName,
                    COUNT(*) AS cnt
                FROM users u WITH (WATERMARK_OUTPUT_MODE = {firstMode})
                JOIN users m WITH (WATERMARK_OUTPUT_MODE = {secondMode}) ON u.UserKey = m.UserKey AND u.LastName = m.LastName
                GROUP BY u.FirstName
            ";
        }

        private static void AddAllUsers(List<FlowtideGenericObject<User>> users, string firstName, long watermark)
        {
            users.AddRange(Enumerable.Range(1, UserCount).Select(i => Row(i, firstName, watermark)));
        }

        /// <summary>
        /// The update changes no column that the second read sends, so only the first read sends rows.
        /// </summary>
        [Theory]
        [InlineData(true, 1, OnEachBatch, OnEachBatch)]
        [InlineData(true, 2, OnEachBatch, OnEachBatch)]
        [InlineData(false, 1, OnEachBatch, OnEachBatch)]
        [InlineData(false, 2, OnEachBatch, OnEachBatch)]
        [InlineData(true, 1, AfterAllData, AfterAllData)]
        [InlineData(true, 2, AfterAllData, AfterAllData)]
        [InlineData(false, 1, AfterAllData, AfterAllData)]
        [InlineData(false, 2, AfterAllData, AfterAllData)]
        [InlineData(false, 1, OnEachBatch, AfterAllData)]
        [InlineData(false, 1, AfterAllData, OnEachBatch)]
        [InlineData(false, 2, OnEachBatch, AfterAllData)]
        [InlineData(false, 2, AfterAllData, OnEachBatch)]
        public async Task SelfJoinSeesEveryDeltaBatch(bool oneReadPerTable, int parallelism, string firstMode, string secondMode)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = await StartSelfJoin(users, $"{nameof(SelfJoinSeesEveryDeltaBatch)}_{oneReadPerTable}_{parallelism}_{firstMode}_{secondMode}", oneReadPerTable, parallelism, firstMode, secondMode);

            AddAllUsers(users, "After", 2);
            await DeltaLoadUsers(stream);

            stream.AssertCurrentDataEqual(new[] { new { FirstName = "After", cnt = (long)UserCount } });
        }

        /// <summary>
        /// The update changes no column that the read sends, so no batch of the delta sends rows.
        /// </summary>
        [Theory]
        [InlineData(false, OnEachBatch, new long[] { 0, 1, 2 })]
        [InlineData(true, OnEachBatch, new long[] { 0, 1, 2 })]
        [InlineData(false, AfterAllData, new long[] { 2 })]
        [InlineData(true, AfterAllData, new long[] { 2 })]
        public async Task DeltaBatchWithoutSentRowsGetsTheNextBatchId(bool lateMaterialization, string watermarkMode, long[] expectedBatchIds)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = new SharedTableStream(users, $"{nameof(DeltaBatchWithoutSentRowsGetsTheNextBatchId)}_{lateMaterialization}_{watermarkMode}");
            if (lateMaterialization)
            {
                stream.LateMaterialization = FlowtideDotNet.Core.Engine.LateMaterializationMode.ForceOn;
            }
            await stream.StartStream($"INSERT INTO output SELECT UserKey, LastName FROM users WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})");
            await stream.WaitForUpdate();
            stream.TakeBatchIds();

            AddAllUsers(users, "After", 2);
            await DeltaLoadUsers(stream);

            Assert.Equal(expectedBatchIds, stream.TakeBatchIds());
        }

        [Theory]
        [InlineData(OnEachBatch)]
        [InlineData(AfterAllData)]
        public async Task SelfJoinWithAnInitiallyEmptyReadSeesEveryDeltaBatch(string watermarkMode)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = new SharedTableStream(users, $"{nameof(SelfJoinWithAnInitiallyEmptyReadSeesEveryDeltaBatch)}_{watermarkMode}");
            stream.WaitForUpdateDoesNotRequireDataChange();
            await stream.StartStream($@"
                INSERT INTO output
                SELECT m.FirstName, COUNT(*) AS cnt
                FROM users u WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})
                JOIN users m WITH (WATERMARK_OUTPUT_MODE = {watermarkMode}) ON u.UserKey = m.UserKey AND u.LastName = m.LastName
                WHERE m.FirstName = 'After'
                GROUP BY m.FirstName
            ", planOptimizerSettings: new PlanOptimizerSettings { OneReadPerTable = false });
            await stream.WaitForUpdate();
            Assert.Equal(2, stream.ReadCount);
            stream.WaitForUpdateDoesNotRequireDataChange(false);

            AddAllUsers(users, "After", 2);
            // The empty read has sent no watermark, so its first batch is published if the other read loads later
            while (stream.PublishedValue != 2)
            {
                await DeltaLoadUsers(stream);
            }

            stream.AssertCurrentDataEqual(new[] { new { FirstName = "After", cnt = (long)UserCount } });
        }

        [Fact]
        public async Task ValueRepeatedInALaterDeltaLoadKeepsItsRows()
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = await StartSelfJoin(users, nameof(ValueRepeatedInALaterDeltaLoadKeepsItsRows), true, 1, AfterAllData, AfterAllData);
            AddAllUsers(users, "Between", 2);
            await DeltaLoadUsers(stream);

            AddAllUsers(users, "After", 2);
            await DeltaLoadUsers(stream);

            stream.AssertCurrentDataEqual(new[] { new { FirstName = "After", cnt = (long)UserCount } });
        }

        [Theory]
        [InlineData(OnEachBatch, AfterAllData)]
        [InlineData(AfterAllData, OnEachBatch)]
        public async Task LoadThatFailedHalfwayKeepsBothModesAlike(string firstMode, string secondMode)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = new SharedTableStream(() => new SharedTableSource(users, UserCount + 150), $"{nameof(LoadThatFailedHalfwayKeepsBothModesAlike)}_{firstMode}");
            await stream.StartStream(SelfJoin(firstMode, secondMode), planOptimizerSettings: new PlanOptimizerSettings { OneReadPerTable = false });
            await stream.WaitForUpdate();

            foreach (var name in new[] { "Between", "After" })
            {
                AddAllUsers(users, name, 2);
                do
                {
                    // The first update after a failure can be the data from before it
                    await DeltaLoadUsers(stream);
                } while (stream.GetActualRowsAsVectors().Columns[0].GetValueAt(0, default).AsString.ToString() != name);

                stream.AssertCurrentDataEqual(new[] { new { FirstName = name, cnt = (long)UserCount } });
            }
            Assert.True(stream.FailureNotificationCount > 0);
        }

        /// <summary>
        /// With 200 rows the last batch is full, so no rows are left when the load ends.
        /// </summary>
        [Theory]
        [InlineData(UserCount, AfterAllData, false, new long[] { 2 })]
        [InlineData(200, AfterAllData, false, new long[] { 1 })]
        [InlineData(UserCount, AfterAllData, true, new long[] { 2 })]
        [InlineData(200, AfterAllData, true, new long[] { 1 })]
        [InlineData(UserCount, OnEachBatch, false, new long[] { 0, 1, 2 })]
        [InlineData(200, OnEachBatch, false, new long[] { 0, 1 })]
        public async Task DeltaLoadSendsWatermarksAsTheModeSays(int rowCount, string watermarkMode, bool lateMaterialization, long[] expectedBatchIds)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = new SharedTableStream(users, $"{nameof(DeltaLoadSendsWatermarksAsTheModeSays)}_{rowCount}_{watermarkMode}_{lateMaterialization}");
            if (lateMaterialization)
            {
                stream.LateMaterialization = FlowtideDotNet.Core.Engine.LateMaterializationMode.ForceOn;
            }
            await stream.StartStream($"INSERT INTO output SELECT UserKey, FirstName FROM users WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})");
            await stream.WaitForUpdate();
            stream.TakeBatchIds();

            users.AddRange(Enumerable.Range(1, rowCount).Select(i => Row(i, "After", 2)));
            await DeltaLoadUsers(stream);

            Assert.Equal(expectedBatchIds, stream.TakeBatchIds());
            stream.AssertCurrentDataEqual(Enumerable.Range(1, UserCount).Select(i => new { UserKey = i, FirstName = i <= rowCount ? "After" : "Before" }));
        }

        [Theory]
        [InlineData(AfterAllData, new[] { "102#0" })]
        [InlineData(OnEachBatch, new[] { "100#0", "101#0", "102#0" })]
        public async Task LoadWithRisingValuesEndsAtTheLast(string watermarkMode, string[] expectedWatermarks)
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = new SharedTableStream(users, $"{nameof(LoadWithRisingValuesEndsAtTheLast)}_{watermarkMode}");
            await stream.StartStream($"INSERT INTO output SELECT UserKey, FirstName FROM users WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})");
            await stream.WaitForUpdate();
            stream.TakeWatermarks();

            // Each batch has a value of its own
            users.AddRange(Enumerable.Range(0, UserCount).Select(i => Row(i + 1, "After", 100 + i / 100)));
            await DeltaLoadUsers(stream);

            Assert.Equal(expectedWatermarks, stream.TakeWatermarks().Select(x => $"{x.Value}#{x.BatchID}"));
        }

        private static async Task<SharedTableStream> StartPushing(PushSource source, string testName, string watermarkMode = AfterAllData)
        {
            var stream = new SharedTableStream(() => source, testName);
            await stream.StartStream($"INSERT INTO output SELECT UserKey, FirstName FROM users WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})");
            await stream.WaitForUpdate();
            stream.TakeWatermarks();
            await source.Start(stream);
            return stream;
        }

        private static async Task AssertPushed(SharedTableStream stream, int rowCount, string firstName, params long[] expectedBatchIds)
        {
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));

            Assert.Equal(expectedBatchIds, stream.TakeBatchIds());
            stream.AssertCurrentDataEqual(Enumerable.Range(1, rowCount).Select(i => new { UserKey = i, FirstName = firstName }));
        }

        [Theory]
        [InlineData(UserCount, AfterAllData, new long[] { 2 }, new long[] { 5 })]
        [InlineData(200, AfterAllData, new long[] { 1 }, new long[] { 3 })]
        [InlineData(UserCount, OnEachBatch, new long[] { 0, 1, 2 }, new long[] { 3, 4, 5 })]
        [InlineData(200, OnEachBatch, new long[] { 0, 1 }, new long[] { 2, 3 })]
        public async Task PushedTransactionSendsWatermarksAsTheModeSays(int rowCount, string watermarkMode, long[] firstBatchIds, long[] secondBatchIds)
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, $"{nameof(PushedTransactionSendsWatermarksAsTheModeSays)}_{rowCount}_{watermarkMode}", watermarkMode);

            source.Push(rowCount, "Between");
            await AssertPushed(stream, rowCount, "Between", firstBatchIds);

            // A transaction without rows sends no watermark
            source.Push(0, "Empty");
            source.Push(rowCount, "After");
            await AssertPushed(stream, rowCount, "After", secondBatchIds);
        }

        [Theory]
        [InlineData(100, 0, 1)]
        [InlineData(150, 1, 3)]
        public async Task CancelledTransactionStillEnds(int rowCount, long firstBatchId, long secondBatchId)
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, $"{nameof(CancelledTransactionStillEnds)}_{rowCount}");

            source.Push(async (context, cancellationToken) =>
            {
                using var cancellation = new CancellationTokenSource();
                await using var transaction = await context.BeginTransactionAsync(cancellation.Token);
                foreach (var row in Rows(rowCount, "Cancelled"))
                {
                    await transaction.SubmitAsync(row, cancellationToken);
                }
                cancellation.Cancel();
                return true;
            });
            await AssertPushed(stream, rowCount, "Cancelled", firstBatchId);

            source.Push(rowCount, "After");
            await AssertPushed(stream, rowCount, "After", secondBatchId);
        }

        [Theory]
        [InlineData(100, 0)]
        [InlineData(150, 1)]
        public async Task TransactionLeftOpenEndsWithTheLoad(int rowCount, long batchId)
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, $"{nameof(TransactionLeftOpenEndsWithTheLoad)}_{rowCount}");

            source.Push(async (context, cancellationToken) =>
            {
                var transaction = await context.BeginTransactionAsync(cancellationToken);
                foreach (var row in Rows(rowCount, "After"))
                {
                    await transaction.SubmitAsync(row, cancellationToken);
                }
                return false;
            });

            await AssertPushed(stream, rowCount, "After", batchId);
        }

        [Fact]
        public async Task StopDuringATransactionKeepsItsRows()
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, nameof(StopDuringATransactionKeepsItsRows));
            var submitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            source.Push(async (context, cancellationToken) =>
            {
                await using var transaction = await context.BeginTransactionAsync(cancellationToken);
                foreach (var row in Rows(150, "Between"))
                {
                    await transaction.SubmitAsync(row, cancellationToken);
                }
                submitted.SetResult();
                await stopping.Task.WaitAsync(cancellationToken);
                return true;
            });
            await submitted.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var stop = stream.StopStream();
            stopping.SetResult();
            await stop.WaitAsync(TimeSpan.FromSeconds(30));
            await AssertPushed(stream, 150, "Between", 1);

            await stream.StartStream();
            await source.Start(stream);
            source.Push(150, "After");
            await AssertPushed(stream, 150, "After", 3);
        }

        [Fact]
        public async Task PushedRowThatCannotBeReadFailsTheStream()
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, nameof(PushedRowThatCannotBeReadFailsTheStream));

            source.Push(async (context, cancellationToken) =>
            {
                await context.SubmitBatchAsync(Rows(150, "After").Append(new FlowtideGenericObject<User>("151", null, 2, false)), cancellationToken);
                return true;
            });

            var exception = await Assert.ThrowsAnyAsync<Exception>(() => stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.Contains("input was null", exception.ToString());
            Assert.Empty(stream.TakeWatermarks());
        }

        [Fact]
        public async Task TransactionThatFailsIsRolledBack()
        {
            var source = new PushSource();
            await using var stream = await StartPushing(source, nameof(TransactionThatFailsIsRolledBack));

            source.Push(async (context, cancellationToken) =>
            {
                var transaction = await context.BeginTransactionAsync(cancellationToken);
                foreach (var row in Rows(150, "Failed"))
                {
                    await transaction.SubmitAsync(row, cancellationToken);
                }
                throw new CrashException("Failed in the middle of a transaction");
            });
            await source.Start(stream);
            source.Push(50, "After");

            // Rows of the failed transaction would show as rows above 50
            await AssertPushed(stream, 50, "After", 0);
            Assert.Equal(1, stream.FailureNotificationCount);
        }

        [Fact]
        public async Task ValueRepeatedAfterARestartKeepsRowsOfEveryDeltaBatch()
        {
            var users = new List<FlowtideGenericObject<User>>();
            AddAllUsers(users, "Before", 1);
            await using var stream = await StartSelfJoin(users, nameof(ValueRepeatedAfterARestartKeepsRowsOfEveryDeltaBatch), true, 1, AfterAllData, AfterAllData);
            AddAllUsers(users, "Between", 2);
            await DeltaLoadUsers(stream);

            await stream.StopStream();
            await stream.StartStream();
            AddAllUsers(users, "After", 2);
            await DeltaLoadUsers(stream);

            stream.AssertCurrentDataEqual(new[] { new { FirstName = "After", cnt = (long)UserCount } });
        }
    }
}
