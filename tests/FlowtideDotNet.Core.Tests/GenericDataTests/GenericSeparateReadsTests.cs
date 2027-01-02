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
using FlowtideDotNet.Core.ColumnStore.ObjectConverter.Resolvers;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using System.Diagnostics;

namespace FlowtideDotNet.Core.Tests.GenericDataTests
{
    /// <summary>
    /// Two reads of one table that load the same changes at different times.
    /// </summary>
    public class GenericSeparateReadsTests
    {
        // A delta load sends a batch per 100 rows
        private const int UserCount = 250;
        // The others have a manager, 24 levels below these
        private const int RootCount = 10;

        private const string OnEachBatch = "ON_EACH_BATCH";
        private const string AfterAllData = "AFTER_ALL_DATA";

        /// <summary>
        /// One read of the table, it loads no further than the test allows.
        /// </summary>
        private sealed class GatedSource(List<FlowtideGenericObject<User>> changes) : GenericDataSource<User>
        {
            private int _index;
            private int _available = changes.Count;
            private int _savedAt;
            private IObjectState<int>? _savedIndex;

            public override TimeSpan? DeltaLoadInterval => default;

            /// <summary>
            /// How far the read had come at its last checkpoint.
            /// </summary>
            public int SavedAt => Volatile.Read(ref _savedAt);

            public void Allow(int count)
            {
                Volatile.Write(ref _available, count);
            }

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
                Volatile.Write(ref _savedAt, _index);
            }

            protected override IEnumerable<FlowtideGenericObject<User>> DeltaLoad(long lastWatermark)
            {
                while (_index < Volatile.Read(ref _available))
                {
                    yield return changes[_index++];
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

        private sealed class GatedStream : FlowtideTestStream
        {
            private readonly List<FlowtideGenericObject<User>> _changes = new List<FlowtideGenericObject<User>>();

            public List<GatedSource> Reads { get; } = new List<GatedSource>();

            public GatedStream(string testName) : base(testName)
            {
                RegisterTableProviders(builder => builder.AddGenericDataTable<User>("users"));
            }

            protected override void AddReadResolvers(IConnectorManager manager)
            {
                manager.AddCustomSource("users", (rel) =>
                {
                    var source = new GatedSource(_changes);
                    Reads.Add(source);
                    return source;
                });
            }

            public void AddAllUsers(string firstName, long watermark)
            {
                for (int i = 1; i <= UserCount; i++)
                {
                    _changes.Add(new FlowtideGenericObject<User>(i.ToString(), new User { UserKey = i, FirstName = firstName, LastName = $"Last{i}", ManagerKey = i > RootCount ? i - RootCount : null }, watermark, false));
                }
            }

            /// <summary>
            /// Lets one read load all changes added so far, and waits for the checkpoint after it.
            /// </summary>
            public async Task Load(int read)
            {
                int count = _changes.Count;
                Reads[read].Allow(count);
                var watch = Stopwatch.StartNew();
                while (Reads[read].SavedAt != count)
                {
                    Assert.True(watch.Elapsed < TimeSpan.FromSeconds(30), "The read did not load the changes.");
                    // Ignored until the source has registered it
                    await Trigger("delta_load_users");
                    await SchedulerTick();
                    await Task.Delay(10);
                }
                await WaitForCheckpointsToSettle();
            }

            public string Rows()
            {
                var rows = GetActualRowsAsVectors();
                return string.Join("; ", Enumerable.Range(0, rows.Count).Select(i => $"{rows.Columns[0].GetValueAt(i, default).AsString} {rows.Columns[1].GetValueAt(i, default).AsLong}"));
            }
        }

        private static Task<GatedStream> Start(string testName, string firstMode, string secondMode)
        {
            // The updates change no column that the second read sends, so only the first read sends rows
            return Start(testName, $@"
                INSERT INTO output
                SELECT
                    u.FirstName,
                    COUNT(*) AS cnt
                FROM users u WITH (WATERMARK_OUTPUT_MODE = {firstMode})
                JOIN users m WITH (WATERMARK_OUTPUT_MODE = {secondMode}) ON u.UserKey = m.UserKey AND u.LastName = m.LastName
                GROUP BY u.FirstName
            ");
        }

        private static async Task<GatedStream> Start(string testName, string sql)
        {
            var stream = new GatedStream(testName);
            stream.AddAllUsers("Before", 1);
            await stream.StartStream(sql, planOptimizerSettings: new PlanOptimizerSettings { OneReadPerTable = false });
            await stream.WaitForUpdate();
            Assert.Equal(2, stream.Reads.Count);
            return stream;
        }

        /// <summary>
        /// The full load of one read ends at another batch number than the other's.
        /// </summary>
        [Theory]
        [InlineData(OnEachBatch, AfterAllData)]
        [InlineData(AfterAllData, OnEachBatch)]
        public async Task InitialLoadInDifferentModesKeepsEveryRow(string firstMode, string secondMode)
        {
            await using var stream = await Start($"{nameof(InitialLoadInDifferentModesKeepsEveryRow)}_{firstMode}", firstMode, secondMode);

            Assert.Equal($"Before {UserCount}", stream.Rows());
        }

        /// <summary>
        /// The read that had loaded the changes sends nothing after the restart, the join still knows how far it has come.
        /// </summary>
        [Theory]
        [InlineData(0, OnEachBatch, AfterAllData, 2)]
        [InlineData(1, OnEachBatch, AfterAllData, 2)]
        [InlineData(0, AfterAllData, OnEachBatch, 2)]
        [InlineData(1, AfterAllData, OnEachBatch, 2)]
        [InlineData(0, AfterAllData, AfterAllData, 1)]
        [InlineData(1, AfterAllData, AfterAllData, 1)]
        public async Task RestartBetweenTheLoadsOfTwoReadsKeepsEveryRow(int loadedBefore, string firstMode, string secondMode, long watermark)
        {
            await using var stream = await Start($"{nameof(RestartBetweenTheLoadsOfTwoReadsKeepsEveryRow)}_{loadedBefore}_{firstMode}_{secondMode}", firstMode, secondMode);

            stream.AddAllUsers("After", watermark);
            await stream.Load(loadedBefore);
            if (watermark > 1)
            {
                // Not half of the change. With the same value as before, the other read looks like it is done
                Assert.Equal($"Before {UserCount}", stream.Rows());
            }
            await stream.InjectFailure(new CrashException("Failed between the loads"));
            await stream.Load(1 - loadedBefore);

            Assert.Equal($"After {UserCount}", stream.Rows());
            Assert.Equal(1, stream.FailureNotificationCount);
        }

        /// <summary>
        /// One read takes two changes in one load and the other in two, so their last batches have different numbers.
        /// </summary>
        [Theory]
        [InlineData(OnEachBatch, AfterAllData, false)]
        [InlineData(AfterAllData, OnEachBatch, false)]
        [InlineData(AfterAllData, AfterAllData, false)]
        [InlineData(OnEachBatch, AfterAllData, true)]
        public async Task ReadsThatSplitTheSameChangesDifferentlyKeepEveryRow(string firstMode, string secondMode, bool restart)
        {
            await using var stream = await Start($"{nameof(ReadsThatSplitTheSameChangesDifferentlyKeepEveryRow)}_{firstMode}_{secondMode}_{restart}", firstMode, secondMode);

            stream.AddAllUsers("Between", 2);
            await stream.Load(0);
            if (restart)
            {
                await stream.InjectFailure(new CrashException("Failed between the loads"));
            }
            stream.AddAllUsers("After", 2);
            await stream.Load(1);
            Assert.Equal($"Between {UserCount}", stream.Rows());

            await stream.Load(0);
            Assert.Equal($"After {UserCount}", stream.Rows());
        }

        /// <summary>
        /// One read starts the loop and the other is joined inside it. Each load waits until the loop has become quiet.
        /// </summary>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        public async Task RestartBetweenTheLoadsOfAReadInALoopKeepsEveryRow(int loadedBefore)
        {
            await using var stream = await Start($"{nameof(RestartBetweenTheLoadsOfAReadInALoopKeepsEveryRow)}_{loadedBefore}", @"
                WITH employees AS (
                    SELECT UserKey, FirstName FROM users WHERE ManagerKey IS NULL
                    UNION ALL
                    SELECT u.UserKey, e.FirstName
                    FROM users u
                    INNER JOIN employees e ON u.ManagerKey = e.UserKey
                )
                INSERT INTO output
                SELECT FirstName, COUNT(*) AS cnt FROM employees GROUP BY FirstName
            ");
            Assert.Equal($"Before {UserCount}", stream.Rows());

            stream.AddAllUsers("After", 2);
            await stream.Load(loadedBefore);
            await stream.InjectFailure(new CrashException("Failed between the loads"));
            await stream.Load(1 - loadedBefore);

            Assert.Equal($"After {UserCount}", stream.Rows());
            Assert.Equal(1, stream.FailureNotificationCount);
        }
    }
}
