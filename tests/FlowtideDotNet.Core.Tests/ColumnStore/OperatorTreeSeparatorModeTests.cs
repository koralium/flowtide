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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Operator trees take the state's mode; the others keep full keys
    public class OperatorTreeSeparatorModeTests : OperatorTestBase, IDisposable
    {
        private readonly string _directory = $"./data/temp/operator_tree_mode_{Guid.NewGuid():N}";
        private readonly TreeDiagnosticsRecorder _recorder = new TreeDiagnosticsRecorder();
        private readonly List<IAsyncDisposable> _operators = new List<IAsyncDisposable>();
        private ReservoirPersistentStorage? _storage;
        private SeparatorMode? _mode = SeparatorMode.Truncated;

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage?.Dispose();
            _storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
            return new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp" },
                SeparatorModeOverride = _mode,
                TreeDiagnostics = _recorder
            };
        }

        void IDisposable.Dispose()
        {
            foreach (var op in _operators)
            {
                op.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            Dispose();
            _storage?.Dispose();
            try
            {
                if (Directory.Exists(_directory))
                {
                    Directory.Delete(_directory, true);
                }
            }
            catch (IOException)
            {
            }
        }

        private static ExecutionDataflowBlockOptions Options()
        {
            return new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 };
        }

        private static ReadRelation Read(string name, int columns)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = new List<string>() { name } },
                BaseSchema = new NamedStruct()
                {
                    Names = Enumerable.Range(0, columns).Select(x => "c" + x).ToList(),
                    Struct = new Struct() { Types = Enumerable.Range(0, columns).Select(_ => (SubstraitBaseType)new AnyType()).ToList() }
                }
            };
        }

        private static FieldReference Field(int index)
        {
            return new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = index } };
        }

        private static MergeJoinRelation Join(Relation left, Relation right, params (int left, int right)[] keys)
        {
            return new MergeJoinRelation()
            {
                Type = JoinType.Inner,
                Left = left,
                Right = right,
                LeftKeys = keys.Select(x => Field(x.left)).ToList(),
                RightKeys = keys.Select(x => Field(x.right)).ToList()
            };
        }

        // a joins b and c: one secondary on input 0
        private static MergeJoinRelation Star3()
        {
            return Join(Join(Read("a", 3), Read("b", 2), (0, 3)), Read("c", 2), (1, 5));
        }

        private (SeparatorMode mode, bool builds, bool holdsLengths) ModeOf(string name)
        {
            Assert.True(_recorder.TryGetTree(name, out var tree), $"{name} is not among {string.Join(", ", _recorder.TreeNames)}");
            var type = tree!.GetType();
            var mode = (SeparatorMode)type.GetField("m_separatorMode", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tree)!;
            var builds = (bool)type.GetProperty("BuildsSeparators", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tree)!;
            // A mode without the separator serializer cuts nothing
            var keys = type.GetMethod("NewInternalKeys", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tree, null)!;
            bool holdsLengths = false;
            if (keys is ColumnKeyStorageContainer columnKeys)
            {
                holdsLengths = columnKeys.SeparatorLengths != null;
            }
            (keys as IDisposable)?.Dispose();
            return (mode, builds, holdsLengths);
        }

        // Named trees take the mode, every other tree keeps full keys
        private void AssertModes(string eligiblePattern, int expectedEligible)
        {
            var envMode = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_SEPARATOR_MODE");
            var automatic = string.IsNullOrWhiteSpace(envMode)
                ? SeparatorMode.Truncated
                : Enum.Parse<SeparatorMode>(envMode, ignoreCase: true);
            var expected = _mode ?? automatic;
            var eligible = new Regex(eligiblePattern);
            int found = 0;
            foreach (var name in _recorder.TreeNames)
            {
                var (mode, builds, holdsLengths) = ModeOf(name);
                if (eligible.IsMatch(name))
                {
                    found++;
                    Assert.True(mode == expected, $"{name} runs {mode}, not {expected}");
                    Assert.True(builds == (expected == SeparatorMode.Truncated), $"{name} builds separators: {builds}");
                    Assert.True(holdsLengths == (expected != SeparatorMode.FullKeys), $"{name} internal lengths mismatch: {holdsLengths}");
                }
                else
                {
                    Assert.True(mode == SeparatorMode.FullKeys, $"{name} is not eligible but runs {mode}");
                    Assert.False(builds, $"{name} is not eligible but builds separators");
                    Assert.False(holdsLengths, $"{name} is not eligible but makes internal pages with lengths");
                }
            }
            Assert.Equal(expectedEligible, found);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(SeparatorMode.Truncated)]
        [InlineData(SeparatorMode.Lengths)]
        public async Task TheBulkMergeJoinTreesTakeTheStateMode(SeparatorMode? mode)
        {
            _mode = mode;
            var op = ColumnBulkMergeJoin.Create(Join(Read("left", 2), Read("right", 2), (0, 2)), FunctionsRegister, Options());
            _operators.Add(op);
            await InitializeOperator(op);
            AssertModes("^1_(left|right)$", 2);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(SeparatorMode.Truncated)]
        [InlineData(SeparatorMode.Lengths)]
        public async Task TheStoreMergeJoinTreesTakeTheStateMode(SeparatorMode? mode)
        {
            _mode = mode;
            var op = new ColumnStoreMergeJoin(Join(Read("left", 2), Read("right", 2), (0, 2)), FunctionsRegister, Options());
            _operators.Add(op);
            await InitializeOperator(op);
            AssertModes("^1_(left|right)$", 2);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(SeparatorMode.Truncated)]
        [InlineData(SeparatorMode.Lengths)]
        public async Task TheMultiJoinPrimaryAndSecondaryTreesTakeTheStateMode(SeparatorMode? mode)
        {
            _mode = mode;
            var op = MultiJoinOperator.Create(MultiJoinPlanBuilder.Discover(Star3(), 9)!, FunctionsRegister, Options());
            _operators.Add(op);
            await InitializeOperator(op);
            // Three primaries and one secondary
            AssertModes(@"^1_(p\d+|s\d+_\d+)$", 4);
        }

        private sealed class KeySink : ColumnGroupedWriteOperator
        {
            public KeySink(WriteRelation relation)
                : base(ExecutionMode.OnCheckpoint, relation, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 })
            {
            }

            public override string DisplayName => "key sink";

            protected override void Checkpoint(long checkpointTime)
            {
            }

            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
            {
                return ValueTask.FromResult<IReadOnlyList<int>>(new List<int>() { 2, 1 });
            }

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                await foreach (var row in rows)
                {
                }
            }
        }

        [Theory]
        [InlineData(null)]
        [InlineData(SeparatorMode.Truncated)]
        [InlineData(SeparatorMode.Lengths)]
        public async Task TheSinkOutputTreeTakesTheStateMode(SeparatorMode? mode)
        {
            _mode = mode;
            var sink = new KeySink(new WriteRelation()
            {
                Input = Read("a", 3),
                NamedObject = new NamedTable() { Names = new List<string>() { "out" } },
                TableSchema = new NamedStruct() { Names = new List<string>() { "v", "a", "b" } }
            });
            _operators.Add(sink);
            await InitializeOperator(sink);
            AssertModes("^1_output$", 1);
        }
    }
}
