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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Operators.LateMaterialization
{
    // A row store of its own: tells rows apart, counts them
    internal sealed class RowContentStore : IDisposable, IRowHeapVisitor, IRowStoreOwner
    {
        // What comparing a row with a stored row gave
        private const byte Same = 0;
        private const byte Differs = 1;

        // A stored content: its reference, its weight, the batch row when new
        private readonly record struct Stored(ulong Reference, long Weight, int Row);

        private readonly RowStoreHostLayout _layout;
        private readonly IMemoryAllocator _memoryAllocator;
        private readonly IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage> _tree;
        private readonly IBPlusTreeBulkInserter<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage> _inserter;
        private readonly IBplusTreeBulkSearch<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage, RowStoreHostKeyComparer> _searcher;
        private readonly RowStore _store;
        private readonly RowHeapReader _reader;
        private readonly BatchSorter _sorter;
        private readonly int _keyColumns;
        private readonly DataValueContainer _left = new DataValueContainer();
        private ColumnRowReference[] _keys = Array.Empty<ColumnRowReference>();
        private ColumnRowReference[] _values = Array.Empty<ColumnRowReference>();
        private ulong[] _hashes = Array.Empty<ulong>();
        private ulong[] _references = Array.Empty<ulong>();
        private long[] _weights = Array.Empty<long>();
        private long[] _net = Array.Empty<long>();
        private bool[] _retire = Array.Empty<bool>();
        private bool[] _found = Array.Empty<bool>();
        private ulong[] _storedReferences = Array.Empty<ulong>();
        private ulong[] _compare = Array.Empty<ulong>();
        private int[] _entries = Array.Empty<int>();
        private int[] _match = Array.Empty<int>();
        private int[] _contents = Array.Empty<int>();
        private int _contentCount;
        // Filled only when two contents meet under one hash
        private readonly Dictionary<int, List<int>> _more = new Dictionary<int, List<int>>();
        private readonly Dictionary<int, List<Stored>> _others = new Dictionary<int, List<Stored>>();
        private readonly Dictionary<int, List<Stored>> _resolved = new Dictionary<int, List<Stored>>();
        private readonly List<ulong> _retired = new List<ulong>();
        private byte[] _states = Array.Empty<byte>();
        private byte[] _writes = Array.Empty<byte>();
        private int[] _leaders = Array.Empty<int>();
        private int[] _sorted = Array.Empty<int>();
        private int[] _tags = Array.Empty<int>();
        private int[] _searchSorted = Array.Empty<int>();
        private int[] _writeSorted = Array.Empty<int>();
        private int[] _writeTags = Array.Empty<int>();
        private int[] _rows = Array.Empty<int>();
        private int[] _rowOrder = Array.Empty<int>();
        private int[] _sizes = Array.Empty<int>();
        private int[] _sizeSums = Array.Empty<int>();
        private EventBatchData? _verifyBatch;
        private IObjectState<RowStoreHostLayoutRecord>? _newRecord;
        private int _waiters;
        private readonly SemaphoreSlim _lock = new SemaphoreSlim(1, 1);
        private volatile bool _failed;
        private bool _disposed;

        private RowContentStore(
            RowStoreHostLayout layout,
            IMemoryAllocator memoryAllocator,
            IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage> tree,
            RowStore store,
            RowHeapReader reader)
        {
            _layout = layout;
            _memoryAllocator = memoryAllocator;
            _tree = tree;
            _store = store;
            _reader = reader;
            _keyColumns = layout.KeyColumns.Count + 1;
            _sorter = new BatchSorter(_keyColumns);
            _inserter = tree.CreateBulkInserter();
            _searcher = tree.CreateBulkSearcher(new RowStoreHostKeyComparer(Order(_keyColumns)));
        }

        public RowStore Store => _store;

        public RowStoreHostLayout Layout => _layout;

        // Test hook, replaces the hash of the stored columns
        internal Func<ulong, ulong>? HashHookForTests { get; set; }

        // Rows compared with a stored row of equal hash
        internal long VerifiedRows { get; private set; }

        // Stored pages read back from storage to compare
        internal long VerifyColdLoads => _reader.ColdLoads;

        // Calls that wait for the lock right now
        internal int WaitersForTests => Volatile.Read(ref _waiters);

        // Rows that met another row under their hash
        internal long Collisions { get; private set; }

        // Entries and leaves the last batch wrote
        internal int LastWrites { get; private set; }

        internal int LastLeafHits { get; private set; }

        private static List<int> Order(int count)
        {
            var order = new List<int>(count);
            for (int i = 0; i < count; i++)
            {
                order.Add(i);
            }
            return order;
        }

        // Rows are told apart by layout.KeyColumns and their stored values
        // A row found under its hash is read back and compared
        public static async Task<RowContentStore> CreateAsync(
            IStateManagerClient stateManagerClient,
            string treeName,
            string storeName,
            RowStoreHostLayout layout,
            RowHeapOptions heapOptions,
            IMemoryAllocator memoryAllocator)
        {
            if (layout.DeferredColumns.Count == 0)
            {
                throw new InvalidOperationException($"Row store '{storeName}' has no column to store.");
            }
            var mode = RowStoreMode.Content;
            var record = await stateManagerClient.GetOrCreateObjectStateAsync<RowStoreHostLayoutRecord>($"{storeName}_layout");
            var stored = record.Value;
            if (stored != null && !stored.Matches(layout, mode))
            {
                throw new InvalidOperationException($"Row store '{storeName}' is stored with another layout than the stream asks for, it needs new state.");
            }
            int keyColumns = layout.KeyColumns.Count + 1;
            var tree = await stateManagerClient.GetOrCreateTree(treeName,
                new BPlusTreeOptions<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>()
                {
                    Comparer = new RowStoreHostKeyComparer(Order(keyColumns)),
                    KeySerializer = new NormalizeKeyStorageSerializer(Order(keyColumns), memoryAllocator),
                    // Reference, weight, and the other contents of the same hash
                    ValueSerializer = new NormalizeValueSerializer(Order(3), memoryAllocator),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = memoryAllocator
                });
            // The store retires rows, which its keyed mode does
            var store = await RowStore.CreateAsync(stateManagerClient, storeName, layout.DeferredColumns.Count, new RowStoreOptions() { Mode = RowStoreMode.Keyed, Heap = heapOptions }, memoryAllocator);
            RowHeapReader reader;
            try
            {
                reader = store.CreateReader();
            }
            catch
            {
                store.Dispose();
                throw;
            }
            var content = new RowContentStore(layout, memoryAllocator, tree, store, reader);
            if (stored == null)
            {
                record.Value = RowStoreHostLayoutRecord.From(layout, mode);
                content._newRecord = record;
            }

            return content;
        }

        private void EnsureCapacity(int count)
        {
            if (_states.Length < count)
            {
                int size = Math.Max(count, 1024);
                _keys = new ColumnRowReference[size];
                _values = new ColumnRowReference[size];
                _hashes = new ulong[size];
                _references = new ulong[size];
                _weights = new long[size];
                _net = new long[size];
                _retire = new bool[size];
                _found = new bool[size];
                _storedReferences = new ulong[size];
                _compare = new ulong[size];
                _entries = new int[size];
                _match = new int[size];
                _contents = new int[size];
                _states = new byte[size];
                _writes = new byte[size];
                _leaders = new int[size];
                _sorted = new int[size];
                _tags = new int[size];
                _searchSorted = new int[size];
                _writeSorted = new int[size];
                _writeTags = new int[size];
                _rows = new int[size];
                _rowOrder = new int[size];
                _sizes = new int[size];
                _sizeSums = new int[size];
            }
        }

        private bool[] _nullRows = [];

        // Gives every row its reference, references gets one value per row.
        // A row of nulls gets the null reference.
        public async ValueTask ApplyAsync(EventBatchData batch, PrimitiveList<int> weights, Column references)
        {
            await EnterAsync().ConfigureAwait(false);
            List<Column>? owned = null;
            try
            {
                // An always-null column gets real rows for the batch
                owned = RowStoreHost.WithoutAlwaysNullColumns(batch, weights.Count, _memoryAllocator, out var rows);
                await ApplyCoreAsync(rows, weights, references).ConfigureAwait(false);
                await _store.CompactAsync().ConfigureAwait(false);
            }
            catch
            {
                _failed = true;
                throw;
            }
            finally
            {
                if (owned != null)
                {
                    for (int i = 0; i < owned.Count; i++)
                    {
                        owned[i].Dispose();
                    }
                }
                _lock.Release();
            }
        }

        private int[] _releaseOrder = [];
        private readonly DataValueContainer _releaseValue = new DataValueContainer();
        // A release only takes back what is held
        private bool _releasing;

        private InvalidOperationException NotHeld()
        {
            return new InvalidOperationException($"Row store '{_store.Name}' is asked to take back a row it does not hold, its counts and its host's rows disagree.");
        }

        // Appends the referenced rows' columns; row i is reference rowOrder[i]
        public async ValueTask GatherAsync(IColumn references, int count, Column[] output, int[] rowOrder)
        {
            await EnterAsync().ConfigureAwait(false);
            try
            {
                var heapColumns = new int[output.Length];
                for (int k = 0; k < heapColumns.Length; k++)
                {
                    heapColumns[k] = k;
                }
                await _reader.GatherAsync(references, count, heapColumns, output, rowOrder).ConfigureAwait(false);
            }
            finally
            {
                _lock.Release();
            }
        }

        // Shows the stored rows to a visitor, page by page
        public async ValueTask VisitAsync(IColumn references, int count, int[] rowOrder, IRowHeapVisitor visitor)
        {
            await EnterAsync().ConfigureAwait(false);
            try
            {
                await _reader.VisitAsync(references, count, rowOrder, visitor).ConfigureAwait(false);
            }
            finally
            {
                _lock.Release();
            }
        }

        // As ApplyAsync for a batch whose stored columns hold real rows
        public async ValueTask AcquireAsync(EventBatchData batch, PrimitiveList<int> weights, Column references)
        {
            await EnterAsync().ConfigureAwait(false);
            try
            {
                await ApplyCoreAsync(batch, weights, references).ConfigureAwait(false);
                await _store.CompactAsync().ConfigureAwait(false);
            }
            catch
            {
                _failed = true;
                throw;
            }
            finally
            {
                _lock.Release();
            }
        }

        // Takes one row back per reference, reading its stored values
        public async ValueTask ReleaseAsync(IColumn references, int count)
        {
            await EnterAsync().ConfigureAwait(false);
            var deferred = _layout.DeferredColumns;
            var gathered = new Column[deferred.Count];
            Column? stored = null;
            Column? unused = null;
            PrimitiveList<int>? weights = null;
            try
            {
                stored = Column.Create(_memoryAllocator);
                int nulls = 0;
                for (int i = 0; i < count; i++)
                {
                    if (references.GetTypeAt(i, default) == ArrowTypeId.Null)
                    {
                        // A row of nulls: counted under its values
                        nulls++;
                    }
                    else
                    {
                        references.GetValueAt(i, _releaseValue, default);
                        stored.Add(_releaseValue);
                    }
                }
                int found = stored.Count;
                var heapColumns = new int[deferred.Count];
                for (int k = 0; k < gathered.Length; k++)
                {
                    gathered[k] = Column.Create(_memoryAllocator);
                    heapColumns[k] = k;
                }
                if (found > 0)
                {
                    if (_releaseOrder.Length < found)
                    {
                        _releaseOrder = new int[found];
                    }
                    // Sorted by reference inside, a page is read once
                    await _reader.GatherAsync(stored, found, heapColumns, gathered, _releaseOrder).ConfigureAwait(false);
                }
                var columns = new IColumn[_layout.ColumnCount];
                Array.Fill(columns, AlwaysNullColumn.Instance);
                weights = new PrimitiveList<int>(_memoryAllocator);
                for (int k = 0; k < gathered.Length; k++)
                {
                    for (int i = 0; i < nulls; i++)
                    {
                        gathered[k].Add(NullValue.Instance);
                    }
                    columns[deferred[k]] = gathered[k];
                }
                for (int i = 0; i < found + nulls; i++)
                {
                    weights.Add(-1);
                }
                unused = Column.Create(_memoryAllocator);
                _releasing = true;
                try
                {
                    await ApplyCoreAsync(new EventBatchData(columns), weights, unused).ConfigureAwait(false);
                }
                finally
                {
                    _releasing = false;
                }
                for (int i = 0; i < found; i++)
                {
                    // The copy that was matched must be the one given back
                    stored.GetValueAt(_releaseOrder[i], _releaseValue, default);
                    long given = _releaseValue.AsLong;
                    unused.GetValueAt(i, _releaseValue, default);
                    if (_releaseValue.Type == ArrowTypeId.Null || _releaseValue.AsLong != given)
                    {
                        throw NotHeld();
                    }
                }
                await _store.CompactAsync().ConfigureAwait(false);
            }
            catch
            {
                _failed = true;
                throw;
            }
            finally
            {
                for (int k = 0; k < gathered.Length; k++)
                {
                    gathered[k]?.Dispose();
                }
                stored?.Dispose();
                unused?.Dispose();
                weights?.Dispose();
                _lock.Release();
            }
        }

        // One call at a time: a checkpoint's save runs next to new batches
        private async ValueTask EnterAsync()
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            Interlocked.Increment(ref _waiters);
            try
            {
                await _lock.WaitAsync().ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _waiters);
            }
            if (_disposed)
            {
                _lock.Release();
                throw new ObjectDisposedException(nameof(RowContentStore));
            }
            if (_failed)
            {
                _lock.Release();
                throw new InvalidOperationException($"Row store '{_store.Name}' failed in an earlier call, it is opened anew from the last checkpoint.");
            }
        }

        private async ValueTask ApplyCoreAsync(EventBatchData batch, PrimitiveList<int> weights, Column references)
        {
            int count = weights.Count;
            LastWrites = 0;
            LastLeafHits = 0;
            if (count == 0)
            {
                return;
            }
            EnsureCapacity(count);
            HashStoredValues(batch, count);
            var keyColumns = new IColumn[_keyColumns];
            for (int k = 0; k < _layout.KeyColumns.Count; k++)
            {
                keyColumns[k] = batch.Columns[_layout.KeyColumns[k]];
            }
            using var hashColumn = Column.Create(_memoryAllocator);
            using var referenceColumn = Column.Create(_memoryAllocator);
            using var weightColumn = Column.Create(_memoryAllocator);
            using var othersColumn = Column.Create(_memoryAllocator);
            for (int i = 0; i < count; i++)
            {
                hashColumn.Add(new Int64Value((long)_hashes[i]));
                referenceColumn.Add(new RowRefValue(0));
                weightColumn.Add(new Int64Value(0));
                othersColumn.Add(NullValue.Instance);
                _retire[i] = false;
                _sorted[i] = i;
            }
            keyColumns[_keyColumns - 1] = hashColumn;
            var keyBatch = new EventBatchData(keyColumns);
            var valueBatch = new EventBatchData(new IColumn[] { referenceColumn, weightColumn, othersColumn });
            for (int i = 0; i < count; i++)
            {
                _keys[i] = new ColumnRowReference() { referenceBatch = keyBatch, RowIndex = i };
                _values[i] = new ColumnRowReference() { referenceBatch = valueBatch, RowIndex = i };
            }
            _more.Clear();
            _others.Clear();
            _resolved.Clear();
            _retired.Clear();

            SortWaiting(keyBatch, count);
            int entries = GroupRows(batch, weights, count);
            await FindEntriesAsync(entries).ConfigureAwait(false);
            await MatchAsync(batch).ConfigureAwait(false);
            int append = Resolve(entries, referenceColumn, weightColumn);
            if (_releasing && append > 0)
            {
                // A content that is not stored cannot be given back
                throw NotHeld();
            }
            if (append > 0)
            {
                await AppendAsync(batch, append).ConfigureAwait(false);
            }

            int writes = 0;
            for (int i = 0; i < entries; i++)
            {
                int entry = _searchSorted[i];
                if (_writes[entry] == 1)
                {
                    WriteValue(entry, referenceColumn, weightColumn, othersColumn);
                }
                if (_writes[entry] != 0)
                {
                    _writeSorted[writes] = entry;
                    _writeTags[writes] = writes;
                    writes++;
                }
            }
            if (writes > 0)
            {
                await _inserter.ApplyBatch(_keys, _values, writes, _writeSorted, _writeTags, new WriteMutator(this), WriteBytes(writes)).ConfigureAwait(false);
                LastWrites = writes;
                LastLeafHits = _inserter.LeafHitCount;
            }

            // Only nulls stored: the null reference, as padded rows
            var nulls = NullRows(batch, count);
            for (int i = 0; i < count; i++)
            {
                if (nulls != null && nulls[i])
                {
                    references.Add(NullValue.Instance);
                }
                else
                {
                    references.Add(new RowRefValue(_references[_leaders[i]]));
                }
            }
            for (int i = 0; i < _contentCount; i++)
            {
                int leader = _contents[i];
                if (_retire[leader])
                {
                    // Sent with this batch, freed after the next checkpoint
                    await _store.RetireAsync(_references[leader]).ConfigureAwait(false);
                }
            }
            for (int i = 0; i < _retired.Count; i++)
            {
                await _store.RetireAsync(_retired[i]).ConfigureAwait(false);
            }
        }

        // Marks rows that store only nulls, null without any
        private bool[]? NullRows(EventBatchData batch, int count)
        {
            var deferred = _layout.DeferredColumns;
            for (int k = 0; k < deferred.Count; k++)
            {
                // The common case: a column without a null.
                // A column of mixed types does not count its nulls.
                if (batch.Columns[deferred[k]] is Column column && column.Type != ArrowTypeId.Union && column.GetNullCount() == 0)
                {
                    return null;
                }
            }
            if (_nullRows.Length < count)
            {
                _nullRows = new bool[count];
            }
            bool any = false;
            for (int i = 0; i < count; i++)
            {
                bool all = true;
                for (int k = 0; k < deferred.Count && all; k++)
                {
                    all = batch.Columns[deferred[k]].GetTypeAt(i, default) == ArrowTypeId.Null;
                }
                _nullRows[i] = all;
                any |= all;
            }
            return any ? _nullRows : null;
        }

        // One entry per key and hash, equal rows share a leader
        private int GroupRows(EventBatchData batch, PrimitiveList<int> weights, int count)
        {
            int entries = 0;
            _contentCount = 0;
            int at = 0;
            while (at < count)
            {
                int tag = _tags[at];
                int entry = _sorted[at];
                int end = at;
                while (end < count && _tags[end] == tag)
                {
                    entry = Math.Min(entry, _sorted[end]);
                    end++;
                }
                _net[entry] = 0;
                _match[entry] = -1;
                _entries[entry] = entry;
                _contents[_contentCount++] = entry;
                List<int>? differ = null;
                for (int j = at; j < end; j++)
                {
                    int row = _sorted[j];
                    if (row == entry || SameStoredValues(batch, entry, row))
                    {
                        _leaders[row] = entry;
                        _net[entry] += weights[row];
                    }
                    else
                    {
                        // Another content under this hash, it never happens by chance
                        (differ ??= new List<int>()).Add(row);
                    }
                }
                if (differ != null)
                {
                    GroupOthers(batch, weights, entry, differ);
                }
                _searchSorted[entries++] = entry;
                at = end;
            }
            return entries;
        }

        // The rows of an entry that differ from its first content
        private void GroupOthers(EventBatchData batch, PrimitiveList<int> weights, int entry, List<int> differ)
        {
            var leaders = new List<int>();
            _more.Add(entry, leaders);
            while (differ.Count > 0)
            {
                int leader = differ[0];
                _net[leader] = 0;
                _match[leader] = -1;
                _entries[leader] = entry;
                _contents[_contentCount++] = leader;
                leaders.Add(leader);
                Collisions++;
                var left = new List<int>();
                foreach (var row in differ)
                {
                    if (row == leader || SameStoredValues(batch, leader, row))
                    {
                        _leaders[row] = leader;
                        _net[leader] += weights[row];
                    }
                    else
                    {
                        left.Add(row);
                    }
                }
                differ = left;
            }
        }

        // Reads what is stored under each entry's key
        private async ValueTask FindEntriesAsync(int entries)
        {
            for (int i = 0; i < entries; i++)
            {
                _found[_searchSorted[i]] = false;
            }
            await _searcher.Start(_keys, entries, _searchSorted).ConfigureAwait(false);
            while (await _searcher.MoveNextLeaf().ConfigureAwait(false))
            {
                var stored = _searcher.CurrentLeaf.values._data;
                var results = _searcher.CurrentResults;
                for (int r = 0; r < results.Count; r++)
                {
                    int found = results[r].LowerBound;
                    if (found < 0)
                    {
                        continue;
                    }
                    int entry = results[r].KeyIndex;
                    _found[entry] = true;
                    stored.Columns[0].GetValueAt(found, _left, default);
                    _storedReferences[entry] = (ulong)_left.AsLong;
                    stored.Columns[1].GetValueAt(found, _left, default);
                    _weights[entry] = _left.AsLong;
                    stored.Columns[2].GetValueAt(found, _left, default);
                    if (_left.Type != ArrowTypeId.Null)
                    {
                        // Other contents of the same hash: reference, weight, ...
                        var list = _left.AsList;
                        var others = new List<Stored>(list.Count / 2);
                        for (int k = 0; k + 1 < list.Count; k += 2)
                        {
                            others.Add(new Stored((ulong)list.GetAt(k).AsLong, list.GetAt(k + 1).AsLong, -1));
                        }
                        _others.Add(entry, others);
                    }
                }
            }
        }

        // Finds the stored row that equals each content
        private async ValueTask MatchAsync(EventBatchData batch)
        {
            int longest = 0;
            foreach (var others in _others.Values)
            {
                longest = Math.Max(longest, others.Count);
            }
            // Position 0 is the entry's first stored row, the others follow
            for (int position = 0; position <= longest; position++)
            {
                int n = 0;
                for (int i = 0; i < _contentCount; i++)
                {
                    int leader = _contents[i];
                    int entry = _entries[leader];
                    if (_match[leader] >= 0 || !_found[entry])
                    {
                        continue;
                    }
                    if (position == 0)
                    {
                        _compare[leader] = _storedReferences[entry];
                    }
                    else if (_others.TryGetValue(entry, out var others) && position <= others.Count)
                    {
                        _compare[leader] = others[position - 1].Reference;
                    }
                    else
                    {
                        continue;
                    }
                    _states[leader] = Same;
                    _rows[n++] = leader;
                }
                if (n == 0)
                {
                    continue;
                }
                await VerifyAsync(batch, n).ConfigureAwait(false);
                for (int i = 0; i < n; i++)
                {
                    int leader = _rows[i];
                    if (_states[leader] == Same)
                    {
                        _match[leader] = position;
                    }
                    else
                    {
                        Collisions++;
                    }
                }
            }
        }

        // Decides each entry's write, returns how many new rows are stored
        private int Resolve(int entries, Column referenceColumn, Column weightColumn)
        {
            int append = 0;
            for (int i = 0; i < entries; i++)
            {
                int entry = _searchSorted[i];
                long net = _net[entry];
                bool simple = (_more.Count == 0 || !_more.ContainsKey(entry)) && (_others.Count == 0 || !_others.ContainsKey(entry));
                if (simple && !_found[entry])
                {
                    // Not stored yet: a new row, also at weight zero
                    _rows[append++] = entry;
                    weightColumn.UpdateAt(entry, new Int64Value(net));
                    _retire[entry] = net == 0;
                    _writes[entry] = net == 0 ? (byte)0 : (byte)1;
                }
                else if (simple && _match[entry] == 0)
                {
                    long weight = _weights[entry] + net;
                    if (_releasing && weight < 0)
                    {
                        throw NotHeld();
                    }
                    _references[entry] = _storedReferences[entry];
                    if (weight == 0)
                    {
                        _retired.Add(_storedReferences[entry]);
                        _writes[entry] = 2;
                    }
                    else
                    {
                        referenceColumn.UpdateAt(entry, new RowRefValue(_storedReferences[entry]));
                        weightColumn.UpdateAt(entry, new Int64Value(weight));
                        _writes[entry] = net == 0 ? (byte)0 : (byte)1;
                    }
                }
                else
                {
                    append = ResolveShared(entry, append);
                }
            }
            return append;
        }

        // An entry that holds, or gets, more than one content
        private int ResolveShared(int entry, int append)
        {
            var stored = new List<Stored>();
            if (_found[entry])
            {
                stored.Add(new Stored(_storedReferences[entry], _weights[entry], -1));
                if (_others.TryGetValue(entry, out var others))
                {
                    stored.AddRange(others);
                }
            }
            int existing = stored.Count;
            int before = append;
            bool changed = _net[entry] != 0;
            append = ResolveContent(entry, stored, existing, append);
            if (_more.TryGetValue(entry, out var leaders))
            {
                foreach (var leader in leaders)
                {
                    changed |= _net[leader] != 0;
                    append = ResolveContent(leader, stored, existing, append);
                }
            }
            for (int k = stored.Count - 1; k >= 0; k--)
            {
                if (_releasing && stored[k].Weight < 0)
                {
                    throw NotHeld();
                }
                if (stored[k].Weight == 0)
                {
                    // The last copy left, the row is freed
                    _retired.Add(stored[k].Reference);
                    stored.RemoveAt(k);
                }
            }
            if (!changed && append == before)
            {
                // Every weight stays as it is stored
                _writes[entry] = 0;
                return append;
            }
            _resolved[entry] = stored;
            _writes[entry] = stored.Count > 0 ? (byte)1 : (_found[entry] ? (byte)2 : (byte)0);
            return append;
        }

        private int ResolveContent(int leader, List<Stored> stored, int existing, int append)
        {
            long net = _net[leader];
            int match = _match[leader];
            if (match >= 0 && match < existing)
            {
                _references[leader] = stored[match].Reference;
                stored[match] = new Stored(stored[match].Reference, stored[match].Weight + net, -1);
                return append;
            }
            _rows[append++] = leader;
            if (net == 0)
            {
                _retire[leader] = true;
            }
            else
            {
                // Its reference is known once the row is stored
                stored.Add(new Stored(0, net, leader));
            }
            return append;
        }

        // Puts an entry's contents into its value row
        private void WriteValue(int entry, Column referenceColumn, Column weightColumn, Column othersColumn)
        {
            if (!_resolved.TryGetValue(entry, out var stored))
            {
                referenceColumn.UpdateAt(entry, new RowRefValue(_references[entry]));
                return;
            }
            var first = stored[0];
            referenceColumn.UpdateAt(entry, new RowRefValue(first.Row >= 0 ? _references[first.Row] : first.Reference));
            weightColumn.UpdateAt(entry, new Int64Value(first.Weight));
            if (stored.Count > 1)
            {
                var others = new List<IDataValue>((stored.Count - 1) * 2);
                for (int k = 1; k < stored.Count; k++)
                {
                    others.Add(new Int64Value((long)(stored[k].Row >= 0 ? _references[stored[k].Row] : stored[k].Reference)));
                    others.Add(new Int64Value(stored[k].Weight));
                }
                othersColumn.UpdateAt(entry, new ListValue(others));
            }
        }

        private void HashStoredValues(EventBatchData batch, int count)
        {
            RowIdentityHash.HashRows(batch.Columns, _layout.DeferredColumns, 0, _hashes.AsSpan(0, count));
            if (HashHookForTests != null)
            {
                for (int i = 0; i < count; i++)
                {
                    _hashes[i] = HashHookForTests(_hashes[i]);
                }
            }
        }

        // Sorts the rows in _sorted by key, equal rows share a tag
        private void SortWaiting(EventBatchData keyBatch, int pending)
        {
            if (pending > 1)
            {
                var sortedSpan = _sorted.AsSpan(0, pending);
                var tagSpan = _tags.AsSpan(0, pending);
                _sorter.SortDataWithTags((IColumn[])keyBatch.Columns, ref sortedSpan, ref tagSpan);
            }
            else
            {
                _tags[0] = 0;
            }
        }

        // The bytes the written rows take in the tree
        private int WriteBytes(int writes)
        {
            var sizes = _sizes.AsSpan(0, writes);
            sizes.Clear();
            AddWrittenSizes(_keys, _writeSorted.AsSpan(0, writes), sizes);
            return sizes[writes - 1];
        }

        private bool SameStoredValues(EventBatchData batch, int left, int right)
        {
            var deferred = _layout.DeferredColumns;
            for (int k = 0; k < deferred.Count; k++)
            {
                var column = batch.Columns[deferred[k]];
                // Column against column, no value is taken out
                if (column.CompareTo(column, left, right) != 0)
                {
                    return false;
                }
            }
            return true;
        }

        // Compares the rows in _rows with the stored rows in _compare
        private async ValueTask VerifyAsync(EventBatchData batch, int verify)
        {
            using var references = Column.Create(_memoryAllocator);
            for (int i = 0; i < verify; i++)
            {
                references.Add(new RowRefValue(_compare[_rows[i]]));
            }
            _verifyBatch = batch;
            try
            {
                await _reader.VisitAsync(references, verify, _rowOrder, this).ConfigureAwait(false);
            }
            finally
            {
                _verifyBatch = null;
            }
            VerifiedRows += verify;
        }

        void IRowHeapVisitor.VisitRows(EventBatchData page, int[] pageRows, int first, int length)
        {
            var batch = _verifyBatch!;
            var deferred = _layout.DeferredColumns;
            for (int j = 0; j < length; j++)
            {
                int row = _rows[_rowOrder[first + j]];
                bool same = true;
                for (int k = 0; k < deferred.Count && same; k++)
                {
                    same = batch.Columns[deferred[k]].CompareTo(page.Columns[k], row, pageRows[j]) == 0;
                }
                if (!same)
                {
                    _states[row] = Differs;
                }
            }
        }

        // Stores the rows in _rows and notes their references
        private async ValueTask AppendAsync(EventBatchData batch, int append)
        {
            var deferred = _layout.DeferredColumns;
            var payload = new IColumn[deferred.Count];
            using var references = Column.Create(_memoryAllocator);
            // In batch order, so rows that sit together are stored without a copy
            Array.Sort(_rows, 0, append);
            if (_rows[append - 1] - _rows[0] == append - 1)
            {
                for (int k = 0; k < payload.Length; k++)
                {
                    payload[k] = batch.Columns[deferred[k]];
                }
                await _store.AppendAsync(new EventBatchData(payload), _rows[0], append, references).ConfigureAwait(false);
            }
            else
            {
                var copies = new Column?[deferred.Count];
                try
                {
                    for (int k = 0; k < copies.Length; k++)
                    {
                        var copy = Column.Create(_memoryAllocator);
                        copies[k] = copy;
                        var source = batch.Columns[deferred[k]];
                        for (int i = 0; i < append; i++)
                        {
                            source.GetValueAt(_rows[i], _left, default);
                            copy.Add(_left);
                        }
                        payload[k] = copy;
                    }
                    await _store.AppendAsync(new EventBatchData(payload), 0, append, references).ConfigureAwait(false);
                }
                finally
                {
                    for (int k = 0; k < copies.Length; k++)
                    {
                        copies[k]?.Dispose();
                    }
                }
            }
            for (int i = 0; i < append; i++)
            {
                references.GetValueAt(i, _left, default);
                ulong reference = (ulong)_left.AsLong;
                _references[_rows[i]] = reference;
            }
        }

        // Running byte sizes of the rows that stay in the tree
        private void AddWrittenSizes(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            var sums = _sizeSums.AsSpan(0, indices.Length);
            sums.Clear();
            if (indices.Length > 0)
            {
                var keyColumns = keys[indices[0]].referenceBatch.Columns;
                for (int k = 0; k < keyColumns.Count; k++)
                {
                    keyColumns[k].GetPrefixSumByteSizes(indices, sums);
                }
            }
            if (_resolved.Count > 0 && indices.Length > 0)
            {
                // Entries with several contents have a longer value
                _values[indices[0]].referenceBatch.Columns[2].GetPrefixSumByteSizes(indices, sums);
            }
            for (int i = 0; i < indices.Length; i++)
            {
                sizes[i] += sums[i] + (i + 1) * 3 * sizeof(long);
            }
        }

        private readonly struct WriteMutator : IRowMutator<ColumnRowReference, ColumnRowReference>
        {
            private readonly RowContentStore _store;

            public WriteMutator(RowContentStore store)
            {
                _store = store;
            }

            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                _store.AddWrittenSizes(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in ColumnRowReference existingData, ref ColumnRowReference incomingData, int sortedIndex)
            {
                if (_store._writes[key.RowIndex] == 2)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        // Called at the checkpoint barrier
        public async Task BeginCheckpointAsync()
        {
            await EnterAsync().ConfigureAwait(false);
            try
            {
                await _tree.Commit().ConfigureAwait(false);
                if (_newRecord != null)
                {
                    await _newRecord.Commit().ConfigureAwait(false);
                    _newRecord = null;
                }
                await _store.BeginCheckpointAsync().ConfigureAwait(false);
            }
            catch
            {
                _failed = true;
                throw;
            }
            finally
            {
                _lock.Release();
            }
        }

        // Called in BeforeSaveCheckpoint, the sinks are done
        public async Task CheckpointAsync()
        {
            await EnterAsync().ConfigureAwait(false);
            try
            {
                await _store.CheckpointAsync().ConfigureAwait(false);
            }
            catch
            {
                _failed = true;
                throw;
            }
            finally
            {
                _lock.Release();
            }
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }
            // Waits for a call that is under way
            _lock.Wait();
            try
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                _searcher.Dispose();
                _reader.Dispose();
                _store.Dispose();
            }
            finally
            {
                _lock.Release();
            }
        }
    }
}
