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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.MongoDB.Internal
{
    internal class MongoDbSourceState
    {
        public string? ResumeToken { get; set; }

        public string? OperationTime { get; set; }
    }

    internal class MongoDbSource : ColumnBatchReadBaseOperator
    {
        private readonly FlowtideMongoDbSourceOptions _options;
        private readonly string _databaseName;
        private readonly string _collectionName;
        private readonly ReadRelation _readRelation;
        private readonly string _displayName;
        private MongoClient? _client;
        private IMongoCollection<BsonDocument>? collection;
        private int _idFieldIndex;
        private readonly BsonDocToColumn[] _bsonDocToColumns;
        private IChangeStreamCursor<ChangeStreamDocument<BsonDocument>>? _cursor;
        private IObjectState<MongoDbSourceState>? _state;
        private bool _watchDisabled = false;
        // Set when the delta load trigger runs at the interval for change streams
        private bool _changeStreamTrigger = false;

        // These variables are in use if the mongodb does not return ClusterTime
        private int _lastWallTime;
        private int _operationCounter;

        public MongoDbSource(
            FlowtideMongoDbSourceOptions sourceOptions,
            string databaseName,
            string collectionName,
            ReadRelation readRelation,
            IFunctionsRegister functionsRegister,
            DataflowBlockOptions options) : base(readRelation, functionsRegister, options)
        {
            this._options = sourceOptions;
            this._databaseName = databaseName;
            this._collectionName = collectionName;
            _readRelation = readRelation;
            _displayName = $"MongoDB Source ({databaseName}.{collectionName})";

            _idFieldIndex = readRelation.BaseSchema.Names.IndexOf("_id");
            if (_idFieldIndex < 0)
            {
                throw new NotSupportedException("MongoDB source requires _id field to be selected.");
            }

            _bsonDocToColumns = new BsonDocToColumn[readRelation.BaseSchema.Names.Count];
            for (int i = 0; i < readRelation.BaseSchema.Names.Count; i++)
            {
                _bsonDocToColumns[i] = new BsonDocToColumn(readRelation.BaseSchema.Names[i]);
            }
        }

        public override string DisplayName => _displayName;

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            _state = await stateManagerClient.GetOrCreateObjectStateAsync<MongoDbSourceState>("state");

            if (_state.Value == null)
            {
                _state.Value = new MongoDbSourceState();
            }

            if (_cursor != null)
            {
                _cursor.Dispose();
                _cursor = null;
            }
            // The same operator is started again after a stop or a failure
            _watchDisabled = false;
            _changeStreamTrigger = false;
            DeltaLoadInterval = TimeSpan.FromMilliseconds(1);
            var urlBuilder = new MongoUrlBuilder(_options.ConnectionString);
            var connection = urlBuilder.ToMongoUrl();
            _client = new MongoClient(connection);
            var database = _client.GetDatabase(_databaseName);
            collection = database.GetCollection<BsonDocument>(_collectionName);
            await base.InitializeOrRestore(restoreTime, stateManagerClient);
        }

        protected override async Task Checkpoint(long checkpointTime)
        {
            Debug.Assert(_state != null);
            await _state.Commit();
        }

        protected override async Task SendInitial(IngressOutput<StreamEventBatch> output)
        {
            if (InitialSent)
            {
                // Done before the trigger is registered, its interval depends on if there are change streams
                _cursor = await WatchFromLastPosition(output.CancellationToken);
                if (_cursor == null)
                {
                    await Reload(output);
                }
            }
            await base.SendInitial(output);
        }

        protected override async Task DeltaLoadTrigger(IngressOutput<StreamEventBatch> output, object? state)
        {
            if (_watchDisabled)
            {
                if (_options.EnableFullReloadForNonReplicaSets)
                {
                    await DoFullLoad(output);
                }
                return;
            }
            _changeStreamTrigger = true;
            _cursor ??= await WatchFromLastPosition(output.CancellationToken);
            if (_cursor != null)
            {
                try
                {
                    await DoDeltaLoad(output);
                    return;
                }
                // Other errors fail the stream, a new change stream could get them again at once
                catch (MongoCommandException e) when (IsPositionLost(e))
                {
                    Logger.ChangeStreamCouldNotResume(e, StreamName, Name);
                    _cursor.Dispose();
                    _cursor = null;
                }
            }
            await Reload(output);
        }

        // For example an election, the position is still good after it
        private static bool IsTemporary(MongoCommandException e)
        {
            return e is MongoNotPrimaryException || e is MongoNodeIsRecoveringException || e.HasErrorLabel("ResumableChangeStreamError") ||
                // The same errors from servers that send no label
                e.Code is 6 or 7 or 63 or 89 or 133 or 134 or 150 or 234 or 262 or 9001 or 13388;
        }

        // History lost, fatal change stream error, invalid resume token, capped position lost and an event larger than 16 MB.
        // A new change stream that starts at a full load doesn't get them.
        private static bool IsPositionLost(MongoCommandException e)
        {
            return e.Code is 286 or 280 or 260 or 136 or 10334;
        }

        private static ChangeStreamOptions CreateChangeStreamOptions()
        {
            // Without it an update has only the changed fields
            return new ChangeStreamOptions() { FullDocument = ChangeStreamFullDocumentOption.UpdateLookup };
        }

        // Null when there is no position or when it can't be used, all data must then be loaded
        private async Task<IChangeStreamCursor<ChangeStreamDocument<BsonDocument>>?> WatchFromLastPosition(CancellationToken cancellationToken)
        {
            Debug.Assert(_state?.Value != null);
            var options = CreateChangeStreamOptions();
            if (_state.Value.ResumeToken != null)
            {
                options.ResumeAfter = BsonDocument.Parse(_state.Value.ResumeToken);
            }
            else if (_state.Value.OperationTime != null && !_options.DisableOperationTime)
            {
                using JsonReader jsonReader = new JsonReader(_state.Value.OperationTime);
                options.StartAtOperationTime = BsonTimestampSerializer.Instance.Deserialize(BsonDeserializationContext.CreateRoot(jsonReader));
            }
            else
            {
                return null;
            }
            try
            {
                return await collection.WatchAsync(options, cancellationToken);
            }
            catch (MongoCommandException e) when (!IsTemporary(e))
            {
                Logger.ChangeStreamCouldNotResume(e, StreamName, Name);
                return null;
            }
        }

        private async Task Reload(IngressOutput<StreamEventBatch> output)
        {
            await DoFullLoad(output);
            // The new position is saved even if no data had changed
            ScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
        }

        // On a sharded collection an update that changes the shard key has no document, since it is looked up by the old key
        private async Task<Dictionary<BsonValue, BsonDocument>?> FindMovedDocuments(IEnumerable<ChangeStreamDocument<BsonDocument>> changes, CancellationToken cancellationToken)
        {
            HashSet<BsonValue>? ids = null;
            foreach (var change in changes)
            {
                // Only a sharded collection has more than the id in the key
                if (change.OperationType == ChangeStreamOperationType.Update && change.FullDocument == null && change.DocumentKey.ElementCount > 1)
                {
                    ids ??= new HashSet<BsonValue>();
                    ids.Add(change.DocumentKey["_id"]);
                }
            }
            if (ids == null)
            {
                return null;
            }
            var documents = new Dictionary<BsonValue, BsonDocument>();
            // Never older than the change, and can't be rolled back
            var committed = collection.WithReadPreference(ReadPreference.Primary).WithReadConcern(ReadConcern.Majority);
            using var cursor = await committed.FindAsync(Builders<BsonDocument>.Filter.In("_id", ids), cancellationToken: cancellationToken);
            await cursor.ForEachAsync(document => documents[document["_id"]] = document, cancellationToken);
            return documents;
        }

        protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> EnterCheckpointLock, Action ExitCheckpointLock, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken)
        {
            Debug.Assert(_state?.Value != null);
            Debug.Assert(_cursor != null);

            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iterations = null;
            Column[]? columns = default;

            var cancelTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, enumeratorCancellationToken);

            while (await _cursor.MoveNextAsync(cancelTokenSource.Token))
            {
                cancelTokenSource.Token.ThrowIfCancellationRequested();
                var movedDocuments = await FindMovedDocuments(_cursor.Current, cancelTokenSource.Token);
                await EnterCheckpointLock();
                if (weights == null)
                {
                    weights = new PrimitiveList<int>(MemoryAllocator);
                    iterations = new PrimitiveList<uint>(MemoryAllocator);
                    columns = new Column[_readRelation.BaseSchema.Names.Count];
                    for (int i = 0; i < columns.Length; i++)
                    {
                        columns[i] = Column.Create(MemoryAllocator);
                    }
                }

                BsonTimestamp? timestamp = default;

                foreach (var doc in _cursor.Current)
                {
                    // Get cluster time, or create a cluster time locally if it is not supported by the server
                    // This will be used as the watermark
                    if (doc.ClusterTime == null)
                    {
                        if (doc.WallTime != null)
                        {
                            var docWallTime = (int)new DateTimeOffset(doc.WallTime.Value).ToUnixTimeSeconds();
                            if (docWallTime == _lastWallTime)
                            {
                                _operationCounter++;
                            }
                            else
                            {
                                _lastWallTime = docWallTime;
                                _operationCounter = 0;
                            }
                        }
                        else
                        {
                            var currentTime = (int)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
                            if (currentTime == _lastWallTime)
                            {
                                _operationCounter++;
                            }
                            else
                            {
                                _lastWallTime = currentTime;
                                _operationCounter = 0;
                            }
                        }

                        timestamp = new BsonTimestamp(_lastWallTime, _operationCounter);
                    }
                    else
                    {
                        timestamp = doc.ClusterTime;
                    }

                    if (doc.OperationType == ChangeStreamOperationType.Insert ||
                        doc.OperationType == ChangeStreamOperationType.Update ||
                        doc.OperationType == ChangeStreamOperationType.Replace)
                    {
                        var document = doc.FullDocument ?? movedDocuments?.GetValueOrDefault(doc.DocumentKey["_id"]);
                        // Null when the document was deleted after its update, the delete comes later
                        if (document != null)
                        {
                            weights.Add(1);
                            iterations!.Add(0);
                            BsonDocumentToColumns(columns!, document);
                        }
                    }
                    else if (doc.OperationType == ChangeStreamOperationType.Delete)
                    {
                        if (!doc.DocumentKey.Contains("_id"))
                        {
                            throw new InvalidOperationException("Document key does not contain _id field.");
                        }

                        weights.Add(-1);
                        iterations!.Add(0);
                        for (int i = 0; i < columns!.Length; i++)
                        {
                            if (i == _idFieldIndex)
                            {
                                _bsonDocToColumns[i].AddToColumn(columns[i], doc.DocumentKey);
                            }
                            else
                            {
                                columns[i].Add(NullValue.Instance);
                            }
                        }
                    }
                    else if (doc.OperationType == ChangeStreamOperationType.Drop)
                    {
                        _state.Value.ResumeToken = null;
                        _state.Value.OperationTime = null;
                        break;
                    }
                    _state.Value.ResumeToken = doc.ResumeToken.ToJson();
                }

                if (weights.Count > 0)
                {
                    yield return new DeltaReadEvent(new EventBatchWeighted(weights, iterations!, new EventBatchData(columns!)), new Base.Watermark(_readRelation.NamedTable.DotSeperated, LongWatermarkValue.Create(timestamp!.Value)));
                    weights = null;
                    iterations = null;
                    columns = null;
                }
                ExitCheckpointLock();
            }
            _cursor = default;
        }

        private void BsonDocumentToColumns(Column[] columns, BsonDocument document)
        {
            for (int i = 0; i < columns.Length; i++)
            {
                _bsonDocToColumns[i].AddToColumn(columns[i], document);
            }
        }

        protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            Debug.Assert(collection != null);
            Debug.Assert(_state?.Value != null);

            var cancelTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, enumeratorCancellationToken);

            var isMasterCommand = new BsonDocument { { "hello", 1 } };
            var res = await collection.Database.RunCommandAsync(new BsonDocumentCommand<BsonDocument>(isMasterCommand), cancellationToken: cancelTokenSource.Token);


            if (_cursor == null && !_watchDisabled)
            {
                // All data is read after this, so an earlier position is not needed
                _state.Value.ResumeToken = null;
                _state.Value.OperationTime = null;
                try
                {
                    var changeStreamOptions = CreateChangeStreamOptions();
                    if (res.TryGetValue("operationTime", out var operationTime) && operationTime is BsonTimestamp operationTimestamp && !_options.DisableOperationTime)
                    {
                        // Add 1 to increment since otherwise it will look at the last operation which is already handled when loading the full data
                        changeStreamOptions.StartAtOperationTime = new BsonTimestamp(operationTimestamp.Timestamp, operationTimestamp.Increment + 1);
                    }
                    _cursor = await collection.WatchAsync(changeStreamOptions, cancelTokenSource.Token);
                    _state.Value.OperationTime = changeStreamOptions.StartAtOperationTime?.ToJson();
                }
                // A running trigger can't change its interval, the stream then restarts to find out again.
                // A server that loses the position has change streams, so that restarts too.
                catch (MongoCommandException e) when (!IsTemporary(e) && !IsPositionLost(e) && !_changeStreamTrigger)
                {
                    Logger.ChangeStreamDisabledUsingFullLoad(e, StreamName, Name);
                    _watchDisabled = true;
                    this.DeltaLoadInterval = _options.EnableFullReloadForNonReplicaSets ? _options.FullReloadIntervalForNonReplicaSets : null;
                }
            }

            if (!res.TryGetValue("localTime", out var timestamp))
            {
                throw new NotSupportedException("MongoDB source requires localTime field to be selected.");
            }

            long serverTime = 0;
            if (timestamp.BsonType == BsonType.Int64)
            {
                serverTime = timestamp.AsInt64;
            }
            else if (timestamp.BsonType == BsonType.DateTime)
            {
                serverTime = new DateTimeOffset(timestamp.ToUniversalTime()).ToUnixTimeMilliseconds();
            }
            else
            {
                throw new NotSupportedException("MongoDB source requires localTime to be either int64 or datetime.");
            }

            var cursor = await collection.FindAsync(Builders<BsonDocument>.Filter.Empty, cancellationToken: cancelTokenSource.Token);

            while (await cursor.MoveNextAsync(cancelTokenSource.Token))
            {
                cancelTokenSource.Token.ThrowIfCancellationRequested();

                PrimitiveList<int> weights = new PrimitiveList<int>(MemoryAllocator);
                PrimitiveList<uint> iterations = new PrimitiveList<uint>(MemoryAllocator);
                Column[] columns = new Column[_readRelation.BaseSchema.Names.Count];
                for (int i = 0; i < columns.Length; i++)
                {
                    columns[i] = Column.Create(MemoryAllocator);
                }

                foreach (var doc in cursor.Current)
                {
                    weights.Add(1);
                    iterations.Add(0);
                    BsonDocumentToColumns(columns, doc);
                }

                yield return new ColumnReadEvent(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)), serverTime);
            }
        }

        protected override ValueTask<List<int>> GetPrimaryKeyColumns()
        {
            return ValueTask.FromResult(new List<int>() { _idFieldIndex });
        }

        protected override Task<IReadOnlySet<string>> GetWatermarkNames()
        {
            return Task.FromResult<IReadOnlySet<string>>(new HashSet<string>() { _readRelation.NamedTable.DotSeperated });
        }

        public override ValueTask DisposeAsync()
        {
            if (_client != null)
            {
                _client.Dispose();
                _client = null;
            }

            return base.DisposeAsync();
        }
    }
}
