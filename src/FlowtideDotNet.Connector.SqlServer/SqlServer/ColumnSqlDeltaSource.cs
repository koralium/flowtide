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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.SqlServer.SqlServer;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Tests.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Polly;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.SqlServer.SqlServer
{
    internal abstract class ColumnSqlDeltaSource : ColumnBatchReadBaseOperator
    {
        protected SqlServerSourceOptions Options { get; }

        private readonly HashSet<string> _watermarks;

        private readonly string _displayName;
        protected ReadRelation ReadRelation { get; }

        protected List<string>? PrimaryKeys { get; private set; }
        protected Dictionary<string, int>? PrimaryKeyToOrdinal { get; private set; }
        protected List<int>? PrimaryKeyOrdinals { get; private set; }

        /// <summary>
        /// True for a view or a table without a primary key, where different rows can be equal in SQL Server, such as in casing.
        /// </summary>
        protected bool AllColumnsAreKey { get; private set; }

        // Indexed like PrimaryKeys, for typed pk parameters
        protected List<ColumnParameterType>? PrimaryKeyParameterTypes { get; private set; }
        protected List<Action<SqlDataReader, IColumn>>? ConvertFunctions { get; private set; }

        protected string FullTableName { get; }
        protected IObjectState<SqlServerState>? State { get; private set; }

        protected string? Filter { get; }

        protected ColumnSqlDeltaSource(SqlServerSourceOptions sourceOptions, ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions options) : base(readRelation, functionsRegister, options)
        {
            Options = sourceOptions;
            ReadRelation = readRelation;
            var namedTable = Options.TableNameTransform?.Invoke(readRelation) ?? readRelation.NamedTable.Names;
            FullTableName = string.Join('.', namedTable);
            // Sent watermarks have this name, not the transformed one
            _watermarks = [readRelation.NamedTable.DotSeperated];
            _displayName = $"SqlServer-{FullTableName}";

            if (sourceOptions.IsChangeTrackingEnabled)
            {
                base.DeltaLoadInterval = sourceOptions.ChangeTrackingInterval;
            }
            else
            {
                base.DeltaLoadInterval = null;
            }

            base.FullLoadInterval = sourceOptions.FullReloadInterval;

            if (readRelation.Filter != null)
            {
                var filterVisitor = new SqlServerFilterVisitor(readRelation);
                var filterResult = filterVisitor.Visit(readRelation.Filter, default);
                if (filterResult != null)
                {
                    if (filterResult.IsBoolean)
                    {
                        Filter = filterResult.Content;
                    }
                    else
                    {
                        Filter = $"{filterResult.Content} = 1";
                    }
                }
            }
        }

        public override string DisplayName => _displayName;

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            using var connection = new SqlConnection(Options.ConnectionStringFunc());
            await connection.OpenAsync();

            AllColumnsAreKey = Options.IsView;
            if (Options.IsView)
            {
                PrimaryKeys = ReadRelation.BaseSchema.Names;
            }
            else
            {
                PrimaryKeys = await SqlServerUtils.GetPrimaryKeys(connection, FullTableName);

                // Special case for tables without primary keys, use all columns as primary keys
                // Change tracking tables require primary keys, so this is only for tables without change tracking
                if (PrimaryKeys.Count == 0 && !Options.IsChangeTrackingEnabled)
                {
                    Logger.NoPrimaryKeysOnTable(FullTableName, StreamName, Name);
                    PrimaryKeys = ReadRelation.BaseSchema.Names;
                    AllColumnsAreKey = true;
                }
            }

            PrimaryKeyToOrdinal = new Dictionary<string, int>();
            for (int i = 0; i < PrimaryKeys.Count; i++)
            {
                PrimaryKeyToOrdinal.Add(PrimaryKeys[i], i);
            }

            PrimaryKeyOrdinals = [];
            foreach (var key in PrimaryKeys)
            {
                var foundKey = false;
                for (int i = 0; i < ReadRelation.BaseSchema.Names.Count; i++)
                {
                    if (ReadRelation.BaseSchema.Names[i].Equals(key, StringComparison.OrdinalIgnoreCase))
                    {
                        foundKey = true;
                        PrimaryKeyOrdinals.Add(i);
                    }
                }

                if (!foundKey)
                {
                    throw new InvalidOperationException($"Primary key ordinal not found for '{key}'");
                }
            }

            using var command = connection.CreateCommand();
            command.CommandText = SqlServerUtils.CreateSelectStatementTop1(ReadRelation, FullTableName);

            using var reader = await command.ExecuteReaderAsync();
            var schema = await reader.GetColumnSchemaAsync();
            ConvertFunctions = SqlServerUtils.GetColumnEventCreator(schema);
            PrimaryKeyParameterTypes = PrimaryKeyOrdinals.Select(ordinal => SqlServerUtils.GetColumnParameterType(schema[ordinal])).ToList();

            State = await stateManagerClient.GetOrCreateObjectStateAsync<SqlServerState>("sqlserver_state");

            State.Value ??= new SqlServerState
            {
                ChangeTrackingVersion = 0
            };

            await base.InitializeOrRestore(restoreTime, stateManagerClient);
        }

        protected override async Task Checkpoint(long checkpointTime)
        {
            Debug.Assert(State != null);
            await State.Commit();
        }

        protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> EnterCheckpointLock, Action ExitCheckpointLock, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            Debug.Assert(Options != null);
            Debug.Assert(State?.Value != null);
            Debug.Assert(State?.Value.ChangeTrackingVersion != null);
            Debug.Assert(PrimaryKeys != null);
            Debug.Assert(PrimaryKeyOrdinals != null);
            Debug.Assert(ConvertFunctions != null);

            Logger.SelectingChanges(FullTableName, StreamName, Name);

            using var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, enumeratorCancellationToken);
            await EnterCheckpointLock();

            InitializeBatchCollections(out PrimitiveList<int> weights, out PrimitiveList<uint> iterations, out Column[] columns);

            var elementCount = 0;
            bool hasMore = false;

            var context = ResilienceContextPool.Shared.Get(linkedCancellation.Token);
            var resilienceState = new DeltaLoadResilienceState(State, Options, ReadRelation, FullTableName, PrimaryKeys, Logger, StreamName, Name, linkedCancellation.Token);
            var pipelineResult = await Options.ResiliencePipeline.ExecuteOutcomeAsync(static async (ctx, state) =>
            {
                try
                {
                    Debug.Assert(state?.State.Value?.ChangeTrackingVersion != null);

                    var connection = new SqlConnection(state.Options.ConnectionStringFunc());
                    await connection.OpenAsync();

                    var command = connection.CreateCommand();
                    command.CommandText = SqlServerUtils.CreateChangesSelectStatement(state.ReadRelation, state.FullTableName, state.PrimaryKeys);
                    command.Parameters.AddWithValue("ChangeVersion", state.State.Value.ChangeTrackingVersion);

                    var reader = await command.ExecuteReaderAsync(ctx.CancellationToken);
                    return Outcome.FromResult(new ResilienceResult(reader, connection, command));
                }
                // A cancelled query can throw a SqlException
                catch (Exception ex) when (state.StopToken.IsCancellationRequested)
                {
                    return Outcome.FromException<ResilienceResult>(new OperationCanceledException(ex.Message, ex, state.StopToken));
                }
                catch (Exception ex)
                {
                    state.Logger.ExceptionFetchingChanges(ex, state.StreamName, state.OperatorId);
                    return Outcome.FromException<ResilienceResult>(ex);
                }

            }, context, resilienceState);

            ResilienceContextPool.Shared.Return(context);

            pipelineResult.ThrowIfException();
            Debug.Assert(pipelineResult.Result != null);
            await using var result = pipelineResult.Result;
            var reader = result.Reader;

            var versionOrdinal = reader.GetOrdinal("SYS_CHANGE_VERSION");
            var operationOrdinal = reader.GetOrdinal("SYS_CHANGE_OPERATION");

            while (await reader.ReadAsync())
            {
                linkedCancellation.Token.ThrowIfCancellationRequested();
                elementCount++;
                for (int i = 0; i < columns.Length; i++)
                {
                    ConvertFunctions[i](reader, columns[i]);
                }

                var changeVersion = reader.GetInt64(versionOrdinal);
                var operation = reader.GetString(operationOrdinal);

                iterations.Add(0);
                switch (operation)
                {
                    case "D":
                        weights.Add(-1);
                        break;
                    case "I":
                    case "U":
                        weights.Add(1);
                        break;
                    default:
                        break;
                }

                State.Value.ChangeTrackingVersion = changeVersion;

                if (weights.Count >= 100)
                {
                    var eventBatchData = new EventBatchData(columns);
                    var weightedBatch = new EventBatchWeighted(weights, iterations, eventBatchData);
                    Logger.ChangesFoundInTable(weights.Count, FullTableName, StreamName, Name);
                    hasMore = true;
                    yield return new DeltaReadEvent(weightedBatch, new Base.Watermark(ReadRelation.NamedTable.DotSeperated, LongWatermarkValue.Create(State.Value.ChangeTrackingVersion))) { HasMore = true };
                    InitializeBatchCollections(out weights, out iterations, out columns);
                }
            }

            // Returns the connection before the last rows are sent
            await result.DisposeAsync();

            if (weights.Count > 0)
            {
                var eventBatchData = new EventBatchData(columns);
                var weightedBatch = new EventBatchWeighted(weights, iterations, eventBatchData);
                Logger.ChangesFoundInTable(weights.Count, FullTableName, StreamName, Name);
                yield return new DeltaReadEvent(weightedBatch, new Base.Watermark(ReadRelation.NamedTable.DotSeperated, LongWatermarkValue.Create(State.Value.ChangeTrackingVersion)));
            }
            else
            {
                weights.Dispose();
                iterations.Dispose();
                foreach (var column in columns)
                {
                    column.Dispose();
                }
                if (hasMore)
                {
                    yield return new DeltaReadEvent(null, null);
                }
            }

            ExitCheckpointLock();
        }

        protected void InitializeBatchCollections(out PrimitiveList<int> weights, out PrimitiveList<uint> iterations, out Column[] columns)
        {
            weights = new PrimitiveList<int>(MemoryAllocator);
            iterations = new PrimitiveList<uint>(MemoryAllocator);
            columns = new Column[ReadRelation.BaseSchema.Names.Count];
            for (int i = 0; i < columns.Length; i++)
            {
                columns[i] = Column.Create(MemoryAllocator);
            }
        }

        protected override ValueTask<List<int>> GetPrimaryKeyColumns()
        {
            Debug.Assert(PrimaryKeyOrdinals != null);
            return ValueTask.FromResult(PrimaryKeyOrdinals);
        }

        protected override Task<IReadOnlySet<string>> GetWatermarkNames()
        {
            return Task.FromResult<IReadOnlySet<string>>(_watermarks);
        }

        private sealed record DeltaLoadResilienceState(
            IObjectState<SqlServerState> State,
            SqlServerSourceOptions Options,
            ReadRelation ReadRelation,
            string FullTableName,
            List<string> PrimaryKeys,
            ILogger Logger,
            string StreamName,
            string OperatorId,
            CancellationToken StopToken)
        {
        }

        protected sealed record ResilienceResult(SqlDataReader Reader, SqlConnection Connection, SqlCommand Command) : IAsyncDisposable
        {
            public async ValueTask DisposeAsync()
            {
                try
                {
                    // Without this, closing the reader reads all remaining rows
                    Command.Cancel();
                    await Reader.DisposeAsync();
                }
                finally
                {
                    await Connection.DisposeAsync();
                    await Command.DisposeAsync();
                }
            }
        }
    }
}