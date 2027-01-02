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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.Read;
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
    internal class PartitionedTableDataSource : ColumnSqlDeltaSource
    {
        public PartitionedTableDataSource(SqlServerSourceOptions sourceOptions, ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions options) : base(sourceOptions, readRelation, functionsRegister, options)
        {
            ArgumentNullException.ThrowIfNull(sourceOptions.PartitionMetadata);
        }

        protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            Debug.Assert(Options.PartitionMetadata != null);
            Debug.Assert(PrimaryKeys != null);
            Debug.Assert(ConvertFunctions != null);
            Debug.Assert(State != null);
            Debug.Assert(State.Value != null);
            Debug.Assert(PrimaryKeyOrdinals != null);
            Debug.Assert(PrimaryKeyToOrdinal != null);
            Debug.Assert(PrimaryKeyParameterTypes != null);

            using var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, enumeratorCancellationToken);
            InitializeBatchCollections(out PrimitiveList<int> weights, out PrimitiveList<uint> iterations, out Column[] columns);

            using var connection = new SqlConnection(Options.ConnectionStringFunc());
            await connection.OpenAsync(cancellationToken);
            var paritionIds = await SqlServerUtils.GetPartitionIds(connection, FullTableName);

            if (Options.IsChangeTrackingEnabled && State.Value.ChangeTrackingVersion < 1)
            {
                State.Value.ChangeTrackingVersion = await SqlServerUtils.GetLatestChangeVersion(connection, FullTableName);
            }
            else if (!Options.IsChangeTrackingEnabled)
            {
                // when reading from a view or a table without change tracking, use the server timestamp as the version identifier
                State.Value.ChangeTrackingVersion = await SqlServerUtils.GetServerTimestamp(connection);
            }

            var primaryKeyValues = new Dictionary<string, object>();

            var batchSize = 10000;
            foreach (var partitionId in paritionIds)
            {
                primaryKeyValues.Clear();

                while (true)
                {
                    linkedCancellation.Token.ThrowIfCancellationRequested();

                    var context = ResilienceContextPool.Shared.Get(linkedCancellation.Token);
                    var resilienceState = new FullLoadResilienceState(
                        State,
                        Options,
                        ReadRelation,
                        FullTableName,
                        PrimaryKeys,
                        primaryKeyValues.Count > 0,
                        batchSize,
                        AllColumnsAreKey,
                        Filter,
                        primaryKeyValues,
                        partitionId,
                        PrimaryKeyToOrdinal,
                        PrimaryKeyParameterTypes,
                        Logger,
                        StreamName,
                        Name,
                        linkedCancellation.Token);

                    var pipelineResult = await Options.ResiliencePipeline.ExecuteOutcomeAsync(static async (ctx, state) =>
                    {
                        Debug.Assert(state?.State.Value?.ChangeTrackingVersion != null);
                        Debug.Assert(state?.Options.PartitionMetadata != null);

                        try
                        {
                            var connection = new SqlConnection(state.Options.ConnectionStringFunc());
                            await connection.OpenAsync();

                            var command = connection.CreateCommand();
                            command.CommandText = SqlServerUtils.CreateInitialPartitionedSelectStatement(state.ReadRelation, state.FullTableName, state.Options.PartitionMetadata, state.PrimaryKeys, state.BatchSize, state.IncludePkParameters, state.Filter, state.PrimaryKeyValues, state.WithTies);

                            command.Parameters.AddWithValue("@PartitionId", state.partitionId);

                            foreach (var pk in state.PrimaryKeyValues)
                            {
                                if (!state.PrimaryKeyToOrdinal.TryGetValue(pk.Key, out var ordinal))
                                {
                                    throw new InvalidOperationException($"Primary key '{pk.Key}' not found in the primary key ordinals.");
                                }
                                command.Parameters.Add(state.PrimaryKeyParameterTypes[ordinal].Create($"@pk{ordinal}", pk.Value));
                            }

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
                            state.Logger.ExceptionFetchingInitialData(ex, state.StreamName, state.OperatorId);
                            return Outcome.FromException<ResilienceResult>(ex);
                        }

                    }, context, resilienceState);

                    ResilienceContextPool.Shared.Return(context);

                    pipelineResult.ThrowIfException();
                    Debug.Assert(pipelineResult.Result != null);
                    await using var result = pipelineResult.Result;
                    var reader = result.Reader;


                    int elementCount = 0;
                    while (await reader.ReadAsync(linkedCancellation.Token))
                    {
                        elementCount++;
                        weights.Add(1);
                        iterations.Add(0);

                        primaryKeyValues.Clear();
                        for (int i = 0; i < PrimaryKeyOrdinals.Count; i++)
                        {
                            primaryKeyValues.Add(PrimaryKeys[i], reader.GetValue(PrimaryKeyOrdinals[i]));
                        }

                        for (int i = 0; i < columns.Length; i++)
                        {
                            ConvertFunctions[i](reader, columns[i]);
                        }

                        if (weights.Count >= 1000)
                        {
                            var eventBatchData = new EventBatchData(columns);
                            var weightedBatch = new EventBatchWeighted(weights, iterations, eventBatchData);
                            yield return new ColumnReadEvent(weightedBatch, State.Value.ChangeTrackingVersion);
                            InitializeBatchCollections(out weights, out iterations, out columns);
                        }
                    }

                    // More than the batch size when rows are equal to the last
                    if (elementCount < batchSize)
                    {
                        break;
                    }
                }
            }

            if (weights.Count > 0)
            {
                var eventBatchData = new EventBatchData(columns);
                var weightedBatch = new EventBatchWeighted(weights, iterations, eventBatchData);
                yield return new ColumnReadEvent(weightedBatch, State.Value.ChangeTrackingVersion);
            }
            else
            {
                weights.Dispose();
                iterations.Dispose();
                foreach (var column in columns)
                {
                    column.Dispose();
                }
            }
        }

        private sealed record FullLoadResilienceState(
            IObjectState<SqlServerState> State,
            SqlServerSourceOptions Options,
            ReadRelation ReadRelation,
            string FullTableName,
            List<string> PrimaryKeys,
            bool IncludePkParameters,
            int BatchSize,
            bool WithTies,
            string? Filter,
            Dictionary<string, object> PrimaryKeyValues,
            int partitionId,
            Dictionary<string, int> PrimaryKeyToOrdinal,
            List<ColumnParameterType> PrimaryKeyParameterTypes,
            ILogger Logger,
            string StreamName,
            string OperatorId,
            CancellationToken StopToken)
        {

        }
    }
}