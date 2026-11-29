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

using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.SqlServer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Tests.SqlServer;
using Microsoft.Data.SqlClient;
using System.Collections.Concurrent;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.SqlServer.SqlServer
{
    internal class SqlServerSinkFactory : AbstractConnectorSinkFactory
    {
        private readonly SqlServerSinkOptions sqlServerSinkOptions;
        private readonly SqlServerTableProvider _sqlServerTableProvider;

        public SqlServerSinkFactory(SqlServerSinkOptions sqlServerSinkOptions)
        {
            this.sqlServerSinkOptions = sqlServerSinkOptions;
            _sqlServerTableProvider = new SqlServerTableProvider(sqlServerSinkOptions.ConnectionStringFunc, sqlServerSinkOptions.UseDatabaseDefinedInConnectionStringOnly);
        }

        /// <summary>
        /// Loads all available table names in the database
        /// </summary>
        /// <returns></returns>
        private async Task<HashSet<string>> LoadAvailableTablesList()
        {
            using var conn = new SqlConnection(sqlServerSinkOptions.ConnectionStringFunc());
            conn.Open();
            var tableNamesList = await SqlServerUtils.GetFullTableNames(conn);
            return tableNamesList.ToHashSet(StringComparer.OrdinalIgnoreCase);
        }

        public override bool SupportsPrimaryKeyDeclaration => true;

        public override bool CanHandle(WriteRelation writeRelation)
        {
            return _sqlServerTableProvider.TryGetTableInformation(writeRelation.NamedObject.Names, out _);
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
        {
            if (writeRelation.Overwrite)
            {
                throw new NotSupportedException("SQL Server sink does not support overwrite.");
            }
            return new ColumnSqlServerSink(sqlServerSinkOptions, writeRelation, dataflowBlockOptions);
        }

        // Asked several times per build, a failed lookup is not kept
        private readonly ConcurrentDictionary<string, Lazy<List<string>?>> _rowStoreKeys = new ConcurrentDictionary<string, Lazy<List<string>?>>(StringComparer.Ordinal);

        private List<string>? LookUpRowStoreKeys(string table)
        {
            try
            {
                // On the pool, a caller's scheduler may be busy with us
                return Task.Run(async () =>
                {
                    using var conn = new SqlConnection(sqlServerSinkOptions.ConnectionStringFunc());
                    await conn.OpenAsync();
                    return await SqlServerUtils.GetPrimaryKeys(conn, table);
                }).GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                // Without its keys the plan would change between builds
                throw new RowStoreKeyLookupException($"Could not look up the primary keys of '{table}' for late materialization.", e);
            }
        }


        private List<string>? CachedRowStoreKeys(string table, Func<List<string>?> lookup)
        {
            var entry = _rowStoreKeys.GetOrAdd(table, _ => new Lazy<List<string>?>(lookup));
            try
            {
                return entry.Value;
            }
            catch
            {
                // The next build asks again
                _rowStoreKeys.TryRemove(new KeyValuePair<string, Lazy<List<string>?>>(table, entry));
                throw;
            }
        }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation)
        {
            List<string>? names = writeRelation.PrimaryKeyNames;
#pragma warning disable CS0618 // Obsolete option must keep working until removed.
            names ??= sqlServerSinkOptions.CustomPrimaryKeys;
#pragma warning restore CS0618
            if (names == null)
            {
                names = CachedRowStoreKeys(writeRelation.NamedObject.DotSeperated, () => LookUpRowStoreKeys(writeRelation.NamedObject.DotSeperated));
            }
            if (names == null || names.Count == 0)
            {
                return null;
            }
            try
            {
                // The sink resolves its keys with the same call
                return SqlServerUtils.ResolvePrimaryKeyColumns(writeRelation.TableSchema.Names, names, writeRelation.NamedObject.DotSeperated).Indices;
            }
            catch (Exception)
            {
                return null;
            }
        }

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
        {
            if (includeSchema && _sqlServerTableProvider.TryGetTableInformation(writeRelation.NamedObject.Names, out var tableMetadata))
            {
                return new TableLineageMetadata("mssql", writeRelation.NamedObject.DotSeperated, tableMetadata.Schema);
            }

            return new TableLineageMetadata("mssql", writeRelation.NamedObject.DotSeperated, default);
        }
    }
}
