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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.StarRocks.Internal
{
    internal class StarRocksSinkFactory : AbstractConnectorSinkFactory, ITableProvider
    {
        private readonly StarRocksSinkOptions _options;
        private Dictionary<StarRocksTableKey, TableMetadata>? _tablesCache;

        public StarRocksSinkFactory(StarRocksSinkOptions options)
        {
            this._options = options;
        }

        public override bool CanHandle(WriteRelation writeRelation)
        {
            return true;
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
        {
            if (writeRelation.Overwrite)
            {
                throw new NotSupportedException("Starrocks sink does not support overwrite.");
            }

            if (!TryGetTableInformation(writeRelation.NamedObject.Names, out var metadata))
            {
                throw new InvalidOperationException($"Table '{string.Join(".", writeRelation.NamedObject.Names)}' not found in Starrocks.");
            }

            // Validate that all insert fields exist in starrocks table
            for (int i = 0; i < writeRelation.TableSchema.Names.Count; i++)
            {
                var insertName = writeRelation.TableSchema.Names[i];

                bool foundName = false;
                foreach(var name in metadata.Schema.Names)
                {
                    if (insertName.Equals(name, StringComparison.OrdinalIgnoreCase))
                    {
                        foundName = true;
                    }
                }
                if (!foundName)
                {
                    throw new InvalidOperationException($"Column '{insertName}' not found in Starrocks table '{string.Join(".", writeRelation.NamedObject.Names)}'.");
                }
            }

            return new StarRocksPrimaryKeySink(_options, _options.ExecutionMode, writeRelation, dataflowBlockOptions);
        }

        // Asked several times per build, a failed lookup is not kept
        private readonly ConcurrentDictionary<string, Lazy<List<string>?>> _rowStoreKeys = new ConcurrentDictionary<string, Lazy<List<string>?>>(StringComparer.Ordinal);

        private List<string>? LookUpRowStoreKeys(List<string> names)
        {
            try
            {
                // On the pool, with the retries the sink itself uses
                var client = _options.ClientFactory.CreateClient(_options);
                return Task.Run(async () => (await _options.ResiliencePipeline.ExecuteAsync(async _ => await client.GetTableInfo(names))).PrimaryKeys).GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                // Without its keys the plan would change between builds
                throw new RowStoreKeyLookupException($"Could not look up the primary keys of '{string.Join(".", names)}' for late materialization.", e);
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
            var names = CachedRowStoreKeys(writeRelation.NamedObject.DotSeperated, () => LookUpRowStoreKeys(writeRelation.NamedObject.Names));
            if (names == null || names.Count == 0)
            {
                return null;
            }
            var keys = new List<int>();
            foreach (var name in names)
            {
                int index = writeRelation.TableSchema.Names.FindIndex(x => x.Equals(name, StringComparison.OrdinalIgnoreCase));
                if (index < 0)
                {
                    return null;
                }
                keys.Add(index);
            }
            return keys;
        }

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
        {
            return new TableLineageMetadata("starrocks", writeRelation.NamedObject.DotSeperated, writeRelation.TableSchema);
        }

        public bool TryGetTableInformation(IReadOnlyList<string> tableName, [NotNullWhen(true)] out TableMetadata? tableMetadata)
        {
            if (tableName.Count != 2)
            {
                tableMetadata = default;
                return false;
            }

            if (_tablesCache == null)
            {
                _tablesCache = StarRocksUtils.GetTables(_options).GetAwaiter().GetResult();
            }

            var key = new StarRocksTableKey(tableName[0], tableName[1]);

            return _tablesCache.TryGetValue(key, out tableMetadata);
        }

        public bool TryHandleTableFunction(IReadOnlyList<string> tableName, TableProviderTableFunctionArguments sqlTableFunction, [NotNullWhen(true)] out TableProviderTableFunctionResult? relation)
        {
            relation = null;
            return false;
        }
    }
}
