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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // The validator and the source agree on a content store's emit
    public class ContentStoreEmitValidationTests
    {
        private static ReadRelation Read(List<int> emit, string? rowStore, int[] rowStored, params int[] contentStored)
        {
            return new ReadRelation()
            {
                BaseSchema = new NamedStruct() { Names = ["a", "b", "c"] },
                NamedTable = new NamedTable() { Names = ["t"] },
                Emit = emit,
                RowStore = rowStore == null ? null : new RowStoreDefinition() { Name = rowStore, StoredColumns = rowStored.ToList() },
                ContentStore = new RowStoreDefinition() { Name = "texts", StoredColumns = contentStored.ToList() }
            };
        }

        private static Relation Fetched(ReadRelation read)
        {
            var fetches = new List<RowStoreFetch>();
            int length = read.OutputLength;
            if (read.RowStore != null)
            {
                fetches.Add(new RowStoreFetch() { ReferenceColumn = length - 2, StoreName = "texts", Columns = [0] });
                fetches.Add(new RowStoreFetch() { ReferenceColumn = length - 1, StoreName = read.RowStore.Name, Columns = [0] });
            }
            else
            {
                fetches.Add(new RowStoreFetch() { ReferenceColumn = length - 1, StoreName = "texts", Columns = Enumerable.Range(0, read.ContentStore!.StoredColumns.Count).ToList() });
            }
            var emit = new List<int>();
            for (int i = 0; i < length + fetches.Sum(x => x.Columns.Count); i++)
            {
                if (i < length - fetches.Count || i >= length)
                {
                    emit.Add(i);
                }
            }
            var fetch = new FetchRequiredColumnsRelation() { Input = read, Fetches = fetches, Emit = emit };
            var names = new List<string>();
            for (int i = 0; i < fetch.OutputLength; i++)
            {
                names.Add("c" + i);
            }
            return new WriteRelation() { Input = fetch, NamedObject = new NamedTable() { Names = ["output"] }, TableSchema = new NamedStruct() { Names = names } };
        }

        // True when the source's layout takes the read
        private static bool SourceTakes(ReadRelation read)
        {
            try
            {
                RowStoreHost.ReadLayouts(read.RowStore, read.ContentStore!, "t", 3, [0], read.Emit!);
                return true;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        private static bool ValidatorTakes(ReadRelation read)
        {
            try
            {
                RowReferencePlanValidator.Validate([Fetched(read)]);
                return true;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        [Theory]
        [InlineData(new[] { 0, 1, 1 }, null, new int[0], new[] { 1 })]
        [InlineData(new[] { 0, 1, 1 }, null, new int[0], new[] { 1, 2 })]
        [InlineData(new[] { 0, 1, 1, 2 }, "rows", new[] { 2 }, new[] { 1 })]
        [InlineData(new[] { 0, 2, 1 }, null, new int[0], new[] { 1 })]
        [InlineData(new[] { 0, 2, 1, 1 }, null, new int[0], new[] { 2 })]
        [InlineData(new[] { 0, 2, 1 }, "rows", new[] { 2 }, new[] { 1 })]
        [InlineData(new[] { 0, 1, 2, 1 }, "rows", new[] { 1 }, new[] { 2 })]
        public void TheValidatorTakesAContentReadWhenTheSourceDoes(int[] emit, string? rowStore, int[] rowStored, int[] contentStored)
        {
            var read = Read(emit.ToList(), rowStore, rowStored, contentStored);
            Assert.Equal(SourceTakes(read), ValidatorTakes(Read(emit.ToList(), rowStore, rowStored, contentStored)));
        }
    }
}
