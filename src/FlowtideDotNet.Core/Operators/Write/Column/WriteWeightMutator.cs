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

using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Operators.Write.Column
{
    /// <summary>
    /// Adds a batch's weights to the rows a sink's tree holds
    /// </summary>
    internal readonly struct WriteWeightMutator : IRowMutator<ColumnRowReference, int>
    {
        private readonly int _columns;

        public WriteWeightMutator(int columns)
        {
            _columns = columns;
        }

        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            var batch = keys[0].referenceBatch;
            for (int i = 0; i < _columns; i++)
            {
                batch.Columns[i].GetPrefixSumByteSizes(indices, sizes);
            }
            int weights = 0;
            for (int i = 0; i < indices.Length; i++)
            {
                weights += sizeof(int);
                sizes[i] += weights;
            }
        }

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
        {
            if (incomingData == 0)
            {
                // A row without weight changes nothing
                return GenericWriteOperation.None;
            }
            if (!exists)
            {
                return GenericWriteOperation.Upsert;
            }
            incomingData += existingData;
            // A row whose weights cancel is gone
            return incomingData == 0 ? GenericWriteOperation.Delete : GenericWriteOperation.Upsert;
        }
    }
}
