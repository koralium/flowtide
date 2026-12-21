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

using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tree
{
    public class ListValueContainer<V> : IValueContainer<V>
    {
        // Values of one size each: nothing stored changes
        public bool TryGetSharedPageGrowth(in V added, out int storedGrowth, out int addedGrowth)
        {
            storedGrowth = 0;
            addedGrowth = 0;
            return true;
        }

        internal readonly List<V> _values;

        public ListValueContainer()
        {
            _values = new List<V>();
        }

        public int Count => _values.Count;

        public void AddRangeFrom(IValueContainer<V> container, int start, int count)
        {
            if (container is ListValueContainer<V> listValueContainer)
            {
                _values.AddRange(listValueContainer._values.GetRange(start, count));
            }
            else
            {
                throw new NotImplementedException();
            }
        }

        public void DeleteBatch(ReadOnlySpan<int> positions)
        {
            if (positions.Length == 0)
            {
                return;
            }
            // One pass: what stays moves down over what goes
            var values = CollectionsMarshal.AsSpan(_values);
            int write = positions[0];
            int next = 0;
            for (int read = positions[0]; read < values.Length; read++)
            {
                if (next < positions.Length && positions[next] == read)
                {
                    next++;
                    continue;
                }
                values[write++] = values[read];
            }
            _values.RemoveRange(write, _values.Count - write);
        }

        public void Dispose()
        {
        }

        public V Get(int index)
        {
            return _values[index];
        }

        public int GetByteSize()
        {
            return -1;
        }

        public int GetByteSize(int start, int end)
        {
            return -1;
        }

        public ref V GetRef(int index)
        {
            return ref CollectionsMarshal.AsSpan(_values)[index];
        }

        public void Insert(int index, V value)
        {
            _values.Insert(index, value);
        }

        public void InsertFrom(V[] values, ReadOnlySpan<int> sortedLookup, ReadOnlySpan<int> targetPositions)
        {
            for (int i = sortedLookup.Length - 1; i >= 0; i--)
            {
                int oIdx = sortedLookup[i];
                var value = values[oIdx];
                _values.Insert(targetPositions[i], value);
            }
        }

        public void RemoveAt(int index)
        {
            _values.RemoveAt(index);
        }

        public void RemoveRange(int start, int count)
        {
            _values.RemoveRange(start, count);
        }

        public void Update(int index, V value)
        {
            _values[index] = value;
        }
    }
}
