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

using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// How many key positions each separator of an internal page holds.
    /// A raw length of zero is the full key.
    /// </summary>
    internal sealed class ColumnSeparatorLengths : IDisposable
    {
        /// <summary>
        /// The longest prefix a raw length can name.
        /// </summary>
        public const int MaxRawLength = 255;

        private readonly int _positionCount;
        private readonly PrimitiveList<byte> _lengths;
        // Separators per raw length, bucket zero for full keys
        private readonly int[] _counts;
        private int _maxLength;
        private ulong _lengthMask;

        public ColumnSeparatorLengths(int positionCount, IMemoryAllocator memoryAllocator)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(positionCount);
            _positionCount = positionCount;
            _lengths = new PrimitiveList<byte>(memoryAllocator);
            // The whole key has no raw length but zero
            _counts = new int[Math.Min(positionCount, MaxRawLength + 1)];
        }

        public int Count => _lengths.Count;

        /// <summary>
        /// The positions of the tree's key.
        /// </summary>
        public int PositionCount => _positionCount;

        /// <summary>
        /// The longest separator held, in positions; zero when empty.
        /// </summary>
        public int MaxLength => _maxLength;

        /// <summary>
        /// Bit p: a separator ends after p positions (p below 64).
        /// </summary>
        public ulong LengthMask => _lengthMask;

        /// <summary>
        /// The raw length that stores a prefix of this many positions.
        /// The whole key, or a prefix past 255, is stored full.
        /// </summary>
        public byte RawLength(int positions)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(positions);
            if (positions >= _positionCount || positions > MaxRawLength)
            {
                return 0;
            }
            return (byte)positions;
        }

        /// <summary>
        /// The separators that are full keys.
        /// </summary>
        public int FullCount => _counts[0];

        /// <summary>
        /// Appends raw lengths read from a page, checked first.
        /// </summary>
        public void AddRange(ReadOnlySpan<byte> raws)
        {
            for (int i = 0; i < raws.Length; i++)
            {
                CheckRaw(raws[i]);
            }
            if (raws.Length == 0)
            {
                return;
            }
            // One growth, then nothing here can fail
            int start = _lengths.Count;
            _lengths.MoveAtIndex(start, raws.Length);
            raws.CopyTo(System.Runtime.InteropServices.MemoryMarshal.CreateSpan(ref _lengths.GetRef(start), raws.Length));
            for (int i = 0; i < raws.Length; i++)
            {
                Counted(raws[i]);
            }
        }

        /// <summary>
        /// Copies the raw lengths out, one byte per separator.
        /// </summary>
        public void CopyTo(Span<byte> destination)
        {
            if (_lengths.Count > 0)
            {
                System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref _lengths.GetRef(0), _lengths.Count).CopyTo(destination);
            }
        }

        /// <summary>
        /// The separators that are not full keys.
        /// </summary>
        public int ShortenedCount => _lengths.Count - _counts[0];

        /// <summary>
        /// The raw lengths, one per separator; valid until the next change.
        /// </summary>
        public ReadOnlySpan<byte> RawLengths => _lengths.Count == 0
            ? default
            : System.Runtime.InteropServices.MemoryMarshal.CreateReadOnlySpan(ref _lengths.GetRef(0), _lengths.Count);

        public byte GetRaw(int index)
        {
            if ((uint)index >= (uint)_lengths.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }
            return _lengths.Get(index);
        }

        /// <summary>
        /// True when the range holds a shortened separator.
        /// </summary>
        public bool AnyShortened(int start, int count)
        {
            CheckRange(start, count);
            if (_lengths.Count == _counts[0])
            {
                return false;
            }
            for (int i = start; i < start + count; i++)
            {
                if (_lengths.Get(i) != 0)
                {
                    return true;
                }
            }
            return false;
        }

        /// <summary>
        /// The positions the separator at the index holds.
        /// </summary>
        public int GetLength(int index)
        {
            var raw = GetRaw(index);
            return raw == 0 ? _positionCount : raw;
        }

        /// <summary>
        /// True when a shortened separator holds exactly this many positions.
        /// </summary>
        public bool EndsAt(int positions)
        {
            if ((uint)positions >= (uint)_counts.Length || positions == 0)
            {
                return false;
            }
            return positions < 64 ? (_lengthMask & (1UL << positions)) != 0 : _counts[positions] > 0;
        }

        public void Add(byte raw)
        {
            CheckRaw(raw);
            _lengths.Add(raw);
            Counted(raw);
        }

        public void InsertAt(int index, byte raw)
        {
            CheckRaw(raw);
            if ((uint)index > (uint)_lengths.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }
            _lengths.InsertAt(index, raw);
            Counted(raw);
        }

        public void Update(int index, byte raw)
        {
            CheckRaw(raw);
            var before = GetRaw(index);
            if (before == raw)
            {
                return;
            }
            _lengths.Update(index, raw);
            Counted(raw);
            Uncounted(before);
        }

        public void RemoveAt(int index)
        {
            var raw = GetRaw(index);
            _lengths.RemoveAt(index);
            Uncounted(raw);
        }

        public void RemoveRange(int start, int count)
        {
            CheckRange(start, count);
            bool emptied = false;
            for (int i = start; i < start + count; i++)
            {
                emptied |= --_counts[_lengths.Get(i)] == 0;
            }
            _lengths.RemoveRange(start, count);
            if (emptied)
            {
                Recount();
            }
        }

        /// <summary>
        /// True when another page's lengths can move here.
        /// </summary>
        public bool Accepts(ColumnSeparatorLengths? source)
        {
            return source == null || (!ReferenceEquals(source, this) && source._positionCount == _positionCount);
        }

        /// <summary>
        /// Inserts another page's lengths; null: that many full keys.
        /// The source is never this page.
        /// </summary>
        public void InsertRangeFrom(int index, ColumnSeparatorLengths? source, int start, int count)
        {
            CheckInsert(index, source, start, count);
            if (count == 0)
            {
                return;
            }
            if (source == null)
            {
                _lengths.InsertStaticRange(index, 0, count);
                _counts[0] += count;
                _maxLength = _positionCount;
                return;
            }
            _lengths.InsertRangeFrom(index, source._lengths, start, count);
            for (int i = start; i < start + count; i++)
            {
                // An insert can only raise the maximum and add mask bits
                Counted(source._lengths.Get(i));
            }
        }

        // Positions ascending and distinct, as the columns' batch delete takes them
        public void DeleteBatch(ReadOnlySpan<int> positions)
        {
            CheckBatch(positions);
            bool emptied = false;
            for (int i = 0; i < positions.Length; i++)
            {
                emptied |= --_counts[_lengths.Get(positions[i])] == 0;
            }
            _lengths.DeleteBatch(positions);
            if (emptied)
            {
                Recount();
            }
        }

        // The checks a caller runs before it changes its columns

        public void CheckRange(int start, int count)
        {
            if (start < 0 || count < 0 || (long)start + count > _lengths.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(count), $"No {count} separators at {start} of {_lengths.Count}.");
            }
        }

        public void CheckBatch(ReadOnlySpan<int> positions)
        {
            int previous = -1;
            for (int i = 0; i < positions.Length; i++)
            {
                if (positions[i] <= previous || positions[i] >= _lengths.Count)
                {
                    throw new ArgumentOutOfRangeException(nameof(positions));
                }
                previous = positions[i];
            }
        }

        public void CheckInsert(int index, ColumnSeparatorLengths? source, int start, int count)
        {
            if (!Accepts(source))
            {
                throw new InvalidOperationException("These separators cannot move to this page.");
            }
            if (count < 0 || (uint)index > (uint)_lengths.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }
            if (source != null && (start < 0 || (long)start + count > source._lengths.Count))
            {
                throw new ArgumentOutOfRangeException(nameof(start));
            }
        }

        private void CheckRaw(byte raw)
        {
            if (raw >= _counts.Length)
            {
                throw new ArgumentOutOfRangeException(nameof(raw), raw, $"A key of {_positionCount} positions has no prefix of that length.");
            }
        }

        private void Counted(byte raw)
        {
            _counts[raw]++;
            if (raw == 0)
            {
                _maxLength = _positionCount;
                return;
            }
            if (raw < 64)
            {
                _lengthMask |= 1UL << raw;
            }
            if (raw > _maxLength)
            {
                _maxLength = raw;
            }
        }

        private void Uncounted(byte raw)
        {
            if (--_counts[raw] == 0)
            {
                // The last of its length: the maximum may have dropped
                Recount();
            }
        }

        // At most 256 buckets
        private void Recount()
        {
            ulong mask = 0;
            int max = 0;
            for (int raw = 1; raw < _counts.Length; raw++)
            {
                if (_counts[raw] > 0)
                {
                    max = raw;
                    if (raw < 64)
                    {
                        mask |= 1UL << raw;
                    }
                }
            }
            _lengthMask = mask;
            _maxLength = _counts[0] > 0 ? _positionCount : max;
        }

        /// <summary>
        /// The bytes the lengths add to their page.
        /// </summary>
        public int GetByteSize() => _lengths.Count;

        public void Dispose()
        {
            _lengths.Dispose();
        }
    }
}
