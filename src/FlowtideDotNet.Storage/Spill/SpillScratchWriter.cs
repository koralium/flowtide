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

using System.Buffers;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Bounded <see cref="IBufferWriter{T}"/> backed by <see cref="SpillBufferPool"/> for serializing spill records
    /// without growing per-client managed arrays. Enforces <c>MaxRecordBytes</c> and declines cleanly under eviction
    /// scratch pressure without blocking.
    /// </summary>
    internal sealed class SpillScratchWriter : IBufferWriter<byte>, IDisposable
    {
        private const int DefaultInitialCapacity = 64 * 1024;
        private const int MinFallbackCapacity = 4 * 1024;

        private readonly SpillBufferPool _pool;
        private long _maxRecordBytes;
        private bool _allowOutOfBudget;
        private long? _pageKey;
        private SpillPooledBuffer _buffer;
        private int _written;
        private bool _disposed;

        public SpillScratchWriter(
            SpillBufferPool pool,
            long maxRecordBytes,
            bool allowOutOfBudget,
            long? pageKey = null)
        {
            _pool = pool;
            Reset(maxRecordBytes, allowOutOfBudget, pageKey);
        }

        public void Reset(long maxRecordBytes, bool allowOutOfBudget, long? pageKey = null)
        {
            if (_buffer.IsValid)
            {
                _buffer.Dispose();
                _buffer = default;
            }
            _maxRecordBytes = maxRecordBytes > 0 ? maxRecordBytes : SpillStoreOptions.DefaultMaxRecordBytes;
            _allowOutOfBudget = allowOutOfBudget;
            _pageKey = pageKey;
            _written = 0;
            _disposed = false;
        }

        public void ReleaseBuffer()
        {
            _written = 0;
            if (_buffer.IsValid)
            {
                _buffer.Dispose();
                _buffer = default;
            }
        }

        public int WrittenCount => _written;

        public ReadOnlyMemory<byte> WrittenMemory => _written == 0 ? ReadOnlyMemory<byte>.Empty : _buffer.Memory.Slice(0, _written);

        public ReadOnlySpan<byte> WrittenSpan => _written == 0 ? ReadOnlySpan<byte>.Empty : _buffer.Span.Slice(0, _written);

        public void Advance(int count)
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(SpillScratchWriter));
            }
            if (count < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }
            if (count == 0)
            {
                return;
            }
            long next = (long)_written + count;
            if (next > _maxRecordBytes)
            {
                throw new SpillCapacityException("MaxRecordBytes", next, _maxRecordBytes, _pageKey);
            }
            if (!_buffer.IsValid || next > _buffer.Capacity)
            {
                throw new InvalidOperationException($"Cannot advance past current buffer capacity ({_buffer.Capacity}).");
            }
            _written = (int)next;
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.Memory.Slice(_written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.Span.Slice(_written);
        }

        private void EnsureCapacity(int sizeHint)
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(SpillScratchWriter));
            }
            if (sizeHint < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(sizeHint));
            }

            int neededHint = sizeHint == 0 ? 1 : sizeHint;
            long minRequired = (long)_written + neededHint;
            if (minRequired > _maxRecordBytes)
            {
                throw new SpillCapacityException("MaxRecordBytes", minRequired, _maxRecordBytes, _pageKey);
            }

            if (_buffer.IsValid && _buffer.Capacity - _written >= neededHint)
            {
                return;
            }

            long targetLong;
            if (!_buffer.IsValid)
            {
                targetLong = Math.Max(DefaultInitialCapacity, minRequired);
            }
            else
            {
                targetLong = Math.Max((long)_buffer.Capacity * 2L, minRequired);
            }

            long maxCap = Math.Min(_maxRecordBytes, int.MaxValue);
            if (targetLong > maxCap)
            {
                targetLong = maxCap;
            }
            if (targetLong > int.MaxValue)
            {
                throw new SpillCapacityException("MaxRecordBytes", targetLong, _maxRecordBytes, _pageKey);
            }

            int targetSize = (int)targetLong;
            if (!_pool.TryRent(targetSize, _allowOutOfBudget, out var nextBuffer))
            {
                // Under tight ScratchBytes budgets, fall back from the 64 KiB initial hint to the minimal needed size.
                int fallbackSize = (int)Math.Min(maxCap, Math.Max(MinFallbackCapacity, minRequired));
                if (fallbackSize >= targetSize || !_pool.TryRent(fallbackSize, _allowOutOfBudget, out nextBuffer))
                {
                    if (_allowOutOfBudget)
                    {
                        throw new ObjectDisposedException(nameof(SpillBufferPool));
                    }
                    throw new SpillAdmissionDeclinedException("ScratchBytes", targetSize);
                }
            }

            if (_written > 0 && _buffer.IsValid)
            {
                _buffer.Span.Slice(0, _written).CopyTo(nextBuffer.Span);
            }
            if (_buffer.IsValid)
            {
                _buffer.Dispose();
            }
            _buffer = nextBuffer;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }
            _disposed = true;
            _written = 0;
            if (_buffer.IsValid)
            {
                _buffer.Dispose();
                _buffer = default;
            }
        }
    }
}
