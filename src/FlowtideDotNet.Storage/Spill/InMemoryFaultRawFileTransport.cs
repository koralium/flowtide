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

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Thread-safe in-memory raw file transport with configurable alignment enforcement,
    /// simulated short reads/writes, fault injection, and active-operation reference tracking.
    /// </summary>
    internal sealed class InMemoryFaultRawFileTransport : IRawFileTransport
    {
        private const int RetiringBit = unchecked((int)0x8000_0000);
        private const int ActiveMask = 0x7FFF_FFFF;

        private readonly object _lock = new object();
        private readonly bool _enforceAlignment;
        private byte[] _data = Array.Empty<byte>();
        private long _length;
        private int _ioState;
        private int _closed;

        public InMemoryFaultRawFileTransport(int alignment = 4096, bool enforceAlignment = false, bool supportsOverlappedAsyncReads = true)
        {
            RawTransferHelper.ValidateAlignment(alignment);
            Alignment = alignment;
            _enforceAlignment = enforceAlignment;
            SupportsOverlappedAsyncReads = supportsOverlappedAsyncReads;
        }

        public int Alignment { get; }
        public bool RequiresAlignedTransfers => _enforceAlignment;
        public bool SupportsOverlappedAsyncReads { get; }
        public bool IsRetired => (Volatile.Read(ref _ioState) & RetiringBit) != 0;
        public bool IsClosed => Volatile.Read(ref _closed) != 0;
        public int ActiveOperations => Volatile.Read(ref _ioState) & ActiveMask;

        /// <summary>
        /// When &gt; 0, caps the bytes transferred per <see cref="ReadAt"/> / <see cref="WriteAt"/> call
        /// to exercise exact-transfer retry loops.
        /// </summary>
        public int MaxBytesPerTransfer { get; set; }

        /// <summary>
        /// When true, simulates a zero-byte short write to verify <see cref="RawTransferHelper.WriteExact"/> fails fast.
        /// </summary>
        public bool SimulateZeroWrite { get; set; }

        public Action<long, int>? BeforeReadHook { get; set; }
        public Action<long, int>? BeforeWriteHook { get; set; }
        public Func<long, int, CancellationToken, ValueTask>? BeforeAsyncReadHook { get; set; }

        private long _readCalls;
        private long _writeCalls;
        private long _readBytes;
        private long _writeBytes;

        public long ReadCalls => Volatile.Read(ref _readCalls);
        public long WriteCalls => Volatile.Read(ref _writeCalls);
        public long ReadBytes => Volatile.Read(ref _readBytes);
        public long WriteBytes => Volatile.Read(ref _writeBytes);

        public long Length
        {
            get
            {
                EnterIo();
                try
                {
                    lock (_lock)
                    {
                        return _length;
                    }
                }
                finally
                {
                    ExitIo();
                }
            }
        }

        public int ReadAt(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, destination.Length);
            EnterIo();
            try
            {
                BeforeReadHook?.Invoke(offset, destination.Length);
                Interlocked.Increment(ref _readCalls);
                lock (_lock)
                {
                    if (offset >= _length)
                    {
                        return 0;
                    }
                    int available = (int)Math.Min(destination.Length, _length - offset);
                    if (MaxBytesPerTransfer > 0 && available > MaxBytesPerTransfer)
                    {
                        available = MaxBytesPerTransfer;
                    }
                    _data.AsSpan((int)offset, available).CopyTo(destination);
                    Interlocked.Add(ref _readBytes, available);
                    return available;
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public int WriteAt(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, source.Length);
            EnterIo();
            try
            {
                BeforeWriteHook?.Invoke(offset, source.Length);
                Interlocked.Increment(ref _writeCalls);
                if (SimulateZeroWrite)
                {
                    return 0;
                }
                int count = source.Length;
                if (MaxBytesPerTransfer > 0 && count > MaxBytesPerTransfer)
                {
                    count = MaxBytesPerTransfer;
                }
                lock (_lock)
                {
                    long end = checked(offset + count);
                    EnsureCapacity_Locked(end);
                    // Zero newly exposed sparse gap after truncation so old bytes are never visible.
                    if (offset > _length)
                    {
                        _data.AsSpan((int)_length, (int)(offset - _length)).Clear();
                    }
                    source.Slice(0, count).CopyTo(_data.AsSpan((int)offset, count));
                    if (end > _length)
                    {
                        _length = end;
                    }
                    Interlocked.Add(ref _writeBytes, count);
                    return count;
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, destination.Length);
            EnterIo();
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (BeforeAsyncReadHook != null)
                {
                    await BeforeAsyncReadHook(offset, destination.Length, cancellationToken).ConfigureAwait(false);
                }
                BeforeReadHook?.Invoke(offset, destination.Length);
                Interlocked.Increment(ref _readCalls);
                lock (_lock)
                {
                    if (offset >= _length)
                    {
                        return 0;
                    }
                    int available = (int)Math.Min(destination.Length, _length - offset);
                    if (MaxBytesPerTransfer > 0 && available > MaxBytesPerTransfer)
                    {
                        available = MaxBytesPerTransfer;
                    }
                    _data.AsSpan((int)offset, available).CopyTo(destination.Span);
                    Interlocked.Add(ref _readBytes, available);
                    return available;
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public void SetLength(long length)
        {
            if (length < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length));
            }
            if (_enforceAlignment && (length & (Alignment - 1L)) != 0)
            {
                throw new ArgumentException($"Length {length} is not aligned to {Alignment} bytes.", nameof(length));
            }
            EnterIo();
            try
            {
                lock (_lock)
                {
                    if (length > _length)
                    {
                        EnsureCapacity_Locked(length);
                        _data.AsSpan((int)_length, (int)(length - _length)).Clear();
                    }
                    _length = length;
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public void EnterTransfer() => EnterIo();

        public void ExitTransfer() => ExitIo();

        public int ReadAtInTransfer(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, destination.Length);
            AssertInTransfer();
            BeforeReadHook?.Invoke(offset, destination.Length);
            Interlocked.Increment(ref _readCalls);
            lock (_lock)
            {
                if (offset >= _length)
                {
                    return 0;
                }
                int available = (int)Math.Min(destination.Length, _length - offset);
                if (MaxBytesPerTransfer > 0 && available > MaxBytesPerTransfer)
                {
                    available = MaxBytesPerTransfer;
                }
                _data.AsSpan((int)offset, available).CopyTo(destination);
                Interlocked.Add(ref _readBytes, available);
                return available;
            }
        }

        public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, source.Length);
            AssertInTransfer();
            BeforeWriteHook?.Invoke(offset, source.Length);
            Interlocked.Increment(ref _writeCalls);
            if (SimulateZeroWrite)
            {
                return 0;
            }
            int count = source.Length;
            if (MaxBytesPerTransfer > 0 && count > MaxBytesPerTransfer)
            {
                count = MaxBytesPerTransfer;
            }
            lock (_lock)
            {
                long end = checked(offset + count);
                EnsureCapacity_Locked(end);
                if (offset > _length)
                {
                    _data.AsSpan((int)_length, (int)(offset - _length)).Clear();
                }
                source.Slice(0, count).CopyTo(_data.AsSpan((int)offset, count));
                if (end > _length)
                {
                    _length = end;
                }
                Interlocked.Add(ref _writeBytes, count);
                return count;
            }
        }

        public async ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateTransfer(offset, destination.Length);
            AssertInTransfer();
            cancellationToken.ThrowIfCancellationRequested();
            if (BeforeAsyncReadHook != null)
            {
                await BeforeAsyncReadHook(offset, destination.Length, cancellationToken).ConfigureAwait(false);
            }
            BeforeReadHook?.Invoke(offset, destination.Length);
            Interlocked.Increment(ref _readCalls);
            lock (_lock)
            {
                if (offset >= _length)
                {
                    return 0;
                }
                int available = (int)Math.Min(destination.Length, _length - offset);
                if (MaxBytesPerTransfer > 0 && available > MaxBytesPerTransfer)
                {
                    available = MaxBytesPerTransfer;
                }
                _data.AsSpan((int)offset, available).CopyTo(destination.Span);
                Interlocked.Add(ref _readBytes, available);
                return available;
            }
        }

        private void AssertInTransfer()
        {
            if ((Volatile.Read(ref _ioState) & ActiveMask) == 0 || Volatile.Read(ref _closed) != 0)
            {
                throw new InvalidOperationException("In-transfer I/O called without an active EnterTransfer reference.");
            }
        }

        public void BeginRetire()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & RetiringBit) != 0)
                {
                    return;
                }
                int updated = current | RetiringBit;
                if (Interlocked.CompareExchange(ref _ioState, updated, current) == current)
                {
                    if ((current & ActiveMask) == 0)
                    {
                        CloseOnce();
                    }
                    return;
                }
            }
        }

        public void Dispose()
        {
            BeginRetire();
        }

        private void ValidateTransfer(long offset, int length)
        {
            if (offset < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (_enforceAlignment)
            {
                if ((offset & (Alignment - 1L)) != 0)
                {
                    throw new ArgumentException($"Offset {offset} is not aligned to {Alignment} bytes.", nameof(offset));
                }
                if ((length & (Alignment - 1)) != 0)
                {
                    throw new ArgumentException($"Length {length} is not aligned to {Alignment} bytes.", nameof(length));
                }
            }
        }

        private void EnsureCapacity_Locked(long required)
        {
            if (required > int.MaxValue)
            {
                throw new IOException($"In-memory transport exceeded maximum size ({required} bytes).");
            }
            if (_data.Length < required)
            {
                long next = Math.Max(4096, _data.Length);
                while (next < required)
                {
                    next = Math.Min(int.MaxValue, next * 2);
                }
                Array.Resize(ref _data, (int)next);
            }
        }

        private void EnterIo()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & RetiringBit) != 0)
                {
                    throw new ObjectDisposedException(nameof(InMemoryFaultRawFileTransport));
                }
                int active = current & ActiveMask;
                if (active == ActiveMask)
                {
                    throw new OverflowException("Too many concurrent raw file transport operations.");
                }
                if (Interlocked.CompareExchange(ref _ioState, current + 1, current) == current)
                {
                    return;
                }
            }
        }

        private void ExitIo()
        {
            int after = Interlocked.Decrement(ref _ioState);
            if (after == RetiringBit)
            {
                CloseOnce();
            }
        }

        private void CloseOnce()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0)
            {
                return;
            }
            lock (_lock)
            {
                _data = Array.Empty<byte>();
                _length = 0;
            }
        }
    }
}
