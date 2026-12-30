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

using System.Runtime.CompilerServices;

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    /// <summary>
    /// Growable buffer that formats rows directly as utf8, all generated content is ascii.
    /// </summary>
    internal sealed class Utf8Buffer
    {
        private const string LetterTable = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyzETAOINSRHL  ";
        private static readonly byte[] s_letters = System.Text.Encoding.ASCII.GetBytes(LetterTable);

        private byte[] _data = new byte[64 * 1024];
        private int _length;

        public int Length => _length;

        public long Rows { get; private set; }

        public ReadOnlySpan<byte> Written => _data.AsSpan(0, _length);

        public void Clear()
        {
            _length = 0;
            Rows = 0;
        }

        public void RemoveLast(int count)
        {
            _length -= count;
        }

        private Span<byte> Reserve(int count)
        {
            if (_length + count > _data.Length)
            {
                Array.Resize(ref _data, Math.Max(_data.Length * 2, _length + count));
            }
            return _data.AsSpan(_length, count);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Utf8Buffer Add(char c)
        {
            Reserve(1)[0] = (byte)c;
            _length++;
            return this;
        }

        public Utf8Buffer Add(string value)
        {
            var span = Reserve(value.Length);
            for (int i = 0; i < value.Length; i++)
            {
                span[i] = (byte)value[i];
            }
            _length += value.Length;
            return this;
        }

        public Utf8Buffer Add(ReadOnlySpan<byte> value)
        {
            value.CopyTo(Reserve(value.Length));
            _length += value.Length;
            return this;
        }

        public Utf8Buffer Add(long value)
        {
            value.TryFormat(Reserve(20), out var written, default, null);
            _length += written;
            return this;
        }

        /// <summary>
        /// Writes a number with leading zeros
        /// </summary>
        public Utf8Buffer AddPadded(long value, int width)
        {
            var span = Reserve(width);
            for (int i = width - 1; i >= 0; i--)
            {
                span[i] = (byte)('0' + value % 10);
                value /= 10;
            }
            _length += width;
            return this;
        }

        public Utf8Buffer AddOptional(int? value)
        {
            return value.HasValue ? Add(value.Value) : this;
        }

        public Utf8Buffer AddOptional(char? value)
        {
            return value.HasValue ? Add(value.Value) : this;
        }

        /// <summary>
        /// Writes an amount in cents as a number with two decimals
        /// </summary>
        public Utf8Buffer AddCents(long cents)
        {
            if (cents < 0)
            {
                Add('-');
                cents = -cents;
            }
            return Add(cents / 100).Add('.').AddPadded(cents % 100, 2);
        }

        /// <summary>
        /// Writes an amount in cents, right aligned in a fixed width column
        /// </summary>
        public Utf8Buffer AddCentsRight(long cents, int width)
        {
            var start = _length;
            AddCents(cents);
            return AlignRight(start, width);
        }

        public Utf8Buffer AddRight(long value, int width)
        {
            var start = _length;
            Add(value);
            return AlignRight(start, width);
        }

        private Utf8Buffer AlignRight(int start, int width)
        {
            var written = _length - start;
            var padding = width - written;
            if (padding < 0)
            {
                throw new InvalidOperationException($"A value of {written} characters does not fit in a column of {width}.");
            }
            Reserve(padding);
            _data.AsSpan(start, written).CopyTo(_data.AsSpan(start + padding));
            _data.AsSpan(start, padding).Fill((byte)' ');
            _length += padding;
            return this;
        }

        /// <summary>
        /// Fills up a fixed width column with spaces, start is the position where the column begins.
        /// </summary>
        public Utf8Buffer PadColumn(int start, int width)
        {
            var padding = width - (_length - start);
            if (padding < 0)
            {
                throw new InvalidOperationException($"A value of {_length - start} characters does not fit in a column of {width}.");
            }
            Reserve(padding).Fill((byte)' ');
            _length += padding;
            return this;
        }

        public Utf8Buffer AddColumn(string value, int width)
        {
            var start = _length;
            return Add(value).PadColumn(start, width);
        }

        /// <summary>
        /// yyyy-MM-dd
        /// </summary>
        public Utf8Buffer AddDate(int dayNumber)
        {
            var date = DateOnly.FromDayNumber(dayNumber);
            return AddPadded(date.Year, 4).Add('-').AddPadded(date.Month, 2).Add('-').AddPadded(date.Day, 2);
        }

        /// <summary>
        /// yyyyMMdd
        /// </summary>
        public Utf8Buffer AddCompactDate(int dayNumber)
        {
            var date = DateOnly.FromDayNumber(dayNumber);
            return AddPadded(date.Year * 10000 + date.Month * 100 + date.Day, 8);
        }

        /// <summary>
        /// yyyy-MM-dd HH:mm:ss
        /// </summary>
        public Utf8Buffer AddTimestamp(long seconds, char separator = ' ')
        {
            AddDate(Time.DayOf(seconds)).Add(separator);
            var time = seconds % Time.SecondsPerDay;
            return AddPadded(time / 3600, 2).Add(':').AddPadded(time / 60 % 60, 2).Add(':').AddPadded(time % 60, 2);
        }

        /// <summary>
        /// yyyyMMdd-HHmmss
        /// </summary>
        public Utf8Buffer AddCompactTimestamp(long seconds)
        {
            AddCompactDate(Time.DayOf(seconds)).Add('-');
            var time = seconds % Time.SecondsPerDay;
            return AddPadded(time / 3600 * 10000 + time / 60 % 60 * 100 + time % 60, 6);
        }

        /// <summary>
        /// Random letters with some spaces, never starts or ends with a space.
        /// </summary>
        public Utf8Buffer AddLetters(ref Rng rng, int minLength, int maxLength)
        {
            var length = rng.Between(minLength, maxLength);
            var span = Reserve(length);
            ulong bits = 0;
            int available = 0;
            for (int i = 0; i < length; i++)
            {
                if (available == 0)
                {
                    bits = rng.NextULong();
                    available = 10;
                }
                span[i] = s_letters[(int)(bits & 63)];
                bits >>= 6;
                available--;
            }
            if (span[0] == ' ')
            {
                span[0] = (byte)'Q';
            }
            if (span[length - 1] == ' ')
            {
                span[length - 1] = (byte)'q';
            }
            _length += length;
            return this;
        }

        public void ToUpper(int start)
        {
            foreach (ref var c in _data.AsSpan(start, _length - start))
            {
                if (c is >= (byte)'a' and <= (byte)'z')
                {
                    c -= 32;
                }
            }
        }

        public void ToLower(int start)
        {
            foreach (ref var c in _data.AsSpan(start, _length - start))
            {
                if (c is >= (byte)'A' and <= (byte)'Z')
                {
                    c += 32;
                }
            }
        }

        /// <summary>
        /// Ends a line without counting it as a row
        /// </summary>
        public Utf8Buffer NewLine()
        {
            return Add('\r').Add('\n');
        }

        public void EndRow()
        {
            NewLine();
            Rows++;
        }
    }

    /// <summary>
    /// Points in time are handled as seconds since 0001-01-01, days as the day number of <see cref="DateOnly"/>.
    /// </summary>
    internal static class Time
    {
        public const long SecondsPerDay = 86400;

        public static int Day(int year, int month, int day)
        {
            return new DateOnly(year, month, day).DayNumber;
        }

        public static long StartOf(int dayNumber)
        {
            return dayNumber * SecondsPerDay;
        }

        public static int DayOf(long seconds)
        {
            return (int)(seconds / SecondsPerDay);
        }
    }
}
