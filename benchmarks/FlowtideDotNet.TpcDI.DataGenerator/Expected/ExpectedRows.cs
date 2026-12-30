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

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    /// <summary>
    /// Helpers for the files with the expected output, the rules are described in README.md.
    /// </summary>
    internal static class ExpectedRows
    {
        /// <summary>
        /// End date of the current version
        /// </summary>
        private static readonly int s_lastDay = Time.Day(9999, 12, 31);

        /// <summary>
        /// Starts a row that is correct from the first batch until the batch where it is replaced, which is null if that never happens.
        /// </summary>
        public static Utf8Buffer Start(Utf8Buffer b, int firstBatch, int? replacedInBatch)
        {
            b.Add(firstBatch).Add('|');
            if (replacedInBatch.HasValue)
            {
                b.Add(replacedInBatch.Value - 1);
            }
            return b.Add('|');
        }

        /// <summary>
        /// Writes the rows of a version. There are two when the next version comes in a later batch, since the end date changes in that batch.
        /// </summary>
        public static void WriteVersion(Utf8Buffer b, int batch, int day, int? nextBatch, int nextDay, Action<Utf8Buffer> writeColumns)
        {
            if (nextBatch != batch)
            {
                WriteVersionRow(b, batch, nextBatch, day, s_lastDay, isCurrent: true, writeColumns);
            }
            if (nextBatch.HasValue)
            {
                WriteVersionRow(b, nextBatch.Value, null, day, nextDay, isCurrent: false, writeColumns);
            }
        }

        /// <summary>
        /// Same as above for a version where the columns change in more batches as long as it is the current version.
        /// The columns are written with the batch of the change, or null when it is no longer the current version.
        /// </summary>
        public static void WriteVersion(Utf8Buffer b, int[] batches, int day, int? nextBatch, int nextDay, Action<Utf8Buffer, int?> writeColumns)
        {
            if (nextBatch != batches[0])
            {
                for (int i = 0; i < batches.Length; i++)
                {
                    var batch = batches[i];
                    WriteVersionRow(b, batch, i + 1 < batches.Length ? batches[i + 1] : nextBatch, day, s_lastDay, isCurrent: true, x => writeColumns(x, batch));
                }
            }
            if (nextBatch.HasValue)
            {
                WriteVersionRow(b, nextBatch.Value, null, day, nextDay, isCurrent: false, x => writeColumns(x, null));
            }
        }

        private static void WriteVersionRow(Utf8Buffer b, int firstBatch, int? replacedInBatch, int day, int endDay, bool isCurrent, Action<Utf8Buffer> writeColumns)
        {
            Start(b, firstBatch, replacedInBatch).AddDate(day).Add('|').AddDate(endDay).Add('|').Add(isCurrent ? "true" : "false").Add('|');
            writeColumns(b);
            b.EndRow();
        }

        /// <summary>
        /// Writes the date and time ids, yyyyMMdd and HHmmss
        /// </summary>
        public static Utf8Buffer AddDateAndTimeId(this Utf8Buffer b, long time)
        {
            var seconds = time % Time.SecondsPerDay;
            return b.AddCompactDate(Time.DayOf(time)).Add('|').AddPadded(seconds / 3600 * 10000 + seconds / 60 % 60 * 100 + seconds % 60, 6);
        }

        /// <summary>
        /// Returns the index of the version that is valid on the given day
        /// </summary>
        public static int FindVersion<T>(List<T> versions, int day, Func<T, int> getDay)
        {
            var index = versions.Count - 1;
            while (index >= 0 && getDay(versions[index]) > day)
            {
                index--;
            }
            return index >= 0 ? index : throw new InvalidOperationException("There is no version on the given day.");
        }
    }
}
