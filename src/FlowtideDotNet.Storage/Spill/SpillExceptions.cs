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
    /// Thrown when a spill operation permanently exceeds <see cref="SpillStoreOptions.MaxRecordBytes"/> or a saturated budget.
    /// </summary>
    public sealed class SpillCapacityException : Exception
    {
        public string BudgetName { get; }
        public long RequestedBytes { get; }
        public long LimitBytes { get; }
        public long? PageKey { get; }

        public SpillCapacityException(string budgetName, long requestedBytes, long limitBytes, long? pageKey = null, string? message = null, Exception? innerException = null)
            : base(message ?? FormatMessage(budgetName, requestedBytes, limitBytes, pageKey), innerException)
        {
            BudgetName = budgetName;
            RequestedBytes = requestedBytes;
            LimitBytes = limitBytes;
            PageKey = pageKey;
        }

        private static string FormatMessage(string budgetName, long requestedBytes, long limitBytes, long? pageKey)
        {
            return pageKey.HasValue
                ? $"Spill capacity exceeded for page {pageKey.Value} on budget '{budgetName}': requested {requestedBytes} bytes, limit {limitBytes} bytes."
                : $"Spill capacity exceeded on budget '{budgetName}': requested {requestedBytes} bytes, limit {limitBytes} bytes.";
        }
    }

    /// <summary>
    /// Internal signal thrown when a declinable spill reservation is temporarily refused so eviction requeues the victim.
    /// </summary>
    internal sealed class SpillAdmissionDeclinedException : Exception
    {
        public string BudgetName { get; }
        public long RequestedBytes { get; }

        public SpillAdmissionDeclinedException(string budgetName, long requestedBytes)
            : base($"Spill admission temporarily declined on budget '{budgetName}' for {requestedBytes} bytes.")
        {
            BudgetName = budgetName;
            RequestedBytes = requestedBytes;
        }
    }

    /// <summary>
    /// Internal exception thrown when a spill store has entered the terminal failed state.
    /// </summary>
    internal sealed class SpillStoreFailedException : Exception
    {
        public SpillStoreFailedException(Exception innerException)
            : base("The spill store has entered a terminal failed state.", innerException)
        {
        }
    }
}
