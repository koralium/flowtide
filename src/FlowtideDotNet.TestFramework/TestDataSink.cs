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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.ObjectConverter;
using FlowtideDotNet.Storage.Memory;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.TestFramework
{
    public class TestDataSink
    {
        private int updateVersion = 0;
        private int waitedVersion = 0;
        EventBatchData? _currentData;
        // A test was given the current batch and may still read it, so the garbage collector frees it
        private bool _currentDataGivenOut;
        private object _lock = new object();
        private Exception? _error;
        public TestDataSink()
        {

        }

        public EventBatchData? CurrentData
        {
            get
            {
                lock (_lock)
                {
                    _currentDataGivenOut = true;
                    return _currentData;
                }
            }
        }

        public IReadOnlyList<string>? PrimaryKeyNames { get; internal set; }

        internal void OnDataUpdate(EventBatchData data)
        {
            lock (_lock)
            {
                updateVersion++;
                if (!_currentDataGivenOut)
                {
                    _currentData?.Dispose();
                }
                _currentData = data;
                _currentDataGivenOut = false;
            }
        }

        internal void OnError(Exception error)
        {
            lock (_lock)
            {
                _error = error;
            }
        }

        public async Task<EventBatchData> WaitForUpdate(CancellationToken cancellationToken = default)
        {
            Monitor.Enter(_lock);
            try
            {
                while (updateVersion == waitedVersion)
                {
                    if (_error != null)
                    {
                        throw _error;
                    }
                    cancellationToken.ThrowIfCancellationRequested();
                    Monitor.Exit(_lock);
                    await Task.Delay(100, cancellationToken);
                    Monitor.Enter(_lock);
                }
                if (_error != null)
                {
                    throw _error;
                }
                waitedVersion = updateVersion;
                if (_currentData == null)
                {
                    throw new InvalidOperationException("No data available");
                }
                _currentDataGivenOut = true;
                return _currentData;
            }
            finally
            {
                if (Monitor.IsEntered(_lock))
                {
                    Monitor.Exit(_lock);
                }
            }
        }

        public bool IsCurrentDataEqual<T>(IEnumerable<T> data)
        {
            using var expectedBatch = BatchConverter.ConvertToBatchSorted(data, GlobalMemoryManager.Instance);
            // The next publish disposes the batch, so it waits for the compare
            lock (_lock)
            {
                return new EventBatchDataComparer().Equals(expectedBatch, _currentData);
            }
        }
    }
}
