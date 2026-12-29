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

using FlowtideDotNet.Base;
using FlowtideDotNet.Core.ColumnStore;

namespace FlowtideDotNet.Core
{
    /// <summary>
    /// Represents a batch of stream events.
    /// A schema describes the name of the columns that is used for all events in this batch.
    /// The schema does not contain the data type in the column, since that can differ between events.
    /// </summary>
    public class StreamEventBatch : IRentable
    {
        //public IReadOnlyList<RowEvent> Events { get; }

        private EventBatchWeighted? _data;
        // Volatile: read outside the lock that makes it
        private volatile List<RowEvent>? _events;
        // Made of row events: converted on demand, under this lock
        private readonly List<RowEvent>? _rowEvents;
        // Remove later when row events have been removed
        private int _columnCount;

        // Temporary fix for rent count when row events are sent.
        private int _rentCount;

        public EventBatchWeighted Data => GetData();

        public IReadOnlyList<RowEvent> Events => GetEvents();

#if DEBUG_WRITE
        // Row events for debug files, a reference is shown as text
        internal IReadOnlyList<RowEvent> DebugEvents => _data != null ? RowEventToEventBatchData.EventBatchWeightedToDebugRowEvents(_data) : GetEvents();
#endif

        private IReadOnlyList<RowEvent> GetEvents()
        {
            if (_events != null)
            {
                return _events;
            }
            if (_data != null)
            {
                // Two readers may ask at once, the view is made once
                lock (_data)
                {
                    _events ??= RowEventToEventBatchData.EventBatchWeightedToRowEvents(_data);
                    return _events;
                }
            }
            throw new Exception("No events or data available");
        }

        private EventBatchWeighted GetData()
        {
            if (_rowEvents == null)
            {
                // Made of columns: set once, before anyone could read
                return _data ?? throw new Exception("No events or data available");
            }
            {
                // Two readers of one source may ask at once: converted once
                lock (_rowEvents)
                {
                    if (_data != null)
                    {
                        return _data;
                    }
                    var columnCount = _columnCount;
                    if (_rowEvents.Count > 0)
                    {
                        columnCount = _rowEvents[0].RowData.Length;
                    }
                    var data = RowEventToEventBatchData.ConvertToEventBatchData(_rowEvents, columnCount);
                    data.Rent(_rentCount);
                    // Shared with every reader from here, as columns sent as such
                    data.EventBatchData.SealForHandoff();
                    data.Weights.SealForHandoff();
                    data.Iterations.SealForHandoff();
                    _data = data;
                    return data;
                }
            }
        }

        public StreamEventBatch(EventBatchWeighted data)
        {
            _data = data;
            _columnCount = _data.EventBatchData.Columns.Count;

            // From here the data is shared with downstream readers, so writes to it are bugs.
            data.EventBatchData.SealForHandoff();
            data.Weights.SealForHandoff();
            data.Iterations.SealForHandoff();
        }

        public StreamEventBatch(List<RowEvent> events, int columnCount)
        {
            _events = events;
            _rowEvents = events;
            _columnCount = columnCount;
        }

        public void Rent(int count)
        {
            if (_rowEvents == null)
            {
                _data!.Rent(count);
                return;
            }
            // Row events: counted until they are converted, under their lock
            lock (_rowEvents)
            {
                if (_data != null)
                {
                    _data.Rent(count);
                }
                else
                {
                    _rentCount += count;
                }
            }
        }

        public void Return()
        {
            if (_rowEvents == null)
            {
                _data!.Return();
                return;
            }
            lock (_rowEvents)
            {
                if (_data != null)
                {
                    _data.Return();
                }
                else
                {
                    _rentCount -= 1;
                }
            }
        }
    }
}
