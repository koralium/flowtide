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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait.Relations;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    internal class MockSinkFactory : RegexConnectorSinkFactory
    {
        private readonly Action<EventBatchData> onDataUpdate;
        private readonly Action<Watermark> onWatemrark;
        private readonly int egressCrashOnCheckpointCount;
        private readonly int checkpointsBeforeCrash;
        private readonly int deleteFailCount;
        private readonly Action<int>? onChangeRowsReceived;
        private readonly Action<long>? onCheckpointDone;
        private readonly Action<long>? onCompact;
        private readonly Action<long>? onCommitVersion;

        /// <param name="onDataUpdate">
        /// Owns the rows it is given. It disposes them if nobody reads them, rows that a test may still read
        /// are left to the garbage collector.
        /// </param>
        public MockSinkFactory(string regexPattern, Action<EventBatchData> onDataUpdate, int egressCrashOnCheckpointCount, Action<Watermark> onwatermark, int checkpointsBeforeCrash = 0, int deleteFailCount = 0, Action<int>? onChangeRowsReceived = null, Action<long>? onCheckpointDone = null, Action<long>? onCompact = null, Action<long>? onCommitVersion = null) : base(regexPattern)
        {
            this.onDataUpdate = onDataUpdate;
            this.egressCrashOnCheckpointCount = egressCrashOnCheckpointCount;
            this.onWatemrark = onwatermark;
            this.checkpointsBeforeCrash = checkpointsBeforeCrash;
            this.deleteFailCount = deleteFailCount;
            this.onChangeRowsReceived = onChangeRowsReceived;
            this.onCheckpointDone = onCheckpointDone;
            this.onCompact = onCompact;
            this.onCommitVersion = onCommitVersion;
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
        {
            return new MockDataSink(writeRelation, dataflowBlockOptions, onDataUpdate, egressCrashOnCheckpointCount, onWatemrark, checkpointsBeforeCrash, deleteFailCount, onChangeRowsReceived, onCheckpointDone, onCompact, onCommitVersion);
        }

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
        {
            return new TableLineageMetadata("mock", writeRelation.NamedObject.DotSeperated, default);
        }
    }
}
