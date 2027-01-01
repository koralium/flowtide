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

using DataflowStream.dataflow.Internal;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Utils
{
    /// <summary>
    /// Coordinates completion and fault propagation across multiple independent vertex inputs:
    /// completes the downstream block only after all inputs finish, and faults it immediately
    /// when any input faults.
    /// </summary>
    internal sealed class MultiInputCompletionCoordinator
    {
        private readonly IDataflowBlock _downstreamBlock;
        private readonly BoundedOutputSource? _output;
        private readonly Action<Exception>? _onInputFault;
        private readonly Action _onAllCompleted;
        private int _remaining;
        private int _faulted;

        public MultiInputCompletionCoordinator(
            int inputCount,
            IDataflowBlock downstreamBlock,
            BoundedOutputSource? output,
            Action<Exception>? onInputFault,
            Action onAllCompleted)
        {
            _remaining = inputCount;
            _downstreamBlock = downstreamBlock;
            _output = output;
            _onInputFault = onInputFault;
            _onAllCompleted = onAllCompleted;
        }

        public void Attach(Task inputCompletion)
        {
            inputCompletion.ContinueWith(
                static (completed, state) => ((MultiInputCompletionCoordinator)state!).OnInputCompleted(completed),
                this,
                CancellationToken.None,
                Common.GetContinuationOptions(),
                TaskScheduler.Default);
        }

        public void SignalFault(Exception exception)
        {
            ArgumentNullException.ThrowIfNull(exception);
            if (Interlocked.Exchange(ref _faulted, 1) == 0)
            {
                var unwrapped = VertexOutput.UnwrapSingle(exception);
                VertexOutput.FaultVertex(_downstreamBlock, _output, unwrapped);
                _onInputFault?.Invoke(unwrapped);
            }
        }

        private void OnInputCompleted(Task completed)
        {
            if (completed.IsFaulted)
            {
                SignalFault(completed.Exception!);
                return;
            }
            if (Interlocked.Decrement(ref _remaining) == 0 && Volatile.Read(ref _faulted) == 0)
            {
                _onAllCompleted();
            }
        }
    }
}
