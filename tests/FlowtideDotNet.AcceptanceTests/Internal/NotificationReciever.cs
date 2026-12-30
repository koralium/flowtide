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

using FlowtideDotNet.Base.Engine;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    internal class NotificationReciever : ICheckpointListener, IStreamStateChangeListener, IFailureListener
    {
        private readonly Action onCheckpointComplete;
        internal Exception? _exception;
        internal bool _error;
        internal int _failureNotifications;
        internal Func<Exception, bool>? ExpectedFailure;

        public NotificationReciever(Action onCheckpointComplete)
        {
            this.onCheckpointComplete = onCheckpointComplete;
        }

        public void OnCheckpointComplete(StreamCheckpointNotification notification)
        {
            onCheckpointComplete();
        }

        private bool IsCrashException(Exception? exception)
        {
            if (exception == null)
            {
                return false;
            }
            if (exception is CrashException)
            {
                return true;
            }
            if (exception is AggregateException aggregate)
            {
                return aggregate.InnerExceptions.Any(IsCrashException);
            }
            return false;
        }

        public void OnFailure(StreamFailureNotification notification)
        {
            var expected = notification.Exception != null && ExpectedFailure?.Invoke(notification.Exception) == true;
            if (!expected && !IsCrashException(notification.Exception))
            {
                // Set before the count; a null failure keeps the last exception
                if (notification.Exception != null)
                {
                    Volatile.Write(ref _exception, notification.Exception);
                }
                Volatile.Write(ref _error, true);
            }
            // Counted for every failure, including intentional CrashExceptions, so a wait
            // for a crash can latch on this notification instead of polling the transient
            // failure state, which recovery erases within RecoveryRestartDelay. See
            // FlowtideTestStream.Crash.
            Interlocked.Increment(ref _failureNotifications);
        }

        // Times the stream has reached running, and the failures there had been when it last did
        internal int _runningNotifications;
        internal int _failuresAtRunning;
        internal Action? BetweenRunningUpdatesForTests;

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.Running)
            {
                // The run is counted first: in between, what the run before published is of another run and the stream has not recovered
                Interlocked.Increment(ref _runningNotifications);
                BetweenRunningUpdatesForTests?.Invoke();
                Volatile.Write(ref _failuresAtRunning, Volatile.Read(ref _failureNotifications));
            }
        }
    }
}
