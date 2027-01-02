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

using FlowtideDotNet.Storage.StateManager;
using System.Collections.Immutable;
using System.Diagnostics;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>
    /// The last watermark of each input of a vertex, and the lowest of them, which is the one it sends on.
    /// </summary>
    internal sealed class InputWatermarks
    {
        public const string StateName = "input_watermarks";

        /// <summary>
        /// The state in a checkpoint. An input that has nothing new after a restart does not send its watermark again.
        /// </summary>
        internal sealed class SavedState
        {
            public List<Dictionary<string, SentWatermarks.SentValue>> Inputs { get; set; } = [];

            /// <summary>
            /// Whether any watermark has come in, it can be one without a value.
            /// </summary>
            public bool HasReceived { get; set; }

            /// <summary>
            /// Null when no watermark has been sent on.
            /// </summary>
            public Dictionary<string, SentWatermarks.SentValue>? Forwarded { get; set; }

            /// <summary>
            /// What is added to the batch ids of each input.
            /// </summary>
            public List<Dictionary<string, long>> AddedBatchIds { get; set; } = [];

            /// <summary>
            /// Whether each input has sent rows after its last watermark. Null in a checkpoint from before this was saved.
            /// </summary>
            public List<bool>? HasRowsWithoutWatermark { get; set; }
        }

        // With the added batch ids
        private readonly IImmutableDictionary<string, AbstractWatermarkValue>[] _inputs;
        // An input that split the same rows in fewer batches than another is lifted to its number, until the value changes
        private readonly ImmutableDictionary<string, long>[] _addedBatchIds;
        private IReadOnlySet<string>[]? _inputNames;
        private IObjectState<SavedState>? _state;
        // What the checkpoint had and that is not read yet, a source can register the serializer of its type as late as when it starts to send
        private SavedState? _unread;
        private IImmutableDictionary<string, AbstractWatermarkValue>? _forwarded;
        private bool _forwardedInThisRun;
        private bool _hasReceived;
        // The last watermark that came in after the one that was sent on
        private Watermark? _received;

        public InputWatermarks(int inputCount)
        {
            _inputs = new IImmutableDictionary<string, AbstractWatermarkValue>[inputCount];
            _addedBatchIds = new ImmutableDictionary<string, long>[inputCount];
            Reset();
        }

        /// <summary>
        /// The lowest watermark of the inputs, null before the names are known.
        /// </summary>
        public Watermark? Current { get; private set; }

        /// <summary>
        /// Forgets everything from a run that ended, <see cref="Restore"/> gives back what its checkpoint had.
        /// </summary>
        public void Reset()
        {
            Array.Fill(_inputs, ImmutableDictionary<string, AbstractWatermarkValue>.Empty);
            Array.Fill(_addedBatchIds, ImmutableDictionary<string, long>.Empty);
            _state = null;
            _unread = null;
            _forwarded = null;
            _forwardedInThisRun = false;
            _hasReceived = false;
            _received = null;
            _inputNames = null;
            Current = null;
        }

        /// <summary>
        /// Gives back what the checkpoint had. An input that had rows without a watermark is marked in <paramref name="sentRows"/>.
        /// </summary>
        public void Restore(IObjectState<SavedState> state, bool[] sentRows)
        {
            _state = state;
            if (state.Value is { } saved && HasValuePerInput(saved.Inputs) && HasValuePerInput(saved.AddedBatchIds))
            {
                _hasReceived = saved.HasReceived;
                // A copy, what has been read is removed from it
                _unread = new SavedState
                {
                    Inputs = saved.Inputs.ConvertAll(x => new Dictionary<string, SentWatermarks.SentValue>(x)),
                    Forwarded = saved.Forwarded != null ? new Dictionary<string, SentWatermarks.SentValue>(saved.Forwarded) : null
                };
                for (int i = 0; i < _addedBatchIds.Length; i++)
                {
                    _addedBatchIds[i] = saved.AddedBatchIds[i].ToImmutableDictionary();
                }
                if (saved.HasRowsWithoutWatermark?.Count == sentRows.Length)
                {
                    saved.HasRowsWithoutWatermark.CopyTo(sentRows);
                }
            }
        }

        private bool HasValuePerInput<T>(List<T>? values) where T : class
        {
            return values is not null && values.Count == _inputs.Length && values.TrueForAll(x => x is not null);
        }

        /// <summary>
        /// Puts what is known now in the state, the caller commits it. Null when the vertex has not been initialized.
        /// </summary>
        public IObjectState<SavedState>? PrepareSave(bool[] sentRows, bool[] sentWatermark)
        {
            if (_state == null)
            {
                return null;
            }
            var state = new SavedState { HasReceived = _hasReceived, HasRowsWithoutWatermark = [] };
            for (int i = 0; i < _inputs.Length; i++)
            {
                state.HasRowsWithoutWatermark.Add(sentRows[i] && !sentWatermark[i]);
                state.Inputs.Add(SentWatermarks.Create(_unread?.Inputs[i] ?? [], _inputs[i], false).Values);
                state.AddedBatchIds.Add(new Dictionary<string, long>(_addedBatchIds[i]));
            }
            if (_forwarded != null || _unread?.Forwarded != null)
            {
                state.Forwarded = SentWatermarks.Create(_unread?.Forwarded ?? [], _forwarded ?? ImmutableDictionary<string, AbstractWatermarkValue>.Empty, false).Values;
            }
            _state.Value = state;
            return _state;
        }

        /// <summary>
        /// Sets the names each input sends, called when all sources have been initialized.
        /// </summary>
        public void SetNames(IReadOnlySet<string>[] inputNames)
        {
            _inputNames = inputNames;
            var names = inputNames.SelectMany(x => x).ToHashSet();
            var unknown = names.ToImmutableDictionary(x => x, x => (AbstractWatermarkValue)null!);
            Current = new Watermark(unknown, DateTimeOffset.UtcNow);
            if (_unread != null)
            {
                for (int i = 0; i < _inputs.Length; i++)
                {
                    RemoveUnused(_unread.Inputs[i], inputNames[i]);
                }
                if (_unread.Forwarded != null)
                {
                    RemoveUnused(_unread.Forwarded, names);
                    _forwarded = unknown;
                }
            }
            ReadSaved();
        }

        private static void RemoveUnused(Dictionary<string, SentWatermarks.SentValue> values, IReadOnlySet<string> names)
        {
            foreach (var name in values.Keys)
            {
                if (!names.Contains(name))
                {
                    values.Remove(name);
                }
            }
        }

        private void ReadSaved()
        {
            if (_unread == null || Current == null)
            {
                return;
            }
            bool found = false;
            for (int i = 0; i < _inputs.Length; i++)
            {
                found |= TryRead(_unread.Inputs[i], ref _inputs[i]);
            }
            if (_unread.Forwarded != null)
            {
                found |= TryRead(_unread.Forwarded, ref _forwarded!);
            }
            if (found)
            {
                var current = Current.Watermarks;
                foreach (var name in Current.Watermarks.Keys)
                {
                    if ((Lowest(name) ?? current[name] ?? _forwarded?.GetValueOrDefault(name)) is { } value)
                    {
                        current = current.SetItem(name, value);
                    }
                }
                Current = new Watermark(current, Current.StartTime, Current.SourceOperatorId);
            }
            if (_unread.Inputs.TrueForAll(x => x.Count == 0) && _unread.Forwarded is not { Count: > 0 })
            {
                _unread = null;
            }
        }

        private static bool TryRead(Dictionary<string, SentWatermarks.SentValue> unread, ref IImmutableDictionary<string, AbstractWatermarkValue> values)
        {
            bool found = false;
            foreach (var kv in unread)
            {
                if (kv.Value.Read() is { } value)
                {
                    unread.Remove(kv.Key);
                    values = values.SetItem(kv.Key, value);
                    found = true;
                }
            }
            return found;
        }

        /// <summary>
        /// Takes a watermark of an input into account.
        /// </summary>
        public void Update(int input, Watermark watermark)
        {
            Debug.Assert(Current != null, nameof(Current));

            ReadSaved();
            _received = watermark;
            _hasReceived = true;
            var current = Current.Watermarks;
            foreach (var kv in watermark.Watermarks)
            {
                if (kv.Value is null)
                {
                    continue;
                }
                var value = kv.Value;
                if (_addedBatchIds[input].TryGetValue(kv.Key, out var added))
                {
                    if (HasSameValue(GetValue(input, kv.Key), value))
                    {
                        value = value.WithBatchId(value.BatchID + added);
                    }
                    else
                    {
                        _addedBatchIds[input] = _addedBatchIds[input].Remove(kv.Key);
                    }
                }
                _inputs[input] = _inputs[input].SetItem(kv.Key, value);
                _unread?.Inputs[input].Remove(kv.Key);
                var lowest = IsDeclared(kv.Key) ? Lowest(kv.Key) : value;
                if (lowest is not null)
                {
                    current = current.SetItem(kv.Key, lowest);
                }
            }
            if (!ReferenceEquals(current, Current.Watermarks) || !_forwardedInThisRun)
            {
                Current = new Watermark(current, watermark.StartTime, watermark.SourceOperatorId);
            }
        }

        /// <summary>
        /// Returns the watermark to send on, or null if there is none. It counts as sent from here on.
        /// Called when all inputs that sent data have sent a watermark too.
        /// </summary>
        public Watermark? Take()
        {
            ReadSaved();
            if (!ShouldForward())
            {
                return null;
            }
            _forwarded = Current!.Watermarks;
            _forwardedInThisRun = true;
            _received = null;
            if (_unread?.Forwarded != null)
            {
                foreach (var kv in _forwarded)
                {
                    if (kv.Value is not null)
                    {
                        _unread.Forwarded.Remove(kv.Key);
                    }
                }
            }
            return Current;
        }

        private bool ShouldForward()
        {
            if (Current == null)
            {
                return false;
            }
            if (_forwarded == null)
            {
                // The very first one is sent on even if an input has not sent any. An input whose watermark was saved does not send it again
                return _hasReceived;
            }
            if (HasChanged(_forwarded))
            {
                return true;
            }
            // The first one after a restart is sent on even if it is the same, but not when an input is ahead: that would release its rows alone
            return _received != null && !_forwardedInThisRun && !IsAnyInputAhead();
        }

        /// <summary>
        /// Whether an input has sent a value that another input has not reached, it is sent on when that one does.
        /// </summary>
        public bool IsAnyInputAhead()
        {
            if (Current == null)
            {
                return false;
            }
            foreach (var kv in Current.Watermarks)
            {
                if (!HasSameValues(kv.Key, out var highest) || !Equals(highest, kv.Value))
                {
                    return true;
                }
            }
            return false;
        }

        private bool HasChanged(IImmutableDictionary<string, AbstractWatermarkValue> forwarded)
        {
            var current = Current!.Watermarks;
            if (ReferenceEquals(current, forwarded))
            {
                return false;
            }
            if (current.Count != forwarded.Count)
            {
                return true;
            }
            foreach (var kv in current)
            {
                if (!forwarded.TryGetValue(kv.Key, out var value) || !Equals(value, kv.Value))
                {
                    return true;
                }
            }
            return false;
        }

        /// <summary>
        /// Lifts all inputs to the highest batch id if they have reached the same values and differ only in that, returns false when there is nothing to release.
        /// </summary>
        /// <remarks>
        /// Separate reads of a table count their batches on their own, and split the same rows differently when they load at different times.
        /// The read with the lower count may never send another watermark, the last rows of the other one would then never be released.
        /// An input that has not loaded the value to its end, or whose rows are still held by an operator before this one, looks the same as one that is done.
        /// Rows can then go on without those of that input, and the result is corrected when they arrive.
        /// </remarks>
        public bool TryAlignBatchIds()
        {
            ReadSaved();
            if (Current == null || _forwarded == null || HasChanged(_forwarded))
            {
                return false;
            }
            var current = Current.Watermarks;
            foreach (var name in Current.Watermarks.Keys)
            {
                if (!HasSameValues(name, out var highest))
                {
                    // An input still has rows to send, its watermark releases them
                    return false;
                }
                if (highest is not null)
                {
                    current = current.SetItem(name, highest);
                }
            }
            if (ReferenceEquals(current, Current.Watermarks))
            {
                return false;
            }
            foreach (var kv in current)
            {
                for (int i = 0; i < _inputs.Length; i++)
                {
                    if (_inputNames![i].Contains(kv.Key) && GetValue(i, kv.Key) is { } value && value.BatchID < kv.Value.BatchID)
                    {
                        _addedBatchIds[i] = _addedBatchIds[i].SetItem(kv.Key, _addedBatchIds[i].GetValueOrDefault(kv.Key) + kv.Value.BatchID - value.BatchID);
                        _inputs[i] = _inputs[i].SetItem(kv.Key, kv.Value);
                    }
                }
            }
            var latest = _received ?? Current;
            Current = new Watermark(current, latest.StartTime, latest.SourceOperatorId);
            return true;
        }

        /// <summary>
        /// Whether all inputs that send a name have reached the same value of it. They have when none has sent any, or when only one sends it.
        /// A saved value that can not be read yet only counts as the same as an identical one, <paramref name="highest"/> is null then.
        /// </summary>
        private bool HasSameValues(string name, out AbstractWatermarkValue? highest)
        {
            highest = null;
            bool found = false;
            SentWatermarks.SentValue? firstUnread = null;
            for (int i = 0; i < _inputNames!.Length; i++)
            {
                if (!_inputNames[i].Contains(name))
                {
                    continue;
                }
                var value = GetValue(i, name);
                var unread = _unread?.Inputs[i].GetValueOrDefault(name);
                if (!found)
                {
                    highest = value;
                    firstUnread = unread;
                    found = true;
                }
                else if (firstUnread is not null || unread is not null)
                {
                    if (firstUnread?.IsSame(unread) != true)
                    {
                        return false;
                    }
                }
                else if (highest is null && value is null)
                {
                    continue;
                }
                else if (!HasSameValue(highest, value))
                {
                    return false;
                }
                else if (value!.BatchID > highest!.BatchID)
                {
                    highest = value;
                }
            }
            return true;
        }

        /// <summary>
        /// Null when an input that sends the name has no value, or one of another type: the source changed it, and the input has not sent any since.
        /// </summary>
        private AbstractWatermarkValue? Lowest(string name)
        {
            AbstractWatermarkValue? lowest = null;
            bool found = false;
            for (int i = 0; i < _inputNames!.Length; i++)
            {
                if (!_inputNames[i].Contains(name))
                {
                    continue;
                }
                var value = GetValue(i, name);
                if (value is null || (found && value.TypeId != lowest!.TypeId))
                {
                    return null;
                }
                lowest = found ? AbstractWatermarkValue.Min(lowest, value) : value;
                found = true;
            }
            return lowest;
        }

        private bool IsDeclared(string name)
        {
            foreach (var names in _inputNames!)
            {
                if (names.Contains(name))
                {
                    return true;
                }
            }
            return false;
        }

        private AbstractWatermarkValue? GetValue(int input, string name)
        {
            return _inputs[input].TryGetValue(name, out var value) ? value : null;
        }

        private static bool HasSameValue(AbstractWatermarkValue? a, AbstractWatermarkValue? b)
        {
            return a is not null && b is not null && a.TypeId == b.TypeId && a.Compare(b) == 0;
        }
    }
}
