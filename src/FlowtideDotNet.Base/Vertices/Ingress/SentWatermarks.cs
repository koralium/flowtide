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

using System.Buffers;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>
    /// The watermarks a source has sent, as saved in a checkpoint.
    /// </summary>
    internal sealed class SentWatermarks
    {
        internal sealed class SentValue
        {
            public int TypeId { get; set; }

            public long BatchId { get; set; }

            public byte[] Value { get; set; } = [];

            /// <summary>
            /// Returns null when the type has no serializer.
            /// </summary>
            public AbstractWatermarkValue? Read()
            {
                if (!WatermarkSerializeFactory.TryGetWatermarkSerializer(TypeId, out var serializer))
                {
                    return null;
                }
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(Value));
                var value = serializer.Deserialize(ref reader);
                value.BatchID = BatchId;
                return value;
            }

            public bool IsSame(SentValue? other)
            {
                return other is not null && other.TypeId == TypeId && other.BatchId == BatchId && other.Value.AsSpan().SequenceEqual(Value);
            }
        }

        /// <summary>
        /// Whether a batch was sent after the last watermark.
        /// </summary>
        public bool BatchAfterWatermark { get; set; }

        public Dictionary<string, SentValue> Values { get; set; } = [];

        /// <summary>
        /// A type without a serializer is left out, its numbering starts over after a restart.
        /// </summary>
        public static SentWatermarks Create(IReadOnlyDictionary<string, SentValue> savedValues, IReadOnlyDictionary<string, AbstractWatermarkValue> sentValues, bool batchAfterWatermark)
        {
            var sentWatermarks = new SentWatermarks { BatchAfterWatermark = batchAfterWatermark, Values = new Dictionary<string, SentValue>(savedValues) };
            var writer = new ArrayBufferWriter<byte>();
            foreach (var kv in sentValues)
            {
                if (kv.Value is not null && WatermarkSerializeFactory.TryGetWatermarkSerializer(kv.Value.TypeId, out var serializer))
                {
                    writer.Clear();
                    serializer.Serialize(kv.Value, writer);
                    sentWatermarks.Values[kv.Key] = new SentValue { TypeId = kv.Value.TypeId, BatchId = kv.Value.BatchID, Value = writer.WrittenSpan.ToArray() };
                }
            }
            return sentWatermarks;
        }
    }
}
