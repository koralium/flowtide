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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using Keys = FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>;
using Values = FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // An internal page has the type its serializer names
    public class InternalPageTypeTests
    {
        // Its own format: a marker byte before the keys
        private sealed class OwnFormatSerializer : IBPlusTreeKeySerializer<long, Keys>, IBPlusTreeInternalKeySerializer<long, Keys>
        {
            private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);

            public byte InternalPageType { get; set; } = 4;

            public List<byte> ReadTypes { get; } = new List<byte>();

            public Keys CreateEmpty() => _inner.CreateEmpty();

            public Keys CreateEmptyInternal() => _inner.CreateEmpty();

            public Keys Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

            public void Serialize(in IBufferWriter<byte> writer, in Keys values) => _inner.Serialize(in writer, in values);

            public Keys DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
            {
                ReadTypes.Add(pageType);
                if (pageType == 4)
                {
                    Assert.True(reader.TryRead(out byte marker));
                    Assert.Equal(0x5A, marker);
                }
                return _inner.Deserialize(ref reader);
            }

            public void SerializeInternal(in IBufferWriter<byte> writer, in Keys values, byte pageType)
            {
                if (pageType == 4)
                {
                    writer.GetSpan(1)[0] = 0x5A;
                    writer.Advance(1);
                }
                _inner.Serialize(in writer, in values);
            }

            public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<long, Keys>? comparer)
            {
            }

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        private static BPlusTreeSerializer<long, long, Keys, Values> Pages(IBPlusTreeKeySerializer<long, Keys> keys)
        {
            return new BPlusTreeSerializer<long, long, Keys, Values>(keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
        }

        // Three separators over four children
        private static InternalNode<long, long, Keys> Page()
        {
            var page = new InternalNode<long, long, Keys>(77, new Keys(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
            for (long i = 0; i < 3; i++)
            {
                page.keys.Add(i * 10);
                page.children.Add(100 + i);
            }
            page.children.Add(103);
            return page;
        }

        private static byte[] Write(BPlusTreeSerializer<long, long, Keys, Values> pages, InternalNode<long, long, Keys> page)
        {
            var writer = new ArrayBufferWriter<byte>();
            IBPlusTreeNode node = page;
            pages.Serialize(writer, in node);
            return writer.WrittenSpan.ToArray();
        }

        private static InternalNode<long, long, Keys> Read(BPlusTreeSerializer<long, long, Keys, Values> pages, byte[] bytes)
        {
            return Assert.IsType<InternalNode<long, long, Keys>>(pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length));
        }

        [Fact]
        public void APageInItsSerializersOwnFormatIsOfTypeFour()
        {
            var keys = new OwnFormatSerializer();
            var pages = Pages(keys);
            using var page = Page();
            var bytes = Write(pages, page);
            Assert.Equal(4, bytes[0]);

            using var read = Read(pages, bytes);
            Assert.Equal(new byte[] { 4 }, keys.ReadTypes);
            Assert.Equal(77, read.Id);
            Assert.Equal(3, read.keys.Count);
            Assert.Equal(20, read.keys.Get(2));
            Assert.Equal(4, read.children.Count);
            Assert.Equal(103, read.children[3]);
        }

        [Fact]
        public void TheTypeFollowsWhatTheSerializerSaysForEachPage()
        {
            var keys = new OwnFormatSerializer() { InternalPageType = 3 };
            var pages = Pages(keys);
            using var page = Page();
            var plain = Write(pages, page);
            Assert.Equal(3, plain[0]);

            // Told a mode later: the next page follows
            keys.InternalPageType = 4;
            var own = Write(pages, page);
            Assert.Equal(4, own[0]);

            // Pages of both types are read, each as its type
            using var first = Read(pages, plain);
            using var second = Read(pages, own);
            Assert.Equal(new byte[] { 3, 4 }, keys.ReadTypes);
            Assert.Equal(3, first.keys.Count);
            Assert.Equal(3, second.keys.Count);
        }

        [Fact]
        public void ASerializerWithoutInternalOperationsWritesTypeThreeAndRefusesTypeFour()
        {
            var plain = Pages(new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance));
            using var page = Page();
            Assert.Equal(3, Write(plain, page)[0]);

            var own = Write(Pages(new OwnFormatSerializer()), page);
            Assert.Throws<InvalidOperationException>(() => plain.Deserialize(new ReadOnlySequence<byte>(own), own.Length));
        }

        [Fact]
        public void APageOfTypeFourMustEndWithItsChildren()
        {
            var pages = Pages(new OwnFormatSerializer());
            using var page = Page();
            var bytes = Write(pages, page);

            // A byte after the children
            var longer = bytes.Concat(new byte[] { 0 }).ToArray();
            Assert.Throws<InvalidOperationException>(() => pages.Deserialize(new ReadOnlySequence<byte>(longer), longer.Length));
            // A child missing
            var shorter = bytes.AsSpan(0, bytes.Length - 8).ToArray();
            Assert.Throws<InvalidOperationException>(() => pages.Deserialize(new ReadOnlySequence<byte>(shorter), shorter.Length));
            // One child fewer than the separators need
            var fewer = bytes.AsSpan(0, bytes.Length - 8).ToArray();
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(fewer.AsSpan(fewer.Length - 24 - 4), 24);
            Assert.Throws<InvalidOperationException>(() => pages.Deserialize(new ReadOnlySequence<byte>(fewer), fewer.Length));
        }

        [Fact]
        public void DeserializeValidatesInputExtentAgainstLength()
        {
            var pages = Pages(new OwnFormatSerializer());
            using var page = Page();
            var bytes = Write(pages, page);

            // Oversized buffer with exact length must slice to length and succeed
            var padded = bytes.Concat(new byte[] { 0xAA, 0xBB, 0xCC, 0xDD }).ToArray();
            using (var read = Assert.IsType<InternalNode<long, long, Keys>>(pages.Deserialize(new ReadOnlySequence<byte>(padded), bytes.Length)))
            {
                Assert.Equal(3, read.keys.Count);
            }

            // Invalid length arguments must be refused
            Assert.ThrowsAny<Exception>(() => pages.Deserialize(new ReadOnlySequence<byte>(bytes), -1));
            Assert.ThrowsAny<Exception>(() => pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length + 1));
        }

        [Fact]
        public void AModeToldLaterGivesAHeaderThatMatchesTheKeys()
        {
            var keys = new OwnFormatSerializer() { InternalPageType = 3 };
            var pages = Pages(keys);
            // Told a mode after the page serializer was made
            keys.InternalPageType = 4;

            using var page = Page();
            var bytes = Write(pages, page);

            // The header written matches the keys after it
            using var read = Read(pages, bytes);
            Assert.Equal(3, read.keys.Count);
        }
    }
}
