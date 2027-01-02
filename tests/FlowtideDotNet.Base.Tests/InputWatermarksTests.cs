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

using FlowtideDotNet.Base.Vertices;
using System.Buffers;
using System.Text.Json;

namespace FlowtideDotNet.Base.Tests
{
    public class InputWatermarksTests
    {
        private static bool[] NoRows => new bool[2];

        private sealed class CustomValue(int typeId, byte value) : AbstractWatermarkValue<CustomValue>
        {
            public byte Value { get; } = value;
            public override int TypeId => typeId;
            public override int Compare(CustomValue? other) => other is null ? 1 : Value.CompareTo(other.Value);
        }

        private sealed class CustomSerializer(int typeId) : IWatermarkSerializer
        {
            public void Serialize(AbstractWatermarkValue value, IBufferWriter<byte> writer)
            {
                writer.GetSpan(1)[0] = ((CustomValue)value).Value;
                writer.Advance(1);
            }

            public AbstractWatermarkValue Deserialize(ref SequenceReader<byte> reader)
            {
                Assert.True(reader.TryRead(out var value));
                return new CustomValue(typeId, value);
            }
        }

        private static Watermark Users(long value, long batchId = 0) => new Watermark("users", new LongWatermarkValue(value) { BatchID = batchId });

        private static async Task<InputWatermarks> Start(ObjectStateClientStub client, params string[] names)
        {
            var watermarks = new InputWatermarks(2);
            watermarks.Restore(await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName), NoRows);
            watermarks.SetNames([new HashSet<string>(names), new HashSet<string>(names)]);
            return watermarks;
        }

        private static async Task<InputWatermarks> Restart(ObjectStateClientStub client, InputWatermarks watermarks, params string[] names)
        {
            await watermarks.PrepareSave(NoRows, NoRows)!.Commit();
            return await Start(client, names);
        }

        private static async Task SaveCustomValue(ObjectStateClientStub client, int typeId, byte value)
        {
            Dictionary<string, SentWatermarks.SentValue> Values() => new() { ["users"] = new SentWatermarks.SentValue { TypeId = typeId, Value = [value] } };
            var state = await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName);
            state.Value = new InputWatermarks.SavedState { Inputs = [Values(), Values()], Forwarded = Values(), AddedBatchIds = [[], []] };
        }

        /// <summary>
        /// A load without rows sends no watermark, a table that is empty has no value on any input.
        /// </summary>
        [Fact]
        public async Task TableWithoutAnyValueDoesNotHoldBackTheFirstWatermarkAfterARestart()
        {
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users", "empty");
            watermarks.Update(0, Users(1));
            watermarks.Update(1, Users(1));
            Assert.NotNull(watermarks.Take());

            watermarks = await Restart(client, watermarks, "users", "empty");
            watermarks.Update(0, Users(1));
            Assert.Equal(LongWatermarkValue.Create(1), watermarks.Take()!.Watermarks["users"]);
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        public async Task ReadThatSplitTheRowsInMoreBatchesCanBeFirstOrLast(int first)
        {
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users");
            // The first input has one batch, the other one has three
            foreach (var input in new[] { first, 1 - first })
            {
                for (int batch = 0; batch <= input * 2; batch++)
                {
                    watermarks.Update(input, Users(1, batch));
                }
            }
            Assert.Equal(0, watermarks.Take()!.Watermarks["users"].BatchID);

            Assert.True(watermarks.TryAlignBatchIds());
            Assert.Equal(2, watermarks.Take()!.Watermarks["users"].BatchID);
            Assert.False(watermarks.TryAlignBatchIds());

            // The next batch of the input that was lifted waits for the other one
            watermarks.Update(0, Users(1, 1));
            Assert.Null(watermarks.Take());
            watermarks.Update(1, Users(1, 3));
            Assert.Equal(3, watermarks.Take()!.Watermarks["users"].BatchID);
        }

        /// <summary>
        /// The input sent its watermark when another one was not done with its initial data, and does not send it again.
        /// </summary>
        [Fact]
        public async Task WatermarkThatWasNotSentOnBeforeTheCheckpointIsSentOnAfterTheRestart()
        {
            var client = new ObjectStateClientStub();
            var watermarks = new InputWatermarks(2);
            watermarks.Restore(await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName), NoRows);
            watermarks.SetNames([new HashSet<string> { "s0" }, new HashSet<string> { "s1" }]);
            watermarks.Update(0, new Watermark("s0", LongWatermarkValue.Create(10)));
            await watermarks.PrepareSave(NoRows, NoRows)!.Commit();

            watermarks = new InputWatermarks(2);
            watermarks.Restore(await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName), NoRows);
            watermarks.SetNames([new HashSet<string> { "s0" }, new HashSet<string> { "s1" }]);
            Assert.Equal(LongWatermarkValue.Create(10), watermarks.Take()!.Watermarks["s0"]);
            Assert.Null(watermarks.Take());
        }

        /// <summary>
        /// A full load sends no watermark when its filter passes no rows, the other read of the table is then the only one with a value.
        /// </summary>
        [Fact]
        public async Task WatermarkOfTheOnlyReadWithRowsIsSentOnAfterTheRestart()
        {
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users");
            watermarks.Update(0, Users(10));

            watermarks = await Restart(client, watermarks, "users");
            Assert.Null(watermarks.Take()!.Watermarks["users"]);
            Assert.Null(watermarks.Take());
        }

        /// <summary>
        /// A join before this one sends a watermark without a value when only one of its reads has rows, nothing of it is in the saved inputs.
        /// Without the restart it is sent on at the initial data, the restart must not change that.
        /// </summary>
        [Fact]
        public async Task WatermarkWithoutAValueThatWasNotSentOnBeforeTheCheckpointIsSentOnAfterTheRestart()
        {
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users");
            watermarks.Update(0, new Watermark("users", null!));

            watermarks = await Restart(client, watermarks, "users");
            Assert.NotNull(watermarks.Take());
            Assert.Null(watermarks.Take());
        }

        [Fact]
        public async Task SerializerThatIsRegisteredAfterTheNamesAreSetIsUsed()
        {
            const int TypeId = 20901;
            var client = new ObjectStateClientStub();
            await SaveCustomValue(client, TypeId, 1);

            // Not lost in a checkpoint before the source has registered it
            var watermarks = await Restart(client, await Start(client, "users"), "users");
            Assert.Null(watermarks.Take());
            WatermarkSerializeFactory.RegisterWatermarkType(TypeId, new CustomSerializer(TypeId));

            // The other input is behind, its saved value is what was sent on
            watermarks.Update(0, new Watermark("users", new CustomValue(TypeId, 2)));
            Assert.Equal(new CustomValue(TypeId, 1), watermarks.Current!.Watermarks["users"]);
            Assert.Null(watermarks.Take());
            watermarks.Update(1, new Watermark("users", new CustomValue(TypeId, 2)));
            Assert.Equal(new CustomValue(TypeId, 2), watermarks.Take()!.Watermarks["users"]);
        }

        /// <summary>
        /// The input with the value that can not be read can be ahead, its rows must not be released alone.
        /// </summary>
        [Fact]
        public async Task SavedValueThatCanNotBeReadDoesNotCountAsTheSame()
        {
            const int TypeId = 20903;
            static SentWatermarks.SentValue Custom(byte value) => new() { TypeId = TypeId, Value = [value] };
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users", "orders");
            watermarks.Update(0, new Watermark("orders", LongWatermarkValue.Create(5)));
            watermarks.Update(1, new Watermark("orders", LongWatermarkValue.Create(5)));
            Assert.NotNull(watermarks.Take());
            var saved = watermarks.PrepareSave(NoRows, NoRows)!;
            saved.Value!.Inputs[0]["users"] = Custom(12);
            saved.Value.Inputs[1]["users"] = Custom(10);
            saved.Value.Forwarded!["users"] = Custom(10);
            await saved.Commit();

            watermarks = await Start(client, "users", "orders");
            watermarks.Update(0, new Watermark("orders", LongWatermarkValue.Create(5)));
            Assert.Null(watermarks.Take());
            Assert.False(watermarks.TryAlignBatchIds());
        }

        /// <summary>
        /// A source that registers its serializer when it starts to send has sent nothing since the restart, both inputs have the same saved value.
        /// That must not hold back the batch numbers of another table, as it did not before the restart.
        /// </summary>
        [Fact]
        public async Task SavedValuesThatCanNotBeReadButAreTheSameDoNotHoldBackTheAlignment()
        {
            // Never registered
            const int TypeId = 20906;
            static SentWatermarks.SentValue Custom(byte value) => new() { TypeId = TypeId, Value = [value] };
            var client = new ObjectStateClientStub();
            var watermarks = await Start(client, "users", "orders");
            watermarks.Update(0, new Watermark("orders", LongWatermarkValue.Create(5)));
            watermarks.Update(1, new Watermark("orders", LongWatermarkValue.Create(5)));
            Assert.NotNull(watermarks.Take());
            var saved = watermarks.PrepareSave(NoRows, NoRows)!;
            saved.Value!.Inputs[0]["users"] = Custom(10);
            saved.Value.Inputs[1]["users"] = Custom(10);
            saved.Value.Forwarded!["users"] = Custom(10);
            await saved.Commit();

            watermarks = await Start(client, "users", "orders");
            watermarks.Update(0, new Watermark("orders", LongWatermarkValue.Create(6)));
            watermarks.Update(1, new Watermark("orders", LongWatermarkValue.Create(6)));
            Assert.NotNull(watermarks.Take());
            // The second read split the rows of 6 in two batches
            watermarks.Update(1, new Watermark("orders", new LongWatermarkValue(6) { BatchID = 1 }));
            Assert.Null(watermarks.Take());

            Assert.True(watermarks.TryAlignBatchIds());
            Assert.Equal(1, watermarks.Take()!.Watermarks["orders"].BatchID);
        }

        /// <summary>
        /// The saved value is older than the one that has been sent on since, also if it can be read later.
        /// </summary>
        [Fact]
        public async Task SavedValueThatIsReadLateDoesNotReplaceTheOneSentOnSince()
        {
            const int TypeId = 20904;
            var client = new ObjectStateClientStub();
            await SaveCustomValue(client, TypeId, 10);
            var watermarks = await Start(client, "users");
            watermarks.Update(0, Users(1));
            watermarks.Update(1, Users(1));
            Assert.Equal(LongWatermarkValue.Create(1), watermarks.Take()!.Watermarks["users"]);

            WatermarkSerializeFactory.RegisterWatermarkType(TypeId, new CustomSerializer(TypeId));
            Assert.Null(watermarks.Take());
            Assert.Equal(LongWatermarkValue.Create(1).TypeId, watermarks.PrepareSave(NoRows, NoRows)!.Value!.Forwarded!["users"].TypeId);
        }

        /// <summary>
        /// A value of a name that no input sends any more is not kept.
        /// </summary>
        [Fact]
        public async Task SavedValueOfANameThatIsNotUsedIsDropped()
        {
            var client = new ObjectStateClientStub();
            await SaveCustomValue(client, 20905, 1);

            var saved = (await Start(client, "orders")).PrepareSave(NoRows, NoRows)!.Value!;
            Assert.All(saved.Inputs, Assert.Empty);
            Assert.Empty(saved.Forwarded!);
        }

        /// <summary>
        /// A new version of a connector can have another type of watermark, the values can not be compared.
        /// </summary>
        [Fact]
        public async Task SourceThatChangedItsTypeWaitsForAllInputs()
        {
            const int TypeId = 20902;
            WatermarkSerializeFactory.RegisterWatermarkType(TypeId, new CustomSerializer(TypeId));
            var client = new ObjectStateClientStub();
            await SaveCustomValue(client, TypeId, 1);
            var watermarks = await Start(client, "users");

            watermarks.Update(0, Users(5));
            Assert.Null(watermarks.Take());
            Assert.False(watermarks.TryAlignBatchIds());
            watermarks = await Restart(client, watermarks, "users");
            watermarks.Update(1, Users(5));
            Assert.Equal(LongWatermarkValue.Create(5), watermarks.Take()!.Watermarks["users"]);
        }

        [Theory]
        [InlineData("[]")]
        [InlineData("[null, {}]")]
        [InlineData("null")]
        public async Task StateOfAnotherShapeIsNotUsed(string addedBatchIds)
        {
            var client = new ObjectStateClientStub();
            var state = await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName);
            state.Value = new InputWatermarks.SavedState { Inputs = [[], []], AddedBatchIds = JsonSerializer.Deserialize<List<Dictionary<string, long>>>(addedBatchIds)! };

            var watermarks = await Start(client, "users");
            watermarks.Update(0, Users(1));
            watermarks.Update(1, Users(1));
            Assert.Equal(LongWatermarkValue.Create(1), watermarks.Take()!.Watermarks["users"]);
        }

        [Fact]
        public void NothingIsSavedBeforeTheStateIsKnown()
        {
            Assert.Null(new InputWatermarks(2).PrepareSave(NoRows, NoRows));
        }
    }
}
