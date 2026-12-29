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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential;

public class DifferentialUnionSharedPlaceTests
{
    private static Plan SharedPlaceWithChangedColumns()
    {
        var place = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Read("a", false), Right = Read("c", false), Type = JoinType.Left,
                LeftKeys = [Field(1)], RightKeys = [Field(4)]
            }
        };
        var changed = new ProjectRelation()
        {
            Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 8 },
            Expressions =
            [
                new ScalarFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add,
                    Arguments = [Field(0), new NumericLiteral() { Value = 1000 }]
                },
                new NullLiteral(), new StringLiteral() { Value = "replacement" }
            ],
            Emit = [8, 1, 9, 10, 4, 5, 6, 7]
        };
        var helper = new ProjectRelation()
        {
            Input = Read("h", false), Expressions = [new NullLiteral()],
            Emit = [0, 1, 4, 4, 4, 4, 4, 4]
        };
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 8 }, changed, helper]
        };
        var plan = Write(union, 8);
        plan.Relations.Insert(0, place);
        return plan;
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto, false)]
    [InlineData(LateMaterializationMode.Auto, true)]
    [InlineData(LateMaterializationMode.ForceOn, false)]
    [InlineData(LateMaterializationMode.ForceOn, true)]
    public async Task SharedPlaceKeepsOtherColumnsWhenOneBranchReplacesValues(LateMaterializationMode mode, bool sinkFetches)
    {
        await using var pair = DifferentialPair.Planned(
            SharedPlaceWithChangedColumns,
            () =>
            [
                Table("a", Row(1, 10, "a1", "an1"), Row(2, 20, "a2", "an2"), Row(3, 99, "a3", null)),
                Table("c", Row(10, 1, "c10", "cn10"), Row(20, 2, "c20", null)),
                Table("h", Row(101, 10, "helper", "discarded"))
            ],
            destination: sinkFetches ? () => new DifferentialDestination() : null,
            mode: mode);
        await pair.StartAsync();
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        if (!sinkFetches)
        {
            Assert.Empty(pair.Plain.Negative());
            Assert.Empty(pair.Hosted.Negative());
        }
        Assert.NotEmpty(pair.Hosted.Result());
        // Under the own-stores switch this place stores nothing
        if (!FlowtideDotNet.Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
        {
            Assert.True(Count(pair.Hosted, "Store data columns") >= 1);
        }

        pair.Change(tables =>
        {
            tables["a"].Upsert(Row(1, 20, "a1b", "an1b"));
            tables["a"].Delete(2);
            tables["c"].Upsert(Row(20, 2, "c20b", "cn20b"));
        });
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        if (!sinkFetches)
        {
            Assert.Empty(pair.Plain.Negative());
            Assert.Empty(pair.Hosted.Negative());
        }

        await pair.RestartAsync();
        pair.Change(tables => tables["c"].Delete(20));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        if (!sinkFetches)
        {
            Assert.Empty(pair.Plain.Negative());
            Assert.Empty(pair.Hosted.Negative());
        }
    }
}
