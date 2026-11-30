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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionReferenceEmitTests
{
    private static ProjectRelation Helper()
    {
        return new ProjectRelation()
        {
            Input = Read("h", false),
            Expressions = [new NullLiteral(), new StringLiteral() { Value = "non-null" }],
            Emit = [0, 4, 5, 4]
        };
    }

    private static ReferenceRelation HelperReference()
    {
        return new ReferenceRelation()
        {
            RelationId = 0,
            ReferenceOutputLength = 4,
            Emit = [0, 1, 1, 3]
        };
    }

    [Fact]
    public void AnIgnoredReferenceEmitCannotProveAValueIsNull()
    {
        Assert.False(NullColumns.IsNull(HelperReference(), 2, [Helper()]));
    }

    [Fact]
    public async Task AnIgnoredReferenceEmitCannotReplaceUnionValuesWithNulls()
    {
        Plan Query()
        {
            var plan = Write(new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs = [Read("t", false), HelperReference()]
            }, 4);
            plan.Relations.Insert(0, Helper());
            return plan;
        }

        await using var pair = DifferentialPair.Planned(Query,
            () => [Table("t", Row(1, 5, "a", "x")), Table("h", Row(101, 7, "unused", "unused"))],
            destination: () => new DifferentialDestination());
        await pair.StartAsync();
        await pair.SettleBoth();
        Assert.Equal(new[] { "101|null|non-null|null", "1|5|a|x" }, pair.Plain.Result());
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
    }

    [Fact]
    public void AnIgnoredReferenceEmitCannotHideAValueFromUnionValidation()
    {
        var helper = Helper();
        helper.Emit = [0, 4, 5];
        var reference = HelperReference();
        reference.ReferenceOutputLength = 3;
        reference.Emit = [0, 1, 1];
        var plan = Write(new FetchRequiredColumnsRelation()
        {
            Input = new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs = [Read("t", true), reference]
            },
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4);
        plan.Relations.Insert(0, helper);

        Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations));
    }
}
