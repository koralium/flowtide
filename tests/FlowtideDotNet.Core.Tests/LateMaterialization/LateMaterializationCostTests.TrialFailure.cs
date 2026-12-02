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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using System.Diagnostics.CodeAnalysis;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Throws once, at a chosen lookup of a function
    private sealed class FunctionsThatThrowOnce : FunctionsRegister, IFunctionsRegister
    {
        public int Calls { get; private set; }
        public int ThrowAt { get; set; } = -1;

        public new bool TryGetColumnScalarFunction(string urn, string name, [NotNullWhen(true)] out ColumnFunctionDefinition? functionDefinition)
        {
            if (++Calls == ThrowAt)
            {
                throw new InvalidOperationException("thrown in a try");
            }
            return base.TryGetColumnScalarFunction(urn, name, out functionDefinition);
        }
    }

    // A chain of joins under a filter that calls a function
    private static Plan FilteredChain()
    {
        var chain = (WriteRelation)LongChain(12).Relations[0];
        var filter = new FilterRelation() { Input = chain.Input, Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new NumericLiteral() { Value = 0 }) };
        return Write(filter, filter.OutputLength);
    }

    [Fact]
    public void ATryThatThrowsIsNotTakenAndLeavesThePlanAsItWas()
    {
        var plan = FilteredChain();
        var (plain, connectors, _) = Analyze(plan, sinkKeys: [0]);
        var counting = new FunctionsThatThrowOnce();
        BuiltinFunctions.RegisterFunctions(counting);
        LateMaterializationPass.Analyze(plan, connectors, counting, 1);
        int once = counting.Calls;
        Assert.True(once > 0);

        // The first try's first analysis throws
        var throwing = new FunctionsThatThrowOnce() { ThrowAt = once + 1 };
        BuiltinFunctions.RegisterFunctions(throwing);
        string before = SubstraitSerializer.SerializeToJson(plan);
        var walk = RowStorePlaces.Walk(plan.Relations);
        var report = LateMaterializationPass.Decide(plan, connectors, throwing, 1);

        Assert.True(throwing.Calls > once + 1);
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
        Assert.True(walk.SequenceEqual(RowStorePlaces.Walk(plan.Relations), ReferenceEqualityComparer.Instance));
        // The sources the plain plan admitted are not lost
        Assert.True(report.Admitted >= plain.Admitted, report.ToString());
        Assert.Empty(report.Skipped);
    }
}
