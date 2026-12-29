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

using System.Diagnostics.CodeAnalysis;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private sealed class FunctionsThatFailWhileATrialIsInserted : FunctionsRegister, IFunctionsRegister
    {
        private readonly Plan _plan;
        private readonly bool _keyFailure;

        public FunctionsThatFailWhileATrialIsInserted(Plan plan, bool keyFailure)
        {
            _plan = plan;
            _keyFailure = keyFailure;
        }

        public int Failures { get; private set; }

        bool IFunctionsRegister.TryGetColumnScalarFunction(string urn, string name, [NotNullWhen(true)] out ColumnFunctionDefinition? functionDefinition)
        {
            if (RowStorePlaces.Any(_plan.Relations))
            {
                Failures++;
                var failure = new InvalidOperationException("Failure while a trial wrapper is attached.");
                throw _keyFailure ? new RowStoreKeyLookupException("Injected key failure.", failure) : failure;
            }
            return base.TryGetColumnScalarFunction(urn, name, out functionDefinition);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AThrowingTrialRestoresThePlanAndPreservesTheBaseline(bool keyFailure)
    {
        var plan = Chain();
        var write = Assert.IsType<WriteRelation>(Assert.Single(plan.Relations));
        write.Input = new FilterRelation()
        {
            Input = write.Input,
            Condition = Compare(FunctionsComparison.Equal, Field(0), Field(0))
        };
        var (baseline, connectors, _) = Analyze(plan, sinkKeys: [0]);
        Assert.True(baseline.Admitted > 0);
        var before = SubstraitSerializer.SerializeToJson(plan);
        var walk = RowStorePlaces.Walk(plan.Relations);
        var functions = new FunctionsThatFailWhileATrialIsInserted(plan, keyFailure);
        BuiltinFunctions.RegisterFunctions(functions);
        LateMaterializationReport? actual = null;

        var error = Record.Exception(() => actual = LateMaterializationPass.Decide(plan, connectors, functions, 1));

        Assert.True(functions.Failures > 0);
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
        Assert.True(walk.SequenceEqual(RowStorePlaces.Walk(plan.Relations), ReferenceEqualityComparer.Instance));
        if (keyFailure)
        {
            Assert.IsType<RowStoreKeyLookupException>(error);
        }
        else
        {
            Assert.Null(error);
            Assert.NotNull(actual);
            Assert.Empty(actual.Proposed);
            Assert.Equal(baseline.ToString(), actual.ToString());
            Assert.Equal(baseline.Admitted, actual.Admitted);
        }
    }
}
