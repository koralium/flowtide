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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests
{
    public class SourcePlansTests
    {
        private static ReadRelation Read(List<int>? emit, Expression? filter)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["t"] },
                BaseSchema = new NamedStruct() { Names = ["a", "b", "c"] },
                Emit = emit,
                Filter = filter
            };
        }

        [Fact]
        public void AReadWithNeitherIsLeftAsItIs()
        {
            var read = Read(null, null);

            Assert.Same(read, SourcePlans.FilterAndEmitAbove(read));
        }

        [Fact]
        public void AnEmitOfEveryColumnInOrderIsLeftOnTheRead()
        {
            var read = Read([0, 1, 2], null);

            Assert.Same(read, SourcePlans.FilterAndEmitAbove(read));
            Assert.Equal([0, 1, 2], read.Emit);
        }

        [Fact]
        public void AnEmitOfTheFirstColumnsMovesToAProjectAbove()
        {
            var read = Read([0, 1], null);

            var project = Assert.IsType<ProjectRelation>(SourcePlans.FilterAndEmitAbove(read));

            Assert.Equal([0, 1], project.Emit);
            Assert.False(read.EmitSet);
            Assert.Equal(2, project.OutputLength);
        }

        [Fact]
        public void AnEmitAloneMovesToAProjectAbove()
        {
            var read = Read([2, 0], null);

            var project = Assert.IsType<ProjectRelation>(SourcePlans.FilterAndEmitAbove(read));

            Assert.Same(read, project.Input);
            Assert.Empty(project.Expressions);
            Assert.Equal([2, 0], project.Emit);
            Assert.False(read.EmitSet);
            Assert.Equal(3, read.OutputLength);
            Assert.Equal(2, project.OutputLength);
        }

        [Fact]
        public void AFilterWithoutAnEmitMovesAboveTheRead()
        {
            var condition = new BoolLiteral() { Value = true };
            var read = Read(null, condition);

            var filter = Assert.IsType<FilterRelation>(SourcePlans.FilterAndEmitAbove(read));

            Assert.Same(condition, filter.Condition);
            Assert.False(filter.EmitSet);
            Assert.Null(read.Filter);
            Assert.Equal(3, filter.OutputLength);
        }

        [Fact]
        public void AFilterIsAppliedOnEveryColumnAndTheEmitAfterIt()
        {
            var condition = new BoolLiteral() { Value = true };
            var read = Read([1], condition);

            var filter = Assert.IsType<FilterRelation>(SourcePlans.FilterAndEmitAbove(read));

            Assert.Same(read, filter.Input);
            Assert.Same(condition, filter.Condition);
            Assert.Equal([1], filter.Emit);
            Assert.Null(read.Filter);
            Assert.False(read.EmitSet);
            Assert.Equal(1, filter.OutputLength);
        }
    }
}
