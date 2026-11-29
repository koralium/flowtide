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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests;

public class SourcePlansEmptyEmitTests
{
    [Fact]
    public void EmptyEmitOverNonemptySchemaStillProjectsAwayColumns()
    {
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["test"] },
            BaseSchema = new NamedStruct { Names = ["a", "b"] },
            Emit = []
        };

        var project = Assert.IsType<ProjectRelation>(SourcePlans.FilterAndEmitAbove(read));

        Assert.Same(read, project.Input);
        Assert.Empty(project.Emit!);
        Assert.Null(read.Emit);
        Assert.Equal(2, read.OutputLength);
        Assert.Equal(0, project.OutputLength);
    }

    [Fact]
    public void EmptyEmitOverEmptySchemaKeepsTheRead()
    {
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["test"] },
            BaseSchema = new NamedStruct { Names = [] },
            Emit = []
        };

        Assert.Same(read, SourcePlans.FilterAndEmitAbove(read));
        Assert.Empty(read.Emit!);
        Assert.Equal(0, read.OutputLength);
    }
}
