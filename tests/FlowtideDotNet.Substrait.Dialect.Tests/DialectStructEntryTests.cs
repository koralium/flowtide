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

using System.Text.Json.Nodes;

namespace FlowtideDotNet.Substrait.Dialect.Tests;

public class DialectStructEntryTests
{
    [Fact]
    public void DialectStructEntryDoesNotClaimReadCallsParseStructAndFails()
    {
        var supportedTypes = CatalogValidationTests.Catalog.Dialect.Data["supported_types"]!.AsArray();
        var structEntry = Assert.Single(supportedTypes, node => node?["type"]?.GetValue<string>() == "STRUCT")!;
        var notes = (structEntry["notes"] ?? structEntry["metadata"]?["notes"])!.GetValue<string>();
        Assert.DoesNotContain("calls ParseStruct", notes);
        Assert.DoesNotContain("nested standard structs in ReadRel.base_schema (also inside LIST/MAP) fail import", notes);
    }
}
