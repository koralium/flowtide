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

using FlowtideDotNet.TpcDI.Validator;
using System.Globalization;
using System.Text.Json;

const string Usage = """
    Compares the result of the FlowtideDotNet.TpcDI benchmark with the expected output from the data generator.

    Options:
      -i, --input <directory>    Directory with the generated data. Default ./inputdata.
      -o, --output <directory>   Directory where the benchmark has written its result. Default ./outputdata.
      -b, --batch <number>       The last batch that the benchmark has loaded. Default is the last batch in the result.
          --examples <number>    Number of examples per kind of difference. Default 3.

    The exit code is 0 if everything is correct, 1 if there are differences and 2 if the comparison could not be done.
    """;

var inputPath = "./inputdata";
var outputPath = "./outputdata";
int? batch = null;
var examples = 3;

try
{
    for (int i = 0; i < args.Length; i++)
    {
        var name = args[i];
        string Value() => ++i < args.Length ? args[i] : throw new ArgumentException($"{name} needs a value.");
        switch (name)
        {
            case "-i" or "--input":
                inputPath = Value();
                break;
            case "-o" or "--output":
                outputPath = Value();
                break;
            case "-b" or "--batch":
                batch = int.Parse(Value(), CultureInfo.InvariantCulture);
                break;
            case "--examples":
                examples = int.Parse(Value(), CultureInfo.InvariantCulture);
                break;
            case "-h" or "--help":
                Console.WriteLine(Usage);
                return 0;
            default:
                throw new ArgumentException($"Unknown option {name}.");
        }
    }
    if (examples < 0)
    {
        throw new ArgumentException("The number of examples can not be negative.");
    }
}
catch (Exception e) when (e is ArgumentException or FormatException or OverflowException)
{
    Console.Error.WriteLine(e.Message);
    Console.Error.WriteLine();
    Console.Error.WriteLine(Usage);
    return 2;
}

try
{
    var expectedDirectory = Path.Combine(Path.GetFullPath(inputPath), "Expected");
    if (!Directory.Exists(expectedDirectory))
    {
        throw new InvalidDataException($"{expectedDirectory} does not exist, create the data with --expected.");
    }
    var lastBatch = GetLastBatch(Path.Combine(inputPath, "generator_report.json"));
    if (batch < 1 || batch > lastBatch)
    {
        throw new InvalidDataException($"The generated data has batch 1 to {lastBatch}.");
    }

    using var comparison = new Comparison(expectedDirectory, Path.GetFullPath(outputPath), batch, examples);
    Console.WriteLine($"Result after batch {comparison.Batch} of {lastBatch}");
    var isCorrect = comparison.CompareSurrogateKeys();
    foreach (var table in ComparedTable.All)
    {
        isCorrect &= comparison.Compare(table);
    }
    return isCorrect ? 0 : 1;
}
catch (Exception e) when (e is IOException or InvalidDataException or UnauthorizedAccessException or DuckDB.NET.Data.DuckDBException)
{
    Console.Error.WriteLine(e.Message);
    return 2;
}

static int GetLastBatch(string reportPath)
{
    using var report = JsonDocument.Parse(File.ReadAllText(reportPath));
    if (!report.RootElement.GetProperty("Completed").GetBoolean())
    {
        throw new InvalidDataException("The generated data is not complete.");
    }
    return report.RootElement.GetProperty("IncrementalBatches").GetInt32() + 1;
}
