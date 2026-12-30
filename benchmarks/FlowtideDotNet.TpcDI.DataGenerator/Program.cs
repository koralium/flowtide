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

using FlowtideDotNet.TpcDI.DataGenerator;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

const string ReportFileName = "generator_report.json";
const string Usage = """
    Creates TPC-DI derived data for the FlowtideDotNet.TpcDI benchmark.

    Options:
      -s, --scale-factor <number>         Size of the data, each step is around 97 MB. Default 1, 0.1 to 1000.
      -b, --incremental-batches <number>  Number of batches after the first batch. Default 2, maximum 1000.
      -o, --output <directory>            Default ./inputdata
          --seed <number>                 Same seed and options always give the same data. Default 1.
      -p, --parallelism <number>          Default is the number of processors.
          --overwrite                     Replace data that was created earlier by this generator.
          --expected                      Also create the expected output, used by FlowtideDotNet.TpcDI.Validator.
    """;

double scaleFactor = 1;
int incrementalBatches = 2;
string outputPath = "./inputdata";
ulong seed = 1;
int parallelism = Environment.ProcessorCount;
bool overwrite = false;
bool writeExpected = false;

try
{
    for (int i = 0; i < args.Length; i++)
    {
        var name = args[i];
        string Value() => ++i < args.Length ? args[i] : throw new ArgumentException($"{name} needs a value.");
        switch (name)
        {
            case "-s" or "--scale-factor":
                scaleFactor = double.Parse(Value(), NumberStyles.Float, CultureInfo.InvariantCulture);
                break;
            case "-b" or "--incremental-batches":
                incrementalBatches = int.Parse(Value(), CultureInfo.InvariantCulture);
                break;
            case "-o" or "--output":
                outputPath = Value();
                break;
            case "--seed":
                seed = ulong.Parse(Value(), CultureInfo.InvariantCulture);
                break;
            case "-p" or "--parallelism":
                parallelism = int.Parse(Value(), CultureInfo.InvariantCulture);
                break;
            case "--overwrite":
                overwrite = true;
                break;
            case "--expected":
                writeExpected = true;
                break;
            case "-h" or "--help":
                Console.WriteLine(Usage);
                return 0;
            default:
                throw new ArgumentException($"Unknown option {name}.");
        }
    }
    if (!(scaleFactor >= 0.1 && scaleFactor <= 1000))
    {
        throw new ArgumentException("The scale factor must be between 0.1 and 1000.");
    }
    if (incrementalBatches is < 0 or > 1000)
    {
        throw new ArgumentException("The number of incremental batches must be between 0 and 1000.");
    }
    if (parallelism < 1)
    {
        throw new ArgumentException("The parallelism must be at least 1.");
    }
}
catch (Exception e) when (e is ArgumentException or FormatException or OverflowException)
{
    Console.Error.WriteLine(e.Message);
    Console.Error.WriteLine();
    Console.Error.WriteLine(Usage);
    return 1;
}

var model = new ScaleModel(scaleFactor, incrementalBatches, seed);
outputPath = Path.GetFullPath(outputPath);
var reportPath = Path.Combine(outputPath, ReportFileName);

Directory.CreateDirectory(outputPath);
var existingBatches = Directory.GetDirectories(outputPath, "Batch*");
if (existingBatches.Length > 0)
{
    // Only remove data that this generator has created, the report is written before any data.
    if (!File.Exists(reportPath))
    {
        Console.Error.WriteLine($"{outputPath} contains batches that were not created by this generator, use another directory.");
        return 1;
    }
    if (!overwrite)
    {
        Console.Error.WriteLine($"{outputPath} already contains data, use --overwrite to replace it.");
        return 1;
    }
    foreach (var directory in existingBatches)
    {
        Directory.Delete(directory, recursive: true);
    }
    var expectedDirectory = Path.Combine(outputPath, OutputDirectory.ExpectedName);
    if (Directory.Exists(expectedDirectory))
    {
        Directory.Delete(expectedDirectory, recursive: true);
    }
}

var freeSpace = new DriveInfo(outputPath).AvailableFreeSpace;
if (model.EstimatedBytes > freeSpace)
{
    Console.Error.WriteLine($"The data needs around {ToGigabytes(model.EstimatedBytes)} GB but only {ToGigabytes(freeSpace)} GB is free.");
    return 1;
}

Console.WriteLine($"Scale factor {scaleFactor.ToString(CultureInfo.InvariantCulture)}, around {ToGigabytes(model.EstimatedBytes)} GB to {outputPath}");
var total = Stopwatch.StartNew();
var output = new OutputDirectory(outputPath, parallelism);
WriteReport(completed: false);

ReferenceData.Write(output, model);
var employees = new EmployeeGenerator(model);
var customers = new CustomerGenerator(model, employees);
var finwire = new FinwireGenerator(model);
var trades = new TradeGenerator(model, customers, finwire);
var market = new MarketGenerator(model, finwire);
var watches = new WatchGenerator(model, customers, finwire);
var prospects = new ProspectGenerator(model, customers);

Step("Employees", () => employees.Write(output));
Step("Customers and accounts", () => customers.WriteHistory(output));
Step("Prospects", () => prospects.WriteBatch(output, 1));
Step("Companies, securities and financials", () => finwire.Write(output));
Step("Trades, cash and holdings", () => trades.WriteHistory(output));
Step("Daily market", () => market.WriteHistory(output));
Step("Watches", () => watches.WriteHistory(output));
if (incrementalBatches > 0)
{
    Step("Incremental batches", () =>
    {
        for (int batch = 2; batch <= incrementalBatches + 1; batch++)
        {
            customers.WriteBatch(output, batch);
            prospects.WriteBatch(output, batch);
            trades.WriteBatch(output, batch);
            market.WriteBatch(output, batch);
            watches.WriteBatch(output, batch);
        }
    });
}

if (writeExpected)
{
    Step("Expected output", () =>
    {
        // The other tables refer to the versions of companies, securities, customers and prospects
        finwire.CreateVersions();
        customers.CreateVersions();
        prospects.CreateVersions();
        finwire.WriteExpected(output);
        market.WriteExpected(output);
        customers.WriteExpected(output, prospects);
        prospects.WriteExpected(output);
        trades.WriteExpected(output);
        watches.WriteExpected(output);
    });
}

WriteReport(completed: true);
var files = output.Files.ToList();
Console.WriteLine($"Created {files.Sum(x => x.Rows).ToString("N0", CultureInfo.InvariantCulture)} rows, {ToGigabytes(files.Sum(x => x.Bytes))} GB in {ToSeconds(total)} s");
return 0;

void Step(string name, Action action)
{
    var time = Stopwatch.StartNew();
    action();
    Console.WriteLine($"  {name}: {ToSeconds(time)} s");
}

void WriteReport(bool completed)
{
    var report = new
    {
        Description = "TPC-DI derived data created by FlowtideDotNet.TpcDI.DataGenerator, not comparable with TPC-DI results.",
        ScaleFactor = scaleFactor,
        IncrementalBatches = incrementalBatches,
        Seed = seed,
        Completed = completed,
        Batches = output.Files.GroupBy(x => x.Batch).Select(batch => new
        {
            Batch = batch.Key,
            Rows = batch.Sum(x => x.Rows),
            Bytes = batch.Sum(x => x.Bytes),
            // All finwire files are reported together
            Files = batch.GroupBy(x => x.Name.StartsWith("FINWIRE", StringComparison.Ordinal) ? "FINWIRE" : x.Name)
                .ToDictionary(x => x.Key, x => new { Rows = x.Sum(y => y.Rows), Bytes = x.Sum(y => y.Bytes) })
        })
    };
    File.WriteAllText(reportPath, JsonSerializer.Serialize(report, new JsonSerializerOptions() { WriteIndented = true }));
}

static string ToGigabytes(long bytes) => (bytes / 1e9).ToString("0.00", CultureInfo.InvariantCulture);

static string ToSeconds(Stopwatch time) => time.Elapsed.TotalSeconds.ToString("0.0", CultureInfo.InvariantCulture);
