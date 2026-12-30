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

using Microsoft.Extensions.DependencyInjection;
using Projects;
using System.Diagnostics;

// The dashboard asks for the parameters that have no value, they can also be set as --Parameters:scale-factor=1
#pragma warning disable ASPIREINTERACTION001

var builder = DistributedApplication.CreateBuilder(args);

var benchmarkDirectory = Path.GetDirectoryName(new FlowtideDotNet_TpcDI().ProjectPath)!;
var inputDirectory = Path.Combine(benchmarkDirectory, "inputdata");
var outputDirectory = Path.Combine(benchmarkDirectory, "outputdata");
var stateDirectory = Path.Combine(benchmarkDirectory, "tmpdir");

var scaleFactor = builder.AddParameter("scale-factor")
    .WithDescription("Size of the data, from 0.1 to 1000.")
    .WithCustomInput(parameter => new InteractionInput()
    {
        Name = parameter.Name,
        Label = "Scale factor",
        Description = parameter.Description,
        InputType = InputType.Choice,
        AllowCustomChoice = true,
        Options =
        [
            new("0.1", "0.1 (0.2 million rows)"),
            new("1", "1 (1.7 million rows, 0.1 GB)"),
            new("10", "10 (16 million rows, 1 GB)"),
            new("100", "100 (162 million rows, 10 GB)")
        ],
        Value = "1"
    });

var incrementalBatches = builder.AddParameter("incremental-batches")
    .WithDescription("Number of batches after the first batch, load them with the button \"Load next batch\".")
    .WithCustomInput(parameter => new InteractionInput()
    {
        Name = parameter.Name,
        Label = "Incremental batches",
        Description = parameter.Description,
        InputType = InputType.Number,
        Value = "2"
    });

var parallelization = builder.AddParameter("parallelization")
    .WithDescription("Number of partitions of a join.")
    .WithCustomInput(parameter => new InteractionInput()
    {
        Name = parameter.Name,
        Label = "Parallelization",
        Description = parameter.Description,
        InputType = InputType.Number,
        Value = "4"
    });

var writeResult = builder.AddParameter("write-result")
    .WithDescription("Write the result to Delta Lake tables, so it can be checked with the button \"Check result\". This makes the benchmark slower.")
    .WithCustomInput(parameter => new InteractionInput()
    {
        Name = parameter.Name,
        Label = "Write result",
        Description = parameter.Description,
        InputType = InputType.Boolean,
        Value = "false"
    });

// The answer that the current data was created with
var hasResult = false;

var generator = builder.AddProject<FlowtideDotNet_TpcDI_DataGenerator>("generator")
    .WithArgs("--scale-factor", scaleFactor)
    .WithArgs("--incremental-batches", incrementalBatches)
    .WithArgs("--output", inputDirectory, "--overwrite")
    .WithArgs(context =>
    {
        if (hasResult)
        {
            context.Args.Add("--expected");
        }
    });

var benchmark = builder.AddProject<FlowtideDotNet_TpcDI>("benchmark")
    .WithArgs("--parallelization", parallelization)
    .WithArgs(context =>
    {
        if (hasResult)
        {
            context.Args.Add("--output");
            context.Args.Add(outputDirectory);
        }
    })
    .WithUrlForEndpoint("http", url =>
    {
        url.Url = "/stream";
        url.DisplayText = "Stream";
    })
    .WithHttpCommand("/next_batch", "Load next batch", commandOptions: new HttpCommandOptions()
    {
        Method = HttpMethod.Get,
        IconName = "Next",
        IsHighlighted = true
    })
    .WithCommand("check-result", "Check result", context => CheckResult(context.CancellationToken), new CommandOptions()
    {
        Description = "Compares the result with the expected output, \"Write result\" must be selected.",
        IconName = "CheckmarkCircle",
        IsHighlighted = true,
        UpdateState = context => hasResult && context.ResourceSnapshot.State?.Text == KnownResourceStates.Running
            ? ResourceCommandState.Enabled
            : ResourceCommandState.Disabled
    })
    .WaitForCompletion(generator);

// The first time the benchmark starts by itself when the generator is done.
// If the generator is started again from the dashboard, the benchmark is stopped and starts over with the new data.
var firstRun = true;

generator.OnBeforeResourceStarted(async (_, e, cancellationToken) =>
{
    // Nothing is stopped or removed before the questions are answered
    await scaleFactor.Resource.GetValueAsync(cancellationToken);
    await incrementalBatches.Resource.GetValueAsync(cancellationToken);
    hasResult = bool.TryParse(await writeResult.Resource.GetValueAsync(cancellationToken), out var value) && value;

    var notifications = e.Services.GetRequiredService<ResourceNotificationService>();
    if (notifications.TryGetCurrentState(benchmark.Resource.Name, out var state) && state.Snapshot.State?.Text == KnownResourceStates.Running)
    {
        await e.Services.GetRequiredService<ResourceCommandService>()
            .ExecuteCommandAsync(benchmark.Resource, KnownResourceCommands.StopCommand, cancellationToken);
        await notifications.WaitForResourceAsync(benchmark.Resource.Name, KnownResourceStates.TerminalStates, cancellationToken);
    }

    // The state and the result from the previous run do not match the new data
    foreach (var directory in new[] { stateDirectory, outputDirectory })
    {
        if (Directory.Exists(directory))
        {
            Directory.Delete(directory, recursive: true);
        }
    }
});

generator.OnResourceStopped(async (_, e, cancellationToken) =>
{
    if (!firstRun && e.ResourceEvent.Snapshot.ExitCode == 0)
    {
        await e.Services.GetRequiredService<ResourceCommandService>()
            .ExecuteCommandAsync(benchmark.Resource, KnownResourceCommands.StartCommand, cancellationToken);
    }
    firstRun = false;
});

builder.Build().Run();

async Task<ExecuteCommandResult> CheckResult(CancellationToken cancellationToken)
{
    var startInfo = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
    foreach (var argument in new[]
    {
        "run", "-c", "Release", "--project", new FlowtideDotNet_TpcDI_Validator().ProjectPath, "--",
        "--input", inputDirectory, "--output", outputDirectory
    })
    {
        startInfo.ArgumentList.Add(argument);
    }
    using var process = Process.Start(startInfo)!;
    var output = process.StandardOutput.ReadToEndAsync(cancellationToken);
    var error = process.StandardError.ReadToEndAsync(cancellationToken);
    await process.WaitForExitAsync(cancellationToken);

    var result = new CommandResultData() { Value = await output + await error, Format = CommandResultFormat.Text, DisplayImmediately = true };
    return process.ExitCode switch
    {
        0 => CommandResults.Success("All tables are correct.", result),
        1 => CommandResults.Failure("There are differences. If a batch is still being loaded, check again when it is done.", result),
        _ => CommandResults.Failure("The result could not be checked.", result)
    };
}
