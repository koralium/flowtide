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

using System.Text.Json;

namespace FlowtideDotNet.TpcDI.Validator
{
    /// <summary>
    /// Finds the files with the current rows of a delta table. The transaction log is read here instead of with Flowtide,
    /// so that an error in the connector is not hidden by reading the table in the same way as it was written.
    /// </summary>
    internal static class DeltaTable
    {
        public static IReadOnlyCollection<string> GetFiles(string tableDirectory)
        {
            var logDirectory = Path.Combine(tableDirectory, "_delta_log");
            var commits = Directory.Exists(logDirectory) ?
                Directory.GetFiles(logDirectory, "*.json").Order(StringComparer.Ordinal).ToArray() : [];
            if (commits.Length == 0 || long.Parse(Path.GetFileNameWithoutExtension(commits[0])) != 0)
            {
                throw new InvalidDataException($"{tableDirectory} has no complete delta log.");
            }

            var files = new HashSet<string>(StringComparer.Ordinal);
            foreach (var commit in commits)
            {
                var added = new List<string>();
                foreach (var line in File.ReadLines(commit))
                {
                    using var action = JsonDocument.Parse(line);
                    if (action.RootElement.TryGetProperty("remove", out var remove))
                    {
                        files.Remove(GetPath(remove));
                    }
                    if (action.RootElement.TryGetProperty("add", out var add))
                    {
                        if (add.TryGetProperty("deletionVector", out var vector) && vector.ValueKind != JsonValueKind.Null)
                        {
                            throw new InvalidDataException($"{tableDirectory} has deletion vectors, which are not supported.");
                        }
                        added.Add(GetPath(add));
                    }
                }
                // The order of the actions in a commit has no meaning
                files.UnionWith(added);
            }
            return files.Select(x => Path.Combine(tableDirectory, x)).ToList();
        }

        private static string GetPath(JsonElement file)
        {
            return Uri.UnescapeDataString(file.GetProperty("path").GetString()!);
        }
    }
}
