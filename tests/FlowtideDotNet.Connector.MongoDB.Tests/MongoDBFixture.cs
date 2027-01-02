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

using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    public class MongoDBFixture : IAsyncLifetime
    {
        private readonly IContainer _mongoDbContainer;
        private readonly int port;
        private readonly string? setupScript;

        public MongoDBFixture()
            : this(false, 27017)
        {

        }

        // Each fixture has its own port since there was some issues when running multiple containers on the same port
        protected MongoDBFixture(bool disableChangeStream, int port, params string[] arguments)
            : this(port,
                  [.. disableChangeStream ? Array.Empty<string>() : ["--replSet", "rs0"], "--bind_ip_all", "--port", port.ToString(), .. arguments],
                  disableChangeStream ? null : $"echo \"rs.initiate({{_id:'rs0',members:[{{_id:0,host:'127.0.0.1:{port}'}}]}})\" | mongosh --port {port} --quiet")
        {

        }

        protected MongoDBFixture(int port, string[] command, string? setupScript, params int[] otherPorts)
        {
            _mongoDbContainer = otherPorts.Aggregate(new ContainerBuilder("mongo:7.0"), (builder, otherPort) => builder.WithPortBinding(otherPort, true))
                .WithPortBinding(port, false)
                .WithCommand(command)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Waiting for connections"))
                .Build();

            this.port = port;
            this.setupScript = setupScript;
        }

        public string GetConnectionString()
        {
            return GetConnectionString(port);
        }

        protected string GetConnectionString(int containerPort)
        {
            return $"mongodb://localhost:{_mongoDbContainer.GetMappedPublicPort(containerPort)}";
        }

        public static async Task<long> CountFinds(MongoClient client, string collectionName)
        {
            var top = await client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("top", 1));
            return top["totals"][$"test.{collectionName}"]["queries"]["count"].ToInt64();
        }

        public async Task DisposeAsync()
        {
            await _mongoDbContainer.DisposeAsync();
        }

        public async Task InitializeAsync()
        {
            await _mongoDbContainer.StartAsync();

            if (setupScript != null)
            {
                var execResult = await _mongoDbContainer.ExecAsync(new List<string>() { "/bin/bash", "-c", setupScript });
                if (execResult.ExitCode != 0)
                {
                    throw new InvalidOperationException($"Setup of MongoDB failed: {execResult.Stdout} {execResult.Stderr}");
                }
            }
        }

        public async Task StopContainer()
        {
            await _mongoDbContainer.StopAsync();
        }

        public async Task StartContainer()
        {
            await _mongoDbContainer.StartAsync();
        }
    }
}
