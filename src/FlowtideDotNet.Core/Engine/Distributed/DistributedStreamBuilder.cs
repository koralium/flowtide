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

using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging;

namespace FlowtideDotNet.Core.Engine.Distributed
{
    /// <summary>
    /// Builds a distributed stream where all substreams run in the same process. The plan may
    /// already contain substreams (e.g. from SQL SUBSTREAM) or be split with
    /// <see cref="DistributeAutomatically"/>; each substream runs as its own stream with its own
    /// storage and they communicate through a <see cref="LocalSubstreamCommunicationHub"/>.
    /// </summary>
    public class DistributedStreamBuilder
    {
        private readonly string _streamName;
        private Func<Plan>? _planFactory;
        private Func<string, string, IConnectorManager>? _connectorManagerFactory;
        private Func<string, string, StateManagerOptions>? _stateOptionsFactory;
        private ILoggerFactory? _loggerFactory;
        private PlanOptimizerSettings? _planOptimizerSettings;
        private bool _optimizePlan = true;
        private DistributedPlanOptions? _distributedPlanOptions;
        private Action<string, FlowtideBuilder>? _configureSubstream;

        public DistributedStreamBuilder(string streamName)
        {
            _streamName = streamName;
        }

        /// <summary>
        /// Adds the factory that creates the plan to run. Called once per substream (building a stream
        /// mutates the plan in place), so it must be deterministic and return an identical plan every
        /// call, e.g. by rebuilding from the same SQL, or the substreams cannot communicate.
        /// </summary>
        /// <param name="planFactory">Factory that creates a new identical plan on every call.</param>
        /// <param name="optimize">
        /// If true each plan is optimized before it is handed to the substream. When false
        /// together with <see cref="DistributeAutomatically"/> the factory must return an
        /// already optimized plan, only merge joins can be partitioned.
        /// </param>
        /// <param name="planOptimizerSettings">Optional optimizer settings.</param>
        public DistributedStreamBuilder AddPlan(Func<Plan> planFactory, bool optimize = true, PlanOptimizerSettings? planOptimizerSettings = default)
        {
            _planFactory = planFactory;
            _optimizePlan = optimize;
            // Its own copy, later changes do not reach the substreams
            _planOptimizerSettings = planOptimizerSettings?.Copy();
            return this;
        }

        /// <summary>
        /// Sets the factory that creates the connector manager per substream (called with the stream
        /// and substream name). Each substream gets its own so connectors holding per-stream state,
        /// like sinks capturing callbacks, are never shared.
        /// </summary>
        public DistributedStreamBuilder AddConnectorManager(Func<string, string, IConnectorManager> connectorManagerFactory)
        {
            _connectorManagerFactory = connectorManagerFactory;
            return this;
        }

        /// <summary>
        /// Sets the factory that creates state manager options per substream (called with the stream
        /// and substream name). Storage must be keyed on both names: substream names repeat between
        /// streams and would collide if keyed on the substream name alone.
        /// </summary>
        public DistributedStreamBuilder WithStateOptionsFactory(Func<string, string, StateManagerOptions> stateOptionsFactory)
        {
            _stateOptionsFactory = stateOptionsFactory;
            return this;
        }

        public DistributedStreamBuilder WithLoggerFactory(ILoggerFactory loggerFactory)
        {
            _loggerFactory = loggerFactory;
            return this;
        }

        /// <summary>
        /// Splits a plan that does not yet contain substreams into the given number of substreams
        /// using <see cref="DistributedPlanModifier"/>.
        /// </summary>
        public DistributedStreamBuilder DistributeAutomatically(int substreamCount, Func<int, string>? substreamNameGenerator = default)
        {
            if (substreamCount < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(substreamCount), substreamCount, "The substream count must be at least 1.");
            }
            _distributedPlanOptions = new DistributedPlanOptions()
            {
                SubstreamCount = substreamCount,
                SubstreamNameGenerator = substreamNameGenerator
            };
            return this;
        }

        /// <summary>
        /// Optional hook to configure each substream builder, called with the substream name.
        /// Can be used to set listeners, schedulers or override any other setting per substream.
        /// </summary>
        public DistributedStreamBuilder ConfigureSubstream(Action<string, FlowtideBuilder> configureSubstream)
        {
            _configureSubstream = configureSubstream;
            return this;
        }

        public DistributedFlowtideStream Build()
        {
            if (_planFactory == null)
            {
                throw new InvalidOperationException("A plan must be added before building the distributed stream.");
            }
            if (_stateOptionsFactory == null)
            {
                throw new InvalidOperationException("A state options factory must be set before building the distributed stream, each substream requires its own storage.");
            }

            // Find all substreams in the plan
            var substreamNames = new List<string>();
            foreach (var relation in CreatePlan().Relations)
            {
                if (relation is SubStreamRootRelation subStreamRootRelation &&
                    !substreamNames.Contains(subStreamRootRelation.Name))
                {
                    substreamNames.Add(subStreamRootRelation.Name);
                }
            }
            if (substreamNames.Count == 0)
            {
                // No substreams in the plan, run it as a single substream
                substreamNames.Add("default");
            }

            var hub = new LocalSubstreamCommunicationHub();
            var substreams = new Dictionary<string, Base.Engine.DataflowStream>();
            try
            {
                foreach (var substreamName in substreamNames)
                {
                    // Length prefixed for the same reason as the Orleans grain key,
                    // a plain "{stream}_{substream}" is not injective and two
                    // streams in one process could collide on the same stream identity.
                    var builder = new FlowtideBuilder($"{_streamName.Length}_{_streamName}_{substreamName}")
                        // Late materialization is decided per substream at build
                        .AddPlan(CreatePlan(), false, _planOptimizerSettings)
                        .WithStateOptions(_stateOptionsFactory(_streamName, substreamName));

                    if (_connectorManagerFactory != null)
                    {
                        builder.AddConnectorManager(_connectorManagerFactory(_streamName, substreamName));
                    }
                    if (_loggerFactory != null)
                    {
                        builder.WithLoggerFactory(_loggerFactory);
                    }

                    builder.SetDistributedOptions(new DistributedOptions(
                        substreamName,
                        default,
                        hub.CreateFactory(substreamName)));

                    _configureSubstream?.Invoke(substreamName, builder);

                    substreams.Add(substreamName, builder.Build());
                }
            }
            catch
            {
                // The substreams built so far have no owner yet
                foreach (var built in substreams.Values)
                {
                    try
                    {
                        // Off the caller's context, a wait there could deadlock
                        Task.Run(async () => await built.DisposeAsync().ConfigureAwait(false)).GetAwaiter().GetResult();
                    }
                    catch (Exception)
                    {
                        // The build's own failure is the one to report
                    }
                }
                throw;
            }

            return new DistributedFlowtideStream(_streamName, substreams, _loggerFactory?.CreateLogger<DistributedFlowtideStream>());
        }

        /// <summary>
        /// Creates the plan for one substream. Building mutates the plan in place, so each substream
        /// needs its own instance; the factory, plan modifier and optimizer are all deterministic so
        /// every instance is identical.
        /// </summary>
        private Plan CreatePlan()
        {
            var plan = _planFactory!();

            if (_optimizePlan)
            {
                // Distribution runs as the last step inside the optimizer, after joins have
                // been converted to merge joins so they can be partitioned across substreams.
                // A copy for each plan, the distribution is written into it
                var settings = _planOptimizerSettings?.Copy() ?? new PlanOptimizerSettings();
                if (_distributedPlanOptions != null)
                {
                    settings.DistributedPlanOptions = _distributedPlanOptions;
                }
                plan = PlanOptimizer.Optimize(plan, settings);
            }
            else if (_distributedPlanOptions != null)
            {
                // The plan is already optimized by the caller, distribute it directly
                plan = DistributedPlanModifier.ToDistributedPlan(plan, _distributedPlanOptions);
            }
            return plan;
        }
    }
}
