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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Optimizer.DistributedMode;

namespace FlowtideDotNet.Core.Optimizer
{
    public class PlanOptimizerSettings
    {
        public bool NoMergeJoin { get; set; } = false;

        public bool GetTimestampToJoin { get; set; } = true;

        /// <summary>
        /// Automatically add a buffer block infront of get timestamp operations to reduce the number of outgoing events.
        /// </summary>
        public bool AddBufferBlockOnGetTimestamp { get; set; } = true;

        /// <summary>
        /// Tries to remove direct field references in projection.
        /// Disabled by default, since its not well tested yet.
        /// </summary>
        public bool SimplifyProjection { get; set; } = true;

        /// <summary>
        /// Finds identical subtrees in the plan and computes them only once,
        /// each usage references the shared result.
        /// </summary>
        public bool FindCommonSubPlans { get; set; } = true;

        /// <summary>
        /// Rewrites a group by without measures into a distinct.
        /// </summary>
        public bool GroupByToDistinct { get; set; } = true;

        /// <summary>
        /// Reads a table once for all its places, on by default.
        /// Each place applies its own filter after the one read.
        /// Done when the stream is built, where the sources are known.
        /// Changing it changes the state of the stream.
        /// </summary>
        public bool OneReadPerTable { get; set; } = true;

        public int Parallelization { get; set; } = 1;

        public bool TryAddWatermarkOutputMode { get; set; } = true;

        /// <summary>
        /// Rewrites merge joins with a tumbling window band condition to lead with
        /// an equality on the computed window bucket, so the join state trees sort
        /// window first and time correlated inserts become appends.
        /// </summary>
        public bool WindowJoinKeyOptimization { get; set; } = true;

        /// <summary>
        /// Runs chains of merge joins as multi joins, on by default and not used in a distributed plan. Changing it changes the state of the stream.
        /// </summary>
        public bool MultiJoin { get; set; } = true;

        /// <summary>
        /// The most inputs one multi join takes when <see cref="MultiJoin"/> is set, at least 3.
        /// </summary>
        public int MultiJoinMaxInputs { get; set; } = 5;

        /// <summary>
        /// Takes joins with a condition on both sides next to their key into multi joins when <see cref="MultiJoin"/> is set, on by default. Changing it changes the state of the stream.
        /// </summary>
        public bool MultiJoinPairConditions { get; set; } = true;

        /// <summary>
        /// If set, the plan is split into substreams for distributed mode as the last
        /// optimization step. Merge joins, aggregates and window functions are partitioned
        /// with one partition per substream. Plans that already contain substream statements
        /// should not use this setting.
        /// When set, the <see cref="Parallelization"/> setting is not used, the substream count
        /// controls the partitioning instead.
        /// </summary>
        public DistributedPlanOptions? DistributedPlanOptions { get; set; }

        private LateMaterializationMode _lateMaterialization = LateMaterializationMode.Auto;

        /// <summary>
        /// How the stream places row stores, Auto by default.
        /// </summary>
        public LateMaterializationMode LateMaterialization
        {
            get => _lateMaterialization;
            set
            {
                if (!Enum.IsDefined(value))
                {
                    throw new ArgumentOutOfRangeException(nameof(value), value, "Not a late materialization mode.");
                }
                _lateMaterialization = value;
            }
        }

        private int _lateMaterializationMinimumSaving = Engine.LateMaterialization.LateMaterializationPass.DefaultMinimumSaving;

        /// <summary>
        /// Bytes per row a store must save in Auto, default 128.
        /// </summary>
        public int LateMaterializationMinimumSaving
        {
            get => _lateMaterializationMinimumSaving;
            set
            {
                ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
                _lateMaterializationMinimumSaving = value;
            }
        }

        private int _lateMaterializationTrialBudget = Engine.LateMaterialization.LateMaterializationPass.DefaultTrialBudget;

        /// <summary>
        /// Work spent trying row stores of the stream's own, default 1 million; 0 tries none.
        /// </summary>
        public int LateMaterializationTrialBudget
        {
            get => _lateMaterializationTrialBudget;
            set
            {
                ArgumentOutOfRangeException.ThrowIfNegative(value);
                _lateMaterializationTrialBudget = value;
            }
        }

        // A stream keeps its own, later changes do not reach it
        internal PlanOptimizerSettings Copy()
        {
            return (PlanOptimizerSettings)MemberwiseClone();
        }
    }
}
