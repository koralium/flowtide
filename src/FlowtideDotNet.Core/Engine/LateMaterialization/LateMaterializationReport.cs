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

using FlowtideDotNet.Substrait.Relations;
using System.Text;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    // What the planner found at one possible host
    internal sealed class RowStoreCandidate
    {
        public required Relation Host { get; init; }
        public required string Table { get; init; }
        // Output positions worth storing, in order
        public required List<int> Columns { get; init; }
        // Stored copies the reference passes, at most
        public required double Copies { get; init; }
        public required int Fetches { get; init; }
        // Bytes per row
        public required long Saving { get; init; }
        public required long Cost { get; init; }
        public long Net => Saving - Cost;
        public bool Admitted { get; set; }
        public string Reason { get; set; } = "";
    }

    // Columns a store of their own could keep, after the relation that gives them
    internal sealed class MidPlanCandidate
    {
        public required string Producer { get; init; }
        public required int Columns { get; init; }
        // Other stores whose references this one keeps
        public int References { get; init; }
        public required long Saving { get; init; }
        // The relation the store goes after, and its output positions to store
        public Relation? Relation { get; init; }
        public List<int> Positions { get; init; } = new List<int>();
        public long Cost { get; init; }
        public long Net => Saving - Cost;
        public bool Admitted { get; set; }
    }

    internal sealed class LateMaterializationReport
    {
        public List<RowStoreCandidate> Hosts { get; } = new List<RowStoreCandidate>();

        public List<MidPlanCandidate> MidPlan { get; } = new List<MidPlanCandidate>();

        // Why the whole plan was left alone, if it was
        public string Skipped { get; private set; } = "";

        // Places the estimate adds, and the relation each goes behind
        public List<(Relation Target, StoreDataColumnsRelation Place)> Proposed { get; } = new List<(Relation, StoreDataColumnsRelation)>();

        // The same by walk order, to decide a copy alike
        public List<int> ProposedAt { get; } = new List<int>();
        public List<int> WithoutAt { get; } = new List<int>();
        // Per proposed place: the columns it stores, empty for all
        public List<List<int>> NarrowAt { get; } = new List<List<int>>();
        // Per proposed place: true when its source hosts the store
        public List<bool> HostedAt { get; } = new List<bool>();

        // Sources without a store, a place keeps their values
        public List<string> Without { get; } = new List<string>();

        // Tables the plan marks as fast growing
        public List<string> Growing { get; } = new List<string>();

        // Columns each union with null inputs passes on as references
        public Dictionary<Relation, List<int>> Unions { get; } = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);

        // Grouping columns each aggregate groups on a reference
        public Dictionary<Relation, List<int>> GroupKeys { get; } = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);

        // Leaves the whole plan alone, no host is admitted
        public void Skip(string reason)
        {
            Skipped = reason;
            foreach (var host in Hosts)
            {
                if (host.Admitted)
                {
                    host.Admitted = false;
                    host.Reason = reason;
                }
            }
            foreach (var place in MidPlan)
            {
                place.Admitted = false;
            }
        }

        // A place without own columns may get no store
        public int Admitted => Hosts.Count(x => x.Admitted) + MidPlan.Count(x => x.Admitted && x.Positions.Count > 0);

        // The stored positions of every admitted host
        public Dictionary<Relation, List<int>> Selection()
        {
            var selection = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);
            foreach (var host in Hosts)
            {
                if (host.Admitted)
                {
                    selection.Add(host.Host, host.Columns);
                }
            }
            return selection;
        }

        // Proposed places that hold only some columns
        internal HashSet<Relation> Narrowed()
        {
            var narrowed = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            for (int i = 0; i < Proposed.Count && i < NarrowAt.Count; i++)
            {
                if (NarrowAt[i].Count > 0)
                {
                    narrowed.Add(Proposed[i].Place);
                }
            }
            return narrowed;
        }

        // The relations that get a store of their own, with the positions to store
        public Dictionary<Relation, List<int>> OwnStores()
        {
            var own = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);
            foreach (var place in MidPlan)
            {
                // A hosted place too, built if its source cannot host
                if (place.Admitted && place.Relation != null)
                {
                    own[place.Relation] = place.Positions;
                }
            }
            return own;
        }

        // Sources that host a content store, with the positions it holds
        internal Dictionary<Relation, List<int>> ContentStores()
        {
            var stores = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);
            for (int i = 0; i < Proposed.Count && i < HostedAt.Count; i++)
            {
                if (!HostedAt[i])
                {
                    continue;
                }
                var place = MidPlan.FirstOrDefault(x => x.Admitted && ReferenceEquals(x.Relation, Proposed[i].Place));
                if (place != null && place.Positions.Count > 0)
                {
                    stores[Proposed[i].Target] = place.Positions;
                }
            }
            return stores;
        }

        public override string ToString()
        {
            var text = new StringBuilder();
            if (Skipped.Length > 0)
            {
                text.Append("no row store placed, ").Append(Skipped);
            }
            else
            {
                text.Append(Admitted).Append(" of ").Append(Hosts.Count + MidPlan.Count).Append(" row stores admitted");
            }
            foreach (var host in Hosts)
            {
                text.Append("; ").Append(host.Table).Append(": ").Append(host.Columns.Count).Append(" columns through ").Append(host.Copies)
                    .Append(" copies, net ").Append(host.Net).Append(" bytes per row, ").Append(host.Admitted ? "admitted" : "declined: " + host.Reason);
            }
            if (Proposed.Count > 0 && Skipped.Length == 0)
            {
                text.Append("; ").Append(Proposed.Count).Append(Proposed.Count == 1 ? " store placed behind " : " stores placed behind ").AppendJoin(", ", Proposed.Select((x, i) => x.Target.GetType().Name + (i < HostedAt.Count && HostedAt[i] ? " (hosted by its source)" : "")));
            }
            if (Without.Count > 0 && Skipped.Length == 0)
            {
                text.Append("; kept as values for a store behind them: ").AppendJoin(", ", Without);
            }
            if (Growing.Count > 0)
            {
                text.Append("; fast growing: ").AppendJoin(", ", Growing);
            }
            if (MidPlan.Count > 0)
            {
                text.Append("; ").Append(MidPlan.Count(x => x.Admitted)).Append(" of ").Append(MidPlan.Count).Append(" stores of their own admitted");
                foreach (var place in MidPlan)
                {
                    text.Append("; ").Append(place.Producer).Append(": ").Append(place.Columns).Append(" columns, net ").Append(place.Net)
                        .Append(" bytes per row, ").Append(place.Admitted ? "admitted" : "declined");
                }
            }
            return text.ToString();
        }
    }
}
