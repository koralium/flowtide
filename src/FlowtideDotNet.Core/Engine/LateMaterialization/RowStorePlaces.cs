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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    /// <summary>
    /// Store relations without a store: places asked for by hand
    /// </summary>
    internal sealed class RowStorePlaces : OptimizerBaseVisitor
    {
        private bool _found;
        private readonly bool _keep;

        private RowStorePlaces(bool keep = false)
        {
            _keep = keep;
        }

        // True when the plan has a place, nothing is changed
        public static bool Any(List<Relation> relations)
        {
            var visitor = new RowStorePlaces(keep: true);
            for (int i = 0; i < relations.Count && !visitor._found; i++)
            {
                visitor.Visit(relations[i], null!);
            }
            return visitor._found;
        }

        // Takes out every place without a store, true if any
        public static bool Remove(List<Relation> relations)
        {
            var visitor = new RowStorePlaces();
            for (int i = 0; i < relations.Count; i++)
            {
                relations[i] = visitor.Visit(relations[i], null!);
            }
            return visitor._found;
        }

        // Puts each place behind its relation, the place's input
        public static void Insert(List<Relation> relations, List<(Relation Target, StoreDataColumnsRelation Place)> places)
        {
            if (places.Count == 0)
            {
                return;
            }
            var visitor = new RowStorePlaces(keep: true);
            foreach (var (target, place) in places)
            {
                visitor._insert.Add(target, place);
            }
            for (int i = 0; i < relations.Count; i++)
            {
                relations[i] = visitor.Visit(relations[i], null!);
            }
        }

        // Every relation of the plan, parents first, in a fixed order
        public static List<Relation> Walk(List<Relation> relations)
        {
            var visitor = new RowStorePlaces(keep: true) { _walk = new List<Relation>() };
            for (int i = 0; i < relations.Count; i++)
            {
                visitor.Visit(relations[i], null!);
            }
            return visitor._walk;
        }

        private List<Relation>? _walk;

        // Takes these places out again, their inputs stand where they stood
        public static void Take(List<Relation> relations, List<StoreDataColumnsRelation> places)
        {
            var visitor = new RowStorePlaces(keep: true);
            visitor._take.UnionWith(places);
            for (int i = 0; i < relations.Count; i++)
            {
                relations[i] = visitor.Visit(relations[i], null!);
            }
        }

        private readonly Dictionary<Relation, StoreDataColumnsRelation> _insert = new Dictionary<Relation, StoreDataColumnsRelation>(ReferenceEqualityComparer.Instance);
        private readonly HashSet<Relation> _take = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

        public override Relation Visit(Relation relation, object state)
        {
            if (_take.Contains(relation))
            {
                return base.Visit(((StoreDataColumnsRelation)relation).Input, state);
            }
            _walk?.Add(relation);
            var visited = base.Visit(relation, state);
            if (_insert.TryGetValue(relation, out var place))
            {
                place.Input = visited;
                return place;
            }
            return visited;
        }

        // The place's input in its stead, with the place's emit
        public static Relation Without(StoreDataColumnsRelation place, Relation input)
        {
            if (!place.EmitSet)
            {
                return input;
            }
            return new ProjectRelation() { Input = input, Expressions = new List<Expression>(), Emit = place.Emit.ToList() };
        }

        public override Relation VisitStoreDataColumnsRelation(StoreDataColumnsRelation storeDataColumnsRelation, object state)
        {
            if (_keep)
            {
                _found |= storeDataColumnsRelation.RowStore == null;
                return base.VisitStoreDataColumnsRelation(storeDataColumnsRelation, state);
            }
            var input = Visit(storeDataColumnsRelation.Input, state);
            if (storeDataColumnsRelation.RowStore != null)
            {
                storeDataColumnsRelation.Input = input;
                return storeDataColumnsRelation;
            }
            _found = true;
            return Without(storeDataColumnsRelation, input);
        }
    }
}
