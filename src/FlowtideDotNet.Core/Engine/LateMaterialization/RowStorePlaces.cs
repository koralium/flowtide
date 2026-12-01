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
