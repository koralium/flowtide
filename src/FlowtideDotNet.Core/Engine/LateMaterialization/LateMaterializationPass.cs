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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.IfThen;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    /// <summary>
    /// Places row stores on a plan's hosts.
    /// A fetch goes before the first reader of a stored column.
    /// Relations between them pass references on in place of the columns.
    /// </summary>
    internal sealed partial class LateMaterializationPass : OptimizerBaseVisitor
    {
        // A store keeping another store's reference, and where
        private sealed record Hop(string Store, int Stored, Hop? Next);

        // Where a column of the old plan is now
        private readonly struct Slot : IEquatable<Slot>
        {
            // The value's column, or the reference column when stored
            public readonly int Position;
            public readonly string? Store;
            public readonly int Stored;
            // Stores the reference itself sits in, outermost first.
            // The column at Position then holds the outermost store's references.
            public readonly Hop? Via;

            public Slot(int position)
            {
                Position = position;
                Store = null;
                Stored = -1;
                Via = null;
            }

            public Slot(int position, string store, int stored, Hop? via = null)
            {
                Position = position;
                Store = store;
                Stored = stored;
                Via = via;
            }

            // The same column behind the same stores, at another position
            public Slot At(int position)
            {
                return Store == null ? new Slot(position) : new Slot(position, Store, Stored, Via);
            }

            public bool Equals(Slot other)
            {
                return Position == other.Position && Store == other.Store && Stored == other.Stored && Equals(Via, other.Via);
            }
        }

        private sealed class Layout
        {
            public required Slot[] Slots { get; init; }
            public required int Length { get; init; }
        }

        // Columns a join of the same group above needs as values
        private sealed class GroupDemand
        {
            public required int Group { get; init; }
            public required bool[] Need { get; init; }
            // A condition of the group works on whole rows
            public bool Rows { get; init; }
        }

        // Finds the columns an expression reads
        private sealed class FieldReader : ExpressionVisitor<object?, object?>
        {
            private readonly IFunctionsRegister _functions;
            private readonly bool[] _need;

            public FieldReader(IFunctionsRegister functions, bool[] need)
            {
                _functions = functions;
                _need = need;
            }

            // True when the input's columns must stay where they are
            public bool Rows { get; private set; }

            public override object? VisitDirectFieldReference(DirectFieldReference directFieldReference, object? state)
            {
                if (directFieldReference.Root is RootReference &&
                    directFieldReference.ReferenceSegment is StructReferenceSegment segment &&
                    segment.Field >= 0 && segment.Field < _need.Length)
                {
                    _need[segment.Field] = true;
                }
                else
                {
                    Rows = true;
                }
                return base.VisitDirectFieldReference(directFieldReference, state);
            }

            public override object? VisitScalarFunction(ScalarFunction scalarFunction, object? state)
            {
                if (!_functions.TryGetColumnScalarFunction(scalarFunction.ExtensionUrn, scalarFunction.ExtensionName, out _))
                {
                    Rows = true;
                }
                return base.VisitScalarFunction(scalarFunction, state);
            }

            public override object? VisitSetPredicateExpression(SetPredicateExpression setPredicateExpression, object? state)
            {
                Rows = true;
                return base.VisitSetPredicateExpression(setPredicateExpression, state);
            }

            public override object? Visit(Expression expression, object? state)
            {
                // An expression the mover cannot copy keeps its input plain
                if (!FieldMover.Copies(expression))
                {
                    Rows = true;
                }
                return base.Visit(expression, state);
            }
        }

        // Copies an expression with its fields at their new positions.
        // Plans share expression objects, so nothing is changed in place.
        private sealed class FieldMover : ExpressionVisitor<Expression, object?>
        {
            private readonly Dictionary<int, int> _positions;

            public FieldMover(Dictionary<int, int> positions)
            {
                _positions = positions;
            }

            // True when Move can copy the expression and all inside it
            public static bool Copies(Expression? expression)
            {
                switch (expression)
                {
                    case null:
                    case DirectFieldReference:
                        return true;
                    case ArrayLiteral array:
                        return array.Expressions.All(Copies);
                    case StringLiteral:
                    case NumericLiteral:
                    case NullLiteral:
                    case BoolLiteral:
                    case BinaryLiteral:
                        return true;
                    case ScalarFunction function:
                        return function.Arguments.All(Copies);
                    case IfThenExpression ifThen:
                        return ifThen.Ifs.All(x => Copies(x.If) && Copies(x.Then)) && Copies(ifThen.Else);
                    case SingularOrListExpression singular:
                        return Copies(singular.Value) && singular.Options.All(Copies);
                    case MultiOrListExpression multi:
                        return multi.Value.All(Copies) && multi.Options.All(x => x.Fields.All(Copies));
                    case MapNestedExpression map:
                        return map.KeyValues.All(x => Copies(x.Key) && Copies(x.Value));
                    case ListNestedExpression list:
                        return list.Values.All(Copies);
                    case CastExpression cast:
                        return Copies(cast.Expression);
                    case StructExpression structExpression:
                        return structExpression.GetType() == typeof(StructExpression) && structExpression.Fields.All(Copies);
                    default:
                        return false;
                }
            }

            public Expression Move(Expression expression)
            {
                return Visit(expression, null) ?? throw new InvalidOperationException($"Late materialization cannot copy a {expression.GetType().Name}.");
            }

            private List<Expression> Move(List<Expression> expressions)
            {
                var moved = new List<Expression>(expressions.Count);
                for (int i = 0; i < expressions.Count; i++)
                {
                    moved.Add(Move(expressions[i]));
                }
                return moved;
            }

            public override Expression? VisitDirectFieldReference(DirectFieldReference directFieldReference, object? state)
            {
                if (directFieldReference.ReferenceSegment is not StructReferenceSegment segment || !_positions.TryGetValue(segment.Field, out var position))
                {
                    throw new InvalidOperationException("Late materialization left a column stored where an expression reads it.");
                }
                var moved = (StructReferenceSegment)segment.Clone();
                moved.Field = position;
                return new DirectFieldReference() { ReferenceSegment = moved, Root = directFieldReference.Root };
            }

            public override Expression? VisitStringLiteral(StringLiteral stringLiteral, object? state) => stringLiteral;

            public override Expression? VisitArrayLiteral(ArrayLiteral arrayLiteral, object? state)
            {
                return new ArrayLiteral() { Expressions = Move(arrayLiteral.Expressions) };
            }

            public override Expression? VisitNumericLiteral(NumericLiteral numericLiteral, object? state) => numericLiteral;

            public override Expression? VisitNullLiteral(NullLiteral nullLiteral, object? state) => nullLiteral;

            public override Expression? VisitBoolLiteral(BoolLiteral boolLiteral, object? state) => boolLiteral;

            public override Expression? VisitBinaryLiteral(BinaryLiteral binaryLiteral, object? state) => binaryLiteral;

            public override Expression? VisitScalarFunction(ScalarFunction scalarFunction, object? state)
            {
                return new ScalarFunction()
                {
                    ExtensionUrn = scalarFunction.ExtensionUrn,
                    ExtensionName = scalarFunction.ExtensionName,
                    Arguments = Move(scalarFunction.Arguments),
                    Options = scalarFunction.Options
                };
            }

            public override Expression? VisitIfThen(IfThenExpression ifThenExpression, object? state)
            {
                var ifs = new List<IfClause>(ifThenExpression.Ifs.Count);
                foreach (var clause in ifThenExpression.Ifs)
                {
                    ifs.Add(new IfClause() { If = Move(clause.If), Then = Move(clause.Then) });
                }
                return new IfThenExpression() { Ifs = ifs, Else = ifThenExpression.Else != null ? Move(ifThenExpression.Else) : null };
            }

            public override Expression? VisitSingularOrList(SingularOrListExpression singularOrList, object? state)
            {
                return new SingularOrListExpression() { Value = Move(singularOrList.Value), Options = Move(singularOrList.Options) };
            }

            public override Expression? VisitMultiOrList(MultiOrListExpression multiOrList, object? state)
            {
                var options = new List<OrListRecord>(multiOrList.Options.Count);
                foreach (var record in multiOrList.Options)
                {
                    options.Add(new OrListRecord() { Fields = Move(record.Fields) });
                }
                return new MultiOrListExpression() { Value = Move(multiOrList.Value), Options = options };
            }

            public override Expression? VisitMapNestedExpression(MapNestedExpression mapNestedExpression, object? state)
            {
                var pairs = new List<KeyValuePair<Expression, Expression>>(mapNestedExpression.KeyValues.Count);
                foreach (var pair in mapNestedExpression.KeyValues)
                {
                    pairs.Add(new KeyValuePair<Expression, Expression>(Move(pair.Key), Move(pair.Value)));
                }
                return new MapNestedExpression() { KeyValues = pairs };
            }

            public override Expression? VisitListNestedExpression(ListNestedExpression listNestedExpression, object? state)
            {
                return new ListNestedExpression() { Values = Move(listNestedExpression.Values) };
            }

            public override Expression? VisitCastExpression(CastExpression castExpression, object? state)
            {
                return new CastExpression() { Expression = Move(castExpression.Expression), Type = castExpression.Type };
            }

            public override Expression? VisitStructExpression(StructExpression structExpression, object? state)
            {
                if (structExpression.GetType() != typeof(StructExpression))
                {
                    throw new InvalidOperationException($"Late materialization cannot copy a {structExpression.GetType().Name}.");
                }
                return new StructExpression() { Fields = Move(structExpression.Fields) };
            }

            public override Expression? VisitSetPredicateExpression(SetPredicateExpression setPredicateExpression, object? state)
            {
                throw new InvalidOperationException("Late materialization cannot move the columns under a subquery.");
            }
        }

        // Finds the numbered relations that must give plain values
        private sealed class ReferenceScan : BaseRelationExpressionVisitor<object?>
        {
            private sealed class SubqueryVisitor : ExpressionVisitor<object?, object>
            {
                private readonly ReferenceScan _scan;

                public SubqueryVisitor(ReferenceScan scan)
                {
                    _scan = scan;
                }

                public override object? VisitSetPredicateExpression(SetPredicateExpression setPredicateExpression, object state)
                {
                    _scan._closed++;
                    _scan.Visit(setPredicateExpression.Relation, state);
                    _scan._closed--;
                    return base.VisitSetPredicateExpression(setPredicateExpression, state);
                }
            }

            private readonly SubqueryVisitor _subqueryVisitor;
            // Inside a loop or a subquery, not rewritten
            private int _closed;

            public ReferenceScan()
            {
                _subqueryVisitor = new SubqueryVisitor(this);
            }

            public override ExpressionVisitor<object?, object> Visitor => _subqueryVisitor;

            public HashSet<int> Referenced { get; } = new HashSet<int>();

            public HashSet<int> Exact { get; } = new HashSet<int>();

            private readonly HashSet<Relation> _seen = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

            // True when one relation object sits in two places
            public bool Shared { get; private set; }

            public override Relation Visit(Relation relation, object state)
            {
                if (!_seen.Add(relation))
                {
                    Shared = true;
                    return relation;
                }
                return base.Visit(relation, state);
            }

            private void Add(Relation reference, int relationId)
            {
                Referenced.Add(relationId);
                if (_closed > 0 || reference.EmitSet)
                {
                    Exact.Add(relationId);
                }
            }

            public override Relation VisitIterationRelation(IterationRelation iterationRelation, object state)
            {
                _closed++;
                var result = base.VisitIterationRelation(iterationRelation, state);
                _closed--;
                return result;
            }

            public override Relation VisitReferenceRelation(ReferenceRelation referenceRelation, object state)
            {
                Add(referenceRelation, referenceRelation.RelationId);
                return base.VisitReferenceRelation(referenceRelation, state);
            }

            public override Relation VisitStandardOutputExchangeReferenceRelation(StandardOutputExchangeReferenceRelation standardOutputExchangeReferenceRelation, object state)
            {
                Add(standardOutputExchangeReferenceRelation, standardOutputExchangeReferenceRelation.RelationId);
                return base.VisitStandardOutputExchangeReferenceRelation(standardOutputExchangeReferenceRelation, state);
            }
        }

        // Columns the reader above a union needs as values
        private sealed class ColumnDemand
        {
            public required bool[] Need { get; init; }
        }

        // State of a visit whose caller takes references
        private static readonly object Carry = new object();

        // A union fetches in its inputs what its reader needs,
        // a project hands the need on to one below it
        private static object Ask(Relation input, bool[]? need)
        {
            if (input is ProjectRelation || (input is SetRelation set && set.Operation == SetOperation.UnionAll))
            {
                return need != null ? new ColumnDemand() { Need = need } : null!;
            }
            if (input is StoreDataColumnsRelation { RowStore: null })
            {
                // A place leaves in the row what its reader needs
                var needed = need ?? new bool[input.OutputLength];
                if (need == null)
                {
                    Array.Fill(needed, true);
                }
                return new ColumnDemand() { Need = needed };
            }
            return Carry;
        }

        private readonly List<Relation> _relations;
        private readonly IConnectorManager? _connectorManager;
        private readonly IFunctionsRegister _functions;
        private readonly int _parallelism;
        // What each host may store, null for everything
        private readonly Dictionary<Relation, List<int>>? _selection;
        // Relations that get a store of their own, with the positions to store
        private readonly Dictionary<Relation, List<int>>? _own;
        // What each union may pass on, null for all it can
        private readonly Dictionary<Relation, List<int>>? _unions;
        // Grouping columns an aggregate groups on a reference, as analysed
        private readonly Dictionary<Relation, List<int>>? _groupKeys;
        private readonly Dictionary<Relation, Layout> _layouts = new Dictionary<Relation, Layout>(ReferenceEqualityComparer.Instance);
        // 0 not visited, 1 being visited, 2 done
        private readonly int[] _rootState;
        private readonly HashSet<int> _referenced;
        private readonly HashSet<int> _exactRoots;
        private int _loopDepth;
        // Places that hold only some of their columns
        private HashSet<Relation>? _narrowed;
        // Sources that host a content store, with the positions it holds
        private Dictionary<Relation, List<int>>? _contentStores;
        // Reads that host their content store, the place above builds none
        private readonly HashSet<Relation> _hostedReads = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
        private bool _underNormalization;
        private int _stores;
        // Column count of each own store, by name
        private readonly Dictionary<string, int> _ownStoreColumns = new Dictionary<string, int>(StringComparer.Ordinal);
        // Null columns of every union's inputs, read before the plan changes
        private readonly Dictionary<Relation, bool[][]> _unionNulls = new Dictionary<Relation, bool[][]>(ReferenceEqualityComparer.Instance);

        private sealed class UnionNullScan : OptimizerBaseVisitor
        {
            private readonly NullColumns _nulls;
            private readonly List<Relation> _relations;
            private readonly Dictionary<Relation, bool[][]> _found;
            private readonly HashSet<int> _visited = new HashSet<int>();

            public UnionNullScan(List<Relation> relations, Dictionary<Relation, bool[][]> found)
            {
                _nulls = new NullColumns(relations);
                _relations = relations;
                _found = found;
            }

            // A numbered relation is scanned before the relations that read it
            public void Root(int index)
            {
                if (index >= 0 && index < _relations.Count && _visited.Add(index))
                {
                    Visit(_relations[index], null!);
                }
            }

            public override Relation VisitReferenceRelation(ReferenceRelation referenceRelation, object state)
            {
                Root(referenceRelation.RelationId);
                return base.VisitReferenceRelation(referenceRelation, state);
            }

            public override Relation VisitSetRelation(SetRelation setRelation, object state)
            {
                // Inputs first: their answers are found before the depth limit
                var result = base.VisitSetRelation(setRelation, state);
                if (setRelation.Operation == SetOperation.UnionAll && !_found.ContainsKey(setRelation))
                {
                    var nulls = new bool[setRelation.Inputs.Count][];
                    for (int i = 0; i < nulls.Length; i++)
                    {
                        nulls[i] = _nulls.Of(setRelation.Inputs[i]);
                    }
                    _found.Add(setRelation, nulls);
                }
                return result;
            }
        }

        private LateMaterializationPass(List<Relation> relations, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, ReferenceScan scan, Dictionary<Relation, List<int>>? selection, Dictionary<Relation, List<int>>? own, Dictionary<Relation, List<int>>? unions, Dictionary<Relation, List<int>>? groupKeys)
        {
            _selection = selection;
            _unions = unions;
            _groupKeys = groupKeys;
            _own = own;
            _relations = relations;
            _connectorManager = connectorManager;
            _functions = functions;
            _parallelism = parallelism;
            _rootState = new int[relations.Count];
            _referenced = scan.Referenced;
            _exactRoots = scan.Exact;
        }

        // Rewrites the plan in place, returns the number of stores placed
        public static int Run(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, Dictionary<Relation, List<int>>? selection = null, Dictionary<Relation, List<int>>? own = null, Dictionary<Relation, List<int>>? unions = null, Dictionary<Relation, List<int>>? groupKeys = null, HashSet<Relation>? narrowed = null, Dictionary<Relation, List<int>>? contentStores = null)
        {
            if (RowStoreHostCollector.UsesRowStores(plan.Relations))
            {
                // Stores placed by hand are left as they are
                return 0;
            }
            var scan = new ReferenceScan();
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                scan.Visit(plan.Relations[i], null!);
            }
            if (scan.Shared)
            {
                // Rewritten in place, a shared relation would be rewritten twice
                return 0;
            }
            var pass = new LateMaterializationPass(plan.Relations, connectorManager, functions, parallelism, scan, selection, own, unions, groupKeys) { _narrowed = narrowed, _contentStores = contentStores };
            var nullScan = new UnionNullScan(plan.Relations, pass._unionNulls);
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                nullScan.Root(i);
            }
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                pass.Root(i);
            }
            return pass._stores;
        }

        private void Root(int index)
        {
            if (_rootState[index] != 0)
            {
                return;
            }
            _rootState[index] = 1;
            // A numbered relation is outside the loop reading it
            int loopDepth = _loopDepth;
            bool underNormalization = _underNormalization;
            _loopDepth = 0;
            _underNormalization = false;
            // Only a relation read through a reference can give references
            var relation = Visit(_relations[index], _referenced.Contains(index) && !_exactRoots.Contains(index) ? Carry : null!);
            if (_exactRoots.Contains(index))
            {
                if (relation is ExchangeRelation && Of(relation) != null)
                {
                    throw new InvalidOperationException($"Late materialization found exchange {index} reading its own output.");
                }
                // Found to read its own output while it was visited
                relation = Fetch(relation, null);
            }
            _loopDepth = loopDepth;
            _underNormalization = underNormalization;
            _relations[index] = relation;
            _rootState[index] = 2;
        }

        private bool PassesReferences(Relation relation)
        {
            switch (relation)
            {
                case AggregateRelation aggregate:
                    // One grouping set: it reads only what it uses
                    return _parallelism <= 1 && aggregate.Groupings != null && aggregate.Groupings.Count == 1;
                case ReadRelation:
                case NormalizationRelation:
                case FilterRelation:
                case ProjectRelation:
                case MergeJoinRelation:
                case ExchangeRelation:
                case ReferenceRelation:
                case StandardOutputExchangeReferenceRelation:
                    return true;
                case SetRelation set:
                    return set.Operation == SetOperation.UnionAll;
                default:
                    return false;
            }
        }

        // A null state asks for plain values, as before
        public override Relation Visit(Relation relation, object state)
        {
            if (_loopDepth > 0)
            {
                state = null!;
            }
            // Any other relation reads whole rows, its inputs give values
            var result = relation.Accept(this, PassesReferences(relation) ? state : null!);
            if (state == null)
            {
                return Fetch(result, null);
            }
            // Not hosted after all: built over the source's row store
            bool unhosted = _contentStores != null && relation is StoreDataColumnsRelation { RowStore: null } over && _contentStores.ContainsKey(over.Input) && !_hostedReads.Contains(over.Input);
            // An exchange stays the relation its readers point at
            if (_own != null && !(relation is StoreDataColumnsRelation { RowStore: null } placed && _hostedReads.Contains(placed.Input)) && CanStandAlone(relation) && (unhosted || result is not ReadRelation { RowStore: not null }) && result is not NormalizationRelation { RowStore: not null } && _own.TryGetValue(relation, out var positions))
            {
                // Admitted for a store of its own, placed right after it.
                // A place by hand also takes in the references passing it.
                bool[]? wanted = state is GroupDemand group ? group.Need : state is ColumnDemand asked ? asked.Need : null;
                // A narrowed place leaves the references that pass it
                result = Standalone(result, positions, relation is StoreDataColumnsRelation { RowStore: null } && !(_narrowed?.Contains(relation) ?? false), wanted);
            }
            if (state is GroupDemand demand)
            {
                return Fetch(result, demand.Need);
            }
            if (state is ColumnDemand columns)
            {
                return Fetch(result, columns.Need);
            }
            return result;
        }

        // A place gives way to its input, Visit adds the store
        public override Relation VisitStoreDataColumnsRelation(StoreDataColumnsRelation storeDataColumnsRelation, object state)
        {
            if (storeDataColumnsRelation.RowStore != null)
            {
                return base.VisitStoreDataColumnsRelation(storeDataColumnsRelation, null!);
            }
            // References pass a place, the store in Visit may keep them
            var input = Visit(storeDataColumnsRelation.Input, _loopDepth > 0 ? null! : Carry);
            var result = RowStorePlaces.Without(storeDataColumnsRelation, input);
            var layout = Of(input);
            if (layout != null && !ReferenceEquals(result, input))
            {
                ApplyEmit(result, layout.Slots, layout.Length);
            }
            return result;
        }

        public override Relation VisitIterationRelation(IterationRelation iterationRelation, object state)
        {
            _loopDepth++;
            var result = base.VisitIterationRelation(iterationRelation, null!);
            _loopDepth--;
            return result;
        }


        // Stores the given output positions of a relation behind one reference.
        // With references asked for, it also keeps the reference columns
        // that pass it, unless the reader needs a column behind one.
        private Relation Standalone(Relation relation, List<int> positions, bool references = false, bool[]? need = null)
        {
            var layout = Of(relation);
            int length = layout?.Length ?? relation.OutputLength;
            int count = layout?.Slots.Length ?? relation.OutputLength;
            var stored = new List<int>();
            foreach (var position in positions)
            {
                if (position < 0 || position >= count)
                {
                    continue;
                }
                var slot = layout != null ? layout.Slots[position] : new Slot(position);
                // A column behind another store's reference stays there
                if (slot.Store == null && !stored.Contains(slot.Position))
                {
                    stored.Add(slot.Position);
                }
            }
            // Reference columns that go into the store with the values
            var nested = new List<int>();
            for (int i = 0; i < count && references && layout != null; i++)
            {
                var slot = layout.Slots[i];
                if (slot.Store == null || nested.Contains(slot.Position))
                {
                    continue;
                }
                bool free = true;
                for (int k = 0; k < count && free; k++)
                {
                    // Read right away, its reference is better left in the row
                    free = layout.Slots[k].Store == null || layout.Slots[k].Position != slot.Position || need == null || k >= need.Length || !need[k];
                }
                if (free)
                {
                    nested.Add(slot.Position);
                }
            }
            // One reference alone would only be swapped for another
            if (stored.Count == 0 && nested.Count < 2)
            {
                nested.Clear();
            }
            stored.AddRange(nested);
            // Only a store of references may keep no column
            if (stored.Count == 0 || (stored.Count == length && nested.Count == 0))
            {
                return relation;
            }
            stored.Sort();
            var name = $"lm{_stores}_own";
            _stores++;
            _ownStoreColumns[name] = stored.Count;
            var store = new StoreDataColumnsRelation()
            {
                Input = relation,
                RowStore = new RowStoreDefinition() { Name = name, StoredColumns = stored }
            };
            int newLength = length - stored.Count + 1;
            var slots = new Slot[count];
            for (int i = 0; i < count; i++)
            {
                var old = layout != null ? layout.Slots[i] : new Slot(i);
                int index = stored.IndexOf(old.Position);
                if (index >= 0 && old.Store == null)
                {
                    slots[i] = new Slot(newLength - 1, name, index);
                    continue;
                }
                if (index >= 0)
                {
                    // Its reference is one of the stored columns now
                    slots[i] = new Slot(newLength - 1, old.Store!, old.Stored, new Hop(name, index, old.Via));
                    continue;
                }
                int before = 0;
                foreach (var column in stored)
                {
                    if (column < old.Position)
                    {
                        before++;
                    }
                }
                slots[i] = old.At(old.Position - before);
            }
            Register(store, slots, newLength);
            return store;
        }

        // A connector that cannot answer fails the build
        internal static T AskConnector<T>(string table, Func<T> ask)
        {
            try
            {
                return ask();
            }
            catch (Exception e) when (e is not Connectors.RowStoreKeyLookupException)
            {
                throw new Connectors.RowStoreKeyLookupException($"The connector of '{table}' could not say which columns are its keys for late materialization.", e);
            }
        }

        // The exact name, else the only one differing by case
        internal static int KeyColumn(List<string> names, string key)
        {
            int exact = names.IndexOf(key);
            if (exact >= 0)
            {
                return exact;
            }
            int found = -1;
            for (int i = 0; i < names.Count; i++)
            {
                if (names[i].Equals(key, StringComparison.OrdinalIgnoreCase))
                {
                    if (found >= 0)
                    {
                        return -1;
                    }
                    found = i;
                }
            }
            return found;
        }
        public override Relation VisitReadRelation(ReadRelation readRelation, object state)
        {
            if (_loopDepth > 0 || _underNormalization || _connectorManager == null || readRelation.NamedTable.DotSeperated == "__gettimestamp")
            {
                return readRelation;
            }
            var keyNames = AskConnector(readRelation.NamedTable.DotSeperated, () => _connectorManager.GetSourceFactory(readRelation).GetRowStoreKeyColumns(readRelation));
            if (keyNames == null)
            {
                return readRelation;
            }
            var keys = new List<int>();
            for (int i = 0; i < keyNames.Count; i++)
            {
                var keyName = keyNames[i];
                int column = KeyColumn(readRelation.BaseSchema.Names, keyName);
                if (column < 0)
                {
                    // A key outside the schema, its columns are not known
                    return readRelation;
                }
                keys.Add(column);
            }
            if (_contentStores != null && _contentStores.TryGetValue(readRelation, out var content) && HostBoth(readRelation, keys, content))
            {
                return readRelation;
            }
            readRelation.RowStore = Host(readRelation, readRelation.BaseSchema.Names.Count, keys, readRelation.NamedTable.DotSeperated);
            return readRelation;
        }

        // Both stores on one read, false if it cannot
        private bool HostBoth(ReadRelation read, List<int> keys, List<int> content)
        {
            if (OwnStoresOnlyForTests)
            {
                return false;
            }
            int length = read.OutputLengthWithoutRowStore;
            int Column(int position) => read.EmitSet ? read.Emit[position] : position;
            var contentColumns = new List<int>();
            foreach (var position in content)
            {
                // What the source refuses at start is not asked of it
                if (position < 0 || position >= length || keys.Contains(Column(position)) || contentColumns.Contains(Column(position)))
                {
                    return false;
                }
                contentColumns.Add(Column(position));
            }
            List<int>? admitted = null;
            bool rowStore = _selection == null || _selection.TryGetValue(read, out admitted);
            var stored = new List<int>();
            for (int i = 0; i < length; i++)
            {
                if (content.Contains(i))
                {
                    continue;
                }
                if (contentColumns.Contains(Column(i)))
                {
                    // A column is stored or sent, not both
                    return false;
                }
                if (rowStore && !keys.Contains(Column(i)) && (admitted == null || admitted.Contains(i)))
                {
                    stored.Add(i);
                }
            }
            if (content.Count == 0)
            {
                return false;
            }
            string table = read.NamedTable.DotSeperated;
            var contentName = $"lm{_stores}_{table}_content";
            _stores++;
            string? name = null;
            if (stored.Count > 0)
            {
                name = $"lm{_stores}_{table}";
                _stores++;
            }
            int keptCount = length - content.Count - stored.Count;
            var slots = new Slot[length];
            int kept = 0;
            for (int i = 0; i < length; i++)
            {
                int inContent = content.IndexOf(i);
                int inStored = stored.IndexOf(i);
                // The content reference stands before the row store's
                slots[i] = inContent >= 0 ? new Slot(keptCount, contentName, inContent) : inStored >= 0 ? new Slot(keptCount + 1, name!, inStored) : new Slot(kept++);
            }
            Register(read, slots, keptCount + 1 + (name != null ? 1 : 0));
            // Equal values, one reference: an aggregate may group on it
            _ownStoreColumns[contentName] = content.Count;
            _hostedReads.Add(read);
            read.ContentStore = new RowStoreDefinition() { Name = contentName, StoredColumns = content.ToList() };
            read.RowStore = name != null ? new RowStoreDefinition() { Name = name, StoredColumns = stored } : null;
            return true;
        }

        public override Relation VisitNormalizationRelation(NormalizationRelation normalizationRelation, object state)
        {
            bool before = _underNormalization;
            _underNormalization = true;
            normalizationRelation.Input = Visit(normalizationRelation.Input, null!);
            _underNormalization = before;
            if (_loopDepth == 0)
            {
                var name = normalizationRelation.Input is ReadRelation read ? read.NamedTable.DotSeperated : "normalization";
                normalizationRelation.RowStore = Host(normalizationRelation, normalizationRelation.Input.OutputLength, normalizationRelation.KeyIndex, name);
            }
            return normalizationRelation;
        }

        // Stores every output column that is not a key
        private static bool _ownStoresOnlyDefault;
        private static readonly AsyncLocal<bool?> _ownStoresOnlyHere = new AsyncLocal<bool?>();

        // Test switch: no hosted stores, so stores of their own take every place
        internal static bool OwnStoresOnlyForTests
        {
            get => _ownStoresOnlyHere.Value ?? _ownStoresOnlyDefault;
            // Set by one test, seen by that test only
            set => _ownStoresOnlyHere.Value = value;
        }

        // For a whole test run
        internal static void SetOwnStoresOnlyDefaultForTests(bool value)
        {
            _ownStoresOnlyDefault = value;
        }

        private RowStoreDefinition? Host(Relation relation, int columnCount, List<int> keys, string table)
        {
            if (OwnStoresOnlyForTests)
            {
                return null;
            }
            int length = relation.EmitSet ? relation.Emit.Count : columnCount;
            List<int>? admitted = null;
            if (_selection != null && !_selection.TryGetValue(relation, out admitted))
            {
                return null;
            }
            var stored = new List<int>();
            for (int i = 0; i < length; i++)
            {
                if (!keys.Contains(relation.EmitSet ? relation.Emit[i] : i) && (admitted == null || admitted.Contains(i)))
                {
                    stored.Add(i);
                }
            }
            if (stored.Count == 0)
            {
                return null;
            }
            var name = $"lm{_stores}_{table}";
            _stores++;
            var slots = new Slot[length];
            int kept = 0;
            for (int i = 0; i < length; i++)
            {
                int index = stored.IndexOf(i);
                slots[i] = index < 0 ? new Slot(kept++) : new Slot(length - stored.Count, name, index);
            }
            Register(relation, slots, length - stored.Count + 1);
            return new RowStoreDefinition() { Name = name, StoredColumns = stored };
        }

        public override Relation VisitReferenceRelation(ReferenceRelation referenceRelation, object state)
        {
            var layout = Target(referenceRelation.RelationId);
            if (layout != null)
            {
                referenceRelation.ReferenceOutputLength = layout.Length;
                Register(referenceRelation, layout.Slots, layout.Length);
            }
            return referenceRelation;
        }

        public override Relation VisitStandardOutputExchangeReferenceRelation(StandardOutputExchangeReferenceRelation standardOutputExchangeReferenceRelation, object state)
        {
            var layout = Target(standardOutputExchangeReferenceRelation.RelationId);
            if (layout != null)
            {
                standardOutputExchangeReferenceRelation.ReferenceOutputLength = layout.Length;
                Register(standardOutputExchangeReferenceRelation, layout.Slots, layout.Length);
            }
            return standardOutputExchangeReferenceRelation;
        }

        // A numbered relation's layout, null for plain values
        private Layout? Target(int relationId)
        {
            if (relationId < 0 || relationId >= _relations.Count)
            {
                return null;
            }
            if (_rootState[relationId] == 1)
            {
                // A relation that reads its own output gives values
                _exactRoots.Add(relationId);
                return null;
            }
            Root(relationId);
            return Of(_relations[relationId]);
        }

        public override Relation VisitExchangeRelation(ExchangeRelation exchangeRelation, object state)
        {
            int length = exchangeRelation.Input.OutputLength;
            // Asked for plain values, the exchange's input gives them
            bool passes = state != null && !exchangeRelation.EmitSet && exchangeRelation.ExchangeKind is ScatterExchangeKind or BroadcastExchangeKind;
            for (int i = 0; i < exchangeRelation.Targets.Count; i++)
            {
                passes &= exchangeRelation.Targets[i] is StandardOutputExchangeTarget;
            }
            bool[]? need = null;
            if (passes)
            {
                need = new bool[length];
                if (exchangeRelation.ExchangeKind is ScatterExchangeKind scatter)
                {
                    var reader = new FieldReader(_functions, need);
                    for (int i = 0; i < scatter.Fields.Count; i++)
                    {
                        reader.Visit(scatter.Fields[i], null);
                    }
                    if (reader.Rows)
                    {
                        need = null;
                    }
                }
            }
            // A union below fetches before its merge what is needed here
            var input = Fetch(Visit(exchangeRelation.Input, Ask(exchangeRelation.Input, need)), need);
            exchangeRelation.Input = input;
            var layout = Of(input);
            if (layout == null)
            {
                return exchangeRelation;
            }
            if (exchangeRelation.ExchangeKind is ScatterExchangeKind routed)
            {
                var mover = new FieldMover(Values(layout.Slots));
                var fields = new List<FieldReference>(routed.Fields.Count);
                for (int i = 0; i < routed.Fields.Count; i++)
                {
                    fields.Add((FieldReference)mover.Move(routed.Fields[i]));
                }
                exchangeRelation.ExchangeKind = new ScatterExchangeKind() { Fields = fields };
            }
            Register(exchangeRelation, layout.Slots, layout.Length);
            return exchangeRelation;
        }

        // Reads what it uses, groups on a whole store's reference
        public override Relation VisitAggregateRelation(AggregateRelation aggregateRelation, object state)
        {
            if (_loopDepth > 0 || _parallelism > 1 || aggregateRelation.Groupings == null || aggregateRelation.Groupings.Count != 1)
            {
                return base.VisitAggregateRelation(aggregateRelation, null!);
            }
            List<int>? planned = null;
            _groupKeys?.TryGetValue(aggregateRelation, out planned);
            var groupings = aggregateRelation.Groupings[0].GroupingExpressions;
            var need = new bool[aggregateRelation.Input.OutputLength];
            var reader = new FieldReader(_functions, need);
            for (int i = 0; i < groupings.Count; i++)
            {
                if (planned == null || !planned.Contains(i))
                {
                    reader.Visit(groupings[i], null);
                }
            }
            if (aggregateRelation.Measures != null)
            {
                foreach (var measure in aggregateRelation.Measures)
                {
                    foreach (var argument in measure.Measure.Arguments)
                    {
                        reader.Visit(argument, null);
                    }
                    if (measure.Filter != null)
                    {
                        reader.Visit(measure.Filter, null);
                    }
                }
            }
            var visited = Visit(aggregateRelation.Input, Ask(aggregateRelation.Input, reader.Rows ? null : need));
            var arrives = Of(visited);
            // Groupings that stay on a reference, by its column
            var grouped = new HashSet<int>();
            if (arrives != null && !reader.Rows && planned != null)
            {
                var ofReference = new Dictionary<int, HashSet<int>>();
                foreach (var index in planned)
                {
                    if (StoredField(groupings[index], arrives, need) is { } slot)
                    {
                        (ofReference.TryGetValue(slot.Position, out var columns) ? columns : ofReference[slot.Position] = new HashSet<int>()).Add(slot.Stored);
                    }
                }
                foreach (var index in planned)
                {
                    if (StoredField(groupings[index], arrives, need) is not { } slot)
                    {
                        // Behind a nested reference, or a value: read as it is
                        reader.Visit(groupings[index], null);
                        continue;
                    }
                    // Part of a store: two references could be one group
                    if (_ownStoreColumns.TryGetValue(slot.Store!, out var held) && ofReference[slot.Position].Count == held)
                    {
                        grouped.Add(index);
                    }
                    else
                    {
                        need[((StructReferenceSegment)((DirectFieldReference)groupings[index]).ReferenceSegment).Field] = true;
                    }
                }
            }
            var input = Fetch(visited, reader.Rows ? null : need);
            aggregateRelation.Input = input;
            var layout = Of(input);
            if (layout == null)
            {
                // No store was placed under it, it groups on values
                return aggregateRelation;
            }
            var mover = new FieldMover(Values(layout.Slots));
            int measures = aggregateRelation.Measures?.Count ?? 0;
            var slots = new Slot[groupings.Count + measures];
            var values = new List<Expression>();
            var onReference = new List<(int Grouping, Slot Slot)>();
            for (int i = 0; i < groupings.Count; i++)
            {
                if (grouped.Contains(i))
                {
                    onReference.Add((i, layout.Slots[((StructReferenceSegment)((DirectFieldReference)groupings[i]).ReferenceSegment).Field]));
                    continue;
                }
                slots[i] = new Slot(values.Count);
                values.Add(mover.Move(groupings[i]));
            }
            // One group column per reference, behind the value columns
            var references = new Dictionary<int, int>();
            foreach (var (grouping, slot) in onReference)
            {
                if (!references.TryGetValue(slot.Position, out var column))
                {
                    column = values.Count;
                    references.Add(slot.Position, column);
                    values.Add(new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = slot.Position } });
                }
                slots[grouping] = slot.At(column);
            }
            // New objects: a plan may share the old ones
            aggregateRelation.Groupings = [new AggregateGrouping() { GroupingExpressions = values }];
            if (measures > 0)
            {
                var moved = new List<AggregateMeasure>(measures);
                for (int i = 0; i < measures; i++)
                {
                    var measure = aggregateRelation.Measures![i];
                    moved.Add(new AggregateMeasure()
                    {
                        Measure = new AggregateFunction()
                        {
                            ExtensionUrn = measure.Measure.ExtensionUrn,
                            ExtensionName = measure.Measure.ExtensionName,
                            Arguments = measure.Measure.Arguments.Select(mover.Move).ToList(),
                            Options = measure.Measure.Options,
                            OutputType = measure.Measure.OutputType
                        },
                        Filter = measure.Filter != null ? mover.Move(measure.Filter) : null
                    });
                    slots[groupings.Count + i] = new Slot(values.Count + i);
                }
                aggregateRelation.Measures = moved;
            }
            ApplyEmit(aggregateRelation, slots, values.Count + measures);
            return aggregateRelation;
        }

        // The slot of a grouping that names an own store's column
        private static Slot? StoredField(Expression grouping, Layout arrives, bool[] need)
        {
            if (grouping is DirectFieldReference { ReferenceSegment: StructReferenceSegment { Child: null } field } && !need[field.Field] && arrives.Slots[field.Field] is { Store: not null, Via: null } slot)
            {
                return slot;
            }
            return null;
        }

        public override Relation VisitFilterRelation(FilterRelation filterRelation, object state)
        {
            var need = new bool[filterRelation.Input.OutputLength];
            var reader = new FieldReader(_functions, need);
            reader.Visit(filterRelation.Condition, null);
            object inputState = Ask(filterRelation.Input, reader.Rows ? null : need);
            if (state is GroupDemand demand && filterRelation.Input is MergeJoinRelation join && join.MultiJoinGroup == demand.Group)
            {
                // Nothing sits between a group's joins, the need goes down
                for (int i = 0; i < demand.Need.Length; i++)
                {
                    if (demand.Need[i])
                    {
                        need[filterRelation.EmitSet ? filterRelation.Emit[i] : i] = true;
                    }
                }
                if (reader.Rows || demand.Rows)
                {
                    Array.Fill(need, true);
                }
                inputState = new GroupDemand() { Group = demand.Group, Need = need, Rows = demand.Rows };
            }
            var input = Fetch(Visit(filterRelation.Input, inputState), reader.Rows ? null : need);
            filterRelation.Input = input;
            var layout = Of(input);
            if (layout != null)
            {
                filterRelation.Condition = new FieldMover(Values(layout.Slots)).Move(filterRelation.Condition);
                ApplyEmit(filterRelation, layout.Slots, layout.Length);
            }
            return filterRelation;
        }

        // A plain field reference, it can pass a reference on
        private static bool IsPlain(Expression expression, int inputLength, out int field)
        {
            if (expression is DirectFieldReference direct &&
                direct.Root is RootReference &&
                direct.ReferenceSegment is StructReferenceSegment segment &&
                segment.Child == null &&
                segment.Field >= 0 && segment.Field < inputLength)
            {
                field = segment.Field;
                return true;
            }
            field = -1;
            return false;
        }

        public override Relation VisitProjectRelation(ProjectRelation projectRelation, object state)
        {
            int inputLength = projectRelation.Input.OutputLength;
            var need = new bool[inputLength];
            var reader = new FieldReader(_functions, need);
            for (int i = 0; i < projectRelation.Expressions.Count; i++)
            {
                if (!IsPlain(projectRelation.Expressions[i], inputLength, out _))
                {
                    reader.Visit(projectRelation.Expressions[i], null);
                }
            }
            // A project drops no row: its reader's need is fetched
            // under it, where a union below does so in each partition
            bool passesDown = projectRelation.Input is ProjectRelation || projectRelation.Input is StoreDataColumnsRelation { RowStore: null } || (projectRelation.Input is SetRelation below && below.Operation == SetOperation.UnionAll);
            var down = need;
            if (passesDown && (state == null || state is ColumnDemand))
            {
                down = (bool[])need.Clone();
                int outputs = projectRelation.EmitSet ? projectRelation.Emit.Count : inputLength + projectRelation.Expressions.Count;
                for (int i = 0; i < outputs; i++)
                {
                    if (state is ColumnDemand asked && !asked.Need[i])
                    {
                        continue;
                    }
                    int column = projectRelation.EmitSet ? projectRelation.Emit[i] : i;
                    if (column < inputLength)
                    {
                        down[column] = true;
                    }
                    else if (IsPlain(projectRelation.Expressions[column - inputLength], inputLength, out var named))
                    {
                        down[named] = true;
                    }
                }
            }
            bool all = reader.Rows;
            var input = Fetch(Visit(projectRelation.Input, Ask(projectRelation.Input, all ? null : down)), all ? null : down);
            projectRelation.Input = input;
            var layout = Of(input);
            if (layout == null)
            {
                return projectRelation;
            }
            var replace = new FieldMover(Values(layout.Slots));
            var slots = new List<Slot>(layout.Slots);
            var kept = new List<Expression>();
            for (int i = 0; i < projectRelation.Expressions.Count; i++)
            {
                var expression = projectRelation.Expressions[i];
                if (IsPlain(expression, inputLength, out var field) && layout.Slots[field].Store != null)
                {
                    // The same stored column under a second position
                    slots.Add(layout.Slots[field]);
                    continue;
                }
                slots.Add(new Slot(layout.Length + kept.Count));
                kept.Add(replace.Move(expression));
            }
            projectRelation.Expressions = kept;
            ApplyEmit(projectRelation, slots.ToArray(), layout.Length + kept.Count);
            return projectRelation;
        }

        public override Relation VisitMergeJoinRelation(MergeJoinRelation mergeJoinRelation, object state)
        {
            int leftLength = mergeJoinRelation.Left.OutputLength;
            int rightLength = mergeJoinRelation.Right.OutputLength;
            var need = new bool[leftLength + rightLength];
            var reader = new FieldReader(_functions, need);
            for (int i = 0; i < mergeJoinRelation.LeftKeys.Count; i++)
            {
                reader.Visit(mergeJoinRelation.LeftKeys[i], null);
            }
            for (int i = 0; i < mergeJoinRelation.RightKeys.Count; i++)
            {
                reader.Visit(mergeJoinRelation.RightKeys[i], null);
            }
            if (mergeJoinRelation.PostJoinFilter != null)
            {
                reader.Visit(mergeJoinRelation.PostJoinFilter, null);
            }
            bool mark = mergeJoinRelation.Type == JoinType.LeftMark;
            bool rows = reader.Rows;
            if (state is GroupDemand demand && demand.Group == mergeJoinRelation.MultiJoinGroup)
            {
                rows |= demand.Rows;
                for (int i = 0; i < demand.Need.Length; i++)
                {
                    int column = mergeJoinRelation.EmitSet ? mergeJoinRelation.Emit[i] : i;
                    if (demand.Need[i] && (!mark || column < leftLength))
                    {
                        need[column] = true;
                    }
                }
            }
            else if (mergeJoinRelation.MultiJoinGroup != null)
            {
                // A multi join may move a condition to any input
                rows |= GroupReadsRows(mergeJoinRelation, mergeJoinRelation.MultiJoinGroup.Value);
            }
            // A plain join under builder parallelism partitions rows as row events
            if (rows || (mergeJoinRelation.MultiJoinGroup == null && _parallelism > 1))
            {
                Array.Fill(need, true);
            }
            mergeJoinRelation.Left = Side(mergeJoinRelation.Left, mergeJoinRelation.MultiJoinGroup, need.AsSpan(0, leftLength).ToArray(), rows);
            mergeJoinRelation.Right = Side(mergeJoinRelation.Right, mergeJoinRelation.MultiJoinGroup, need.AsSpan(leftLength, rightLength).ToArray(), rows);
            var left = Of(mergeJoinRelation.Left);
            var right = Of(mergeJoinRelation.Right);
            int leftNow = left != null ? left.Length : leftLength;
            int rightNow = right != null ? right.Length : rightLength;
            var both = new Slot[leftLength + rightLength];
            for (int i = 0; i < leftLength; i++)
            {
                both[i] = left != null ? left.Slots[i] : new Slot(i);
            }
            for (int i = 0; i < rightLength; i++)
            {
                var slot = right != null ? right.Slots[i] : new Slot(i);
                both[leftLength + i] = slot.At(leftNow + slot.Position);
            }
            if (left == null && right == null)
            {
                return mergeJoinRelation;
            }
            // Partitions of a join share key lists, each gets its own
            var replace = new FieldMover(Values(both));
            var leftKeys = new List<FieldReference>(mergeJoinRelation.LeftKeys.Count);
            for (int i = 0; i < mergeJoinRelation.LeftKeys.Count; i++)
            {
                leftKeys.Add((FieldReference)replace.Move(mergeJoinRelation.LeftKeys[i]));
            }
            var rightKeys = new List<FieldReference>(mergeJoinRelation.RightKeys.Count);
            for (int i = 0; i < mergeJoinRelation.RightKeys.Count; i++)
            {
                rightKeys.Add((FieldReference)replace.Move(mergeJoinRelation.RightKeys[i]));
            }
            mergeJoinRelation.LeftKeys = leftKeys;
            mergeJoinRelation.RightKeys = rightKeys;
            if (mergeJoinRelation.PostJoinFilter != null)
            {
                mergeJoinRelation.PostJoinFilter = replace.Move(mergeJoinRelation.PostJoinFilter);
            }
            if (mark)
            {
                // The mark is a value after the left columns
                var marked = new Slot[leftLength + 1];
                Array.Copy(both, marked, leftLength);
                marked[leftLength] = new Slot(leftNow);
                ApplyEmit(mergeJoinRelation, marked, leftNow + 1);
            }
            else
            {
                ApplyEmit(mergeJoinRelation, both, leftNow + rightNow);
            }
            return mergeJoinRelation;
        }

        // One input of a join with the needed columns as values
        private bool GroupReadsRows(Relation relation, int group)
        {
            if (relation is FilterRelation filter && filter.Input is MergeJoinRelation below && below.MultiJoinGroup == group)
            {
                var reader = new FieldReader(_functions, new bool[filter.Input.OutputLength]);
                reader.Visit(filter.Condition, null);
                return reader.Rows || GroupReadsRows(filter.Input, group);
            }
            if (relation is MergeJoinRelation join && join.MultiJoinGroup == group)
            {
                var reader = new FieldReader(_functions, new bool[join.Left.OutputLength + join.Right.OutputLength]);
                for (int i = 0; i < join.LeftKeys.Count; i++)
                {
                    reader.Visit(join.LeftKeys[i], null);
                }
                for (int i = 0; i < join.RightKeys.Count; i++)
                {
                    reader.Visit(join.RightKeys[i], null);
                }
                if (join.PostJoinFilter != null)
                {
                    reader.Visit(join.PostJoinFilter, null);
                }
                return reader.Rows || GroupReadsRows(join.Left, group) || GroupReadsRows(join.Right, group);
            }
            return false;
        }

        private Relation Side(Relation input, int? group, bool[] need, bool rows)
        {
            bool sameGroup = group != null &&
                ((input is MergeJoinRelation join && join.MultiJoinGroup == group) ||
                (input is FilterRelation filter && filter.Input is MergeJoinRelation below && below.MultiJoinGroup == group));
            if (sameGroup)
            {
                return Visit(input, new GroupDemand() { Group = group!.Value, Need = need, Rows = rows });
            }
            return Fetch(Visit(input, Ask(input, need)), need);
        }

        public override Relation VisitSetRelation(SetRelation setRelation, object state)
        {
            if (setRelation.Operation != SetOperation.UnionAll)
            {
                // Any other set operation compares whole rows
                return base.VisitSetRelation(setRelation, null!);
            }
            bool[]? need = null;
            if (state is ColumnDemand demand)
            {
                need = new bool[setRelation.Inputs[0].OutputLength];
                for (int i = 0; i < demand.Need.Length; i++)
                {
                    if (demand.Need[i])
                    {
                        need[setRelation.EmitSet ? setRelation.Emit[i] : i] = true;
                    }
                }
            }
            bool same = true;
            for (int i = 0; i < setRelation.Inputs.Count; i++)
            {
                // What the reader needs is fetched before the merge
                // A union inside this one fetches in its own inputs
                var input = setRelation.Inputs[i];
                setRelation.Inputs[i] = Visit(input, need != null ? Ask(input, need) : state == null ? Ask(input, null) : Carry);
                if (need != null)
                {
                    setRelation.Inputs[i] = Fetch(setRelation.Inputs[i], need);
                }
                same &= Same(Of(setRelation.Inputs[0]), Of(setRelation.Inputs[i]));
            }
            if (!same && state != null)
            {
                same = Align(setRelation) || Pad(setRelation);
            }
            // Values wanted above: each input fetches, partitions stay parallel
            if (!same || state == null)
            {
                // One fetch above could not read every input's column
                for (int i = 0; i < setRelation.Inputs.Count; i++)
                {
                    setRelation.Inputs[i] = Fetch(setRelation.Inputs[i], null);
                }
                return setRelation;
            }
            var layout = Of(setRelation.Inputs[0]);
            if (layout != null)
            {
                ApplyEmit(setRelation, layout.Slots, layout.Length);
            }
            return setRelation;
        }

        // Gives every input the first input's column order
        private bool Align(SetRelation setRelation)
        {
            var first = Of(setRelation.Inputs[0]);
            if (first == null)
            {
                return false;
            }
            var aligned = new List<List<int>?>();
            for (int i = 0; i < setRelation.Inputs.Count; i++)
            {
                var layout = Of(setRelation.Inputs[i]);
                if (layout == null || layout.Length != first.Length || layout.Slots.Length != first.Slots.Length)
                {
                    return false;
                }
                if (Same(first, layout))
                {
                    aligned.Add(null);
                    continue;
                }
                var emit = new int[first.Length];
                Array.Fill(emit, -1);
                for (int c = 0; c < first.Slots.Length; c++)
                {
                    var wanted = first.Slots[c];
                    var here = layout.Slots[c];
                    if (wanted.Store != here.Store || wanted.Stored != here.Stored || !Equals(wanted.Via, here.Via))
                    {
                        return false;
                    }
                    if (emit[wanted.Position] >= 0 && emit[wanted.Position] != here.Position)
                    {
                        return false;
                    }
                    emit[wanted.Position] = here.Position;
                }
                if (emit.Contains(-1))
                {
                    return false;
                }
                aligned.Add(emit.ToList());
            }
            for (int i = 0; i < aligned.Count; i++)
            {
                if (aligned[i] != null)
                {
                    var reordered = new ProjectRelation() { Input = setRelation.Inputs[i], Expressions = new List<Expression>(), Emit = aligned[i] };
                    Register(reordered, first.Slots, first.Length);
                    setRelation.Inputs[i] = reordered;
                }
            }
            return true;
        }

        // The store whose reference column a slot's row carries
        private static string? Carrier(Slot slot)
        {
            return slot.Via != null ? slot.Via.Store : slot.Store;
        }

        // An input without a store's columns gives a null reference
        private bool Pad(SetRelation setRelation)
        {
            if (!_unionNulls.TryGetValue(setRelation, out var nulls))
            {
                return false;
            }
            // The analysis decided what passes, the cost was counted for that
            List<int>? decided = null;
            if (_unions != null && !_unions.TryGetValue(setRelation, out decided))
            {
                return false;
            }
            int count = setRelation.Inputs.Count;
            var slots = new Slot[count][];
            for (int i = 0; i < count; i++)
            {
                slots[i] = SlotsOf(setRelation.Inputs[i]);
                if (slots[i].Length != nulls[i].Length || slots[i].Length != slots[0].Length)
                {
                    return false;
                }
            }
            int columns = slots[0].Length;
            // Behind any store: a source's, one of its own, or nested
            var stored = new bool[count][];
            for (int i = 0; i < count; i++)
            {
                stored[i] = new bool[columns];
                for (int c = 0; c < columns; c++)
                {
                    // A null column gives a null reference, stored or not
                    stored[i][c] = slots[i][c].Store != null && !nulls[i][c];
                }
            }
            // The stored column each position keeps, null for a value
            var wanted = new Slot?[columns];
            for (int c = 0; c < columns; c++)
            {
                bool kept = true;
                for (int i = 0; i < count; i++)
                {
                    var slot = slots[i][c];
                    if (stored[i][c])
                    {
                        // Two stored columns meeting here both give values
                        kept &= wanted[c] == null || (wanted[c]!.Value.Store == slot.Store && wanted[c]!.Value.Stored == slot.Stored && Equals(wanted[c]!.Value.Via, slot.Via));
                        wanted[c] ??= slot;
                    }
                }
                for (int i = 0; i < count && kept && wanted[c] != null; i++)
                {
                    kept = stored[i][c] || nulls[i][c];
                }
                if (!kept || (decided != null && !decided.Contains(c)))
                {
                    wanted[c] = null;
                }
            }
            // An input with a store's reference has all its columns here:
            // its reference would read a stored value for a null
            bool changed = true;
            while (changed)
            {
                changed = false;
                for (int i = 0; i < count; i++)
                {
                    var has = new HashSet<string>(StringComparer.Ordinal);
                    for (int c = 0; c < columns; c++)
                    {
                        if (wanted[c] != null && stored[i][c])
                        {
                            has.Add(Carrier(wanted[c]!.Value)!);
                        }
                    }
                    for (int c = 0; c < columns; c++)
                    {
                        if (wanted[c] != null && !stored[i][c] && has.Contains(Carrier(wanted[c]!.Value)!))
                        {
                            wanted[c] = null;
                            changed = true;
                        }
                    }
                }
            }
            if (!wanted.Any(x => x != null))
            {
                return false;
            }
            // Columns share a reference column when every input agrees
            var target = new Slot[columns];
            var placed = new Dictionary<string, int>(StringComparer.Ordinal);
            int length = 0;
            for (int c = 0; c < columns; c++)
            {
                if (wanted[c] == null)
                {
                    target[c] = new Slot(length++);
                    continue;
                }
                var key = new System.Text.StringBuilder(Carrier(wanted[c]!.Value));
                for (int i = 0; i < count; i++)
                {
                    key.Append('|').Append(stored[i][c] ? slots[i][c].Position : -1);
                }
                if (!placed.TryGetValue(key.ToString(), out var position))
                {
                    position = length++;
                    placed.Add(key.ToString(), position);
                }
                target[c] = new Slot(position, wanted[c]!.Value.Store!, wanted[c]!.Value.Stored, wanted[c]!.Value.Via);
            }
            for (int i = 0; i < count; i++)
            {
                var need = new bool[columns];
                bool fetch = false;
                for (int c = 0; c < columns; c++)
                {
                    // A stored column is read where the union gets a value
                    need[c] = slots[i][c].Store != null && target[c].Store == null;
                    fetch |= need[c];
                }
                var input = fetch ? Fetch(setRelation.Inputs[i], need) : setRelation.Inputs[i];
                var here = SlotsOf(input);
                int inputLength = input.OutputLength;
                var emit = new int[length];
                Array.Fill(emit, -1);
                var expressions = new List<Expression>();
                for (int c = 0; c < columns; c++)
                {
                    int position = target[c].Position;
                    if (target[c].Store == null || stored[i][c])
                    {
                        emit[position] = here[c].Position;
                    }
                    else if (emit[position] < 0)
                    {
                        // No row of the store here, its columns are null
                        emit[position] = inputLength + expressions.Count;
                        expressions.Add(new NullLiteral());
                    }
                }
                bool asIs = expressions.Count == 0 && inputLength == length;
                for (int p = 0; p < length && asIs; p++)
                {
                    asIs = emit[p] == p;
                }
                if (!asIs)
                {
                    input = new ProjectRelation() { Input = input, Expressions = expressions, Emit = emit.ToList() };
                }
                Register(input, target, length);
                setRelation.Inputs[i] = input;
            }
            return true;
        }

        // A relation's slots, plain values when it has no layout
        private Slot[] SlotsOf(Relation relation)
        {
            var layout = Of(relation);
            if (layout != null)
            {
                return layout.Slots;
            }
            var slots = new Slot[relation.OutputLength];
            for (int i = 0; i < slots.Length; i++)
            {
                slots[i] = new Slot(i);
            }
            return slots;
        }

        private static bool Same(Layout? first, Layout? other)
        {
            if (first == null || other == null)
            {
                return first == other;
            }
            return first.Length == other.Length && first.Slots.AsSpan().SequenceEqual(other.Slots);
        }

        public override Relation VisitWriteRelation(WriteRelation writeRelation, object state)
        {
            int length = writeRelation.Input.OutputLength;
            IReadOnlyList<int>? keys = null;
            if (_connectorManager != null && !writeRelation.EmitSet)
            {
                keys = AskConnector(writeRelation.NamedObject.DotSeperated, () => _connectorManager.GetSinkFactory(writeRelation).GetRowStoreFetchKeyColumns(writeRelation));
                if (keys != null && keys.Count == 0)
                {
                    keys = null;
                }
            }
            // The sink reads the rest itself, its keys come as values
            var need = new bool[length];
            for (int i = 0; keys != null && i < keys.Count; i++)
            {
                if (keys[i] >= 0 && keys[i] < length)
                {
                    need[keys[i]] = true;
                }
            }
            var input = Visit(writeRelation.Input, keys != null ? Ask(writeRelation.Input, need) : null!);
            if (keys != null)
            {
                input = Fetch(input, need);
            }
            writeRelation.Input = Fetch(input, null);
            return writeRelation;
        }

        private Layout? Of(Relation relation)
        {
            return _layouts.TryGetValue(relation, out var layout) ? layout : null;
        }

        // Old to new positions of the columns that hold values
        private static Dictionary<int, int> Values(Slot[] slots)
        {
            var values = new Dictionary<int, int>();
            for (int i = 0; i < slots.Length; i++)
            {
                if (slots[i].Store == null)
                {
                    values.Add(i, slots[i].Position);
                }
            }
            return values;
        }

        private void Register(Relation relation, Slot[] slots, int length)
        {
            bool plain = length == slots.Length;
            for (int i = 0; i < slots.Length && plain; i++)
            {
                plain = slots[i].Store == null && slots[i].Position == i;
            }
            if (plain)
            {
                _layouts.Remove(relation);
            }
            else
            {
                _layouts[relation] = new Layout() { Slots = slots, Length = length };
            }
        }

        // Rewrites a relation's emit, slots are per column before the emit
        private void ApplyEmit(Relation relation, Slot[] slots, int length)
        {
            if (!relation.EmitSet)
            {
                Register(relation, slots, length);
                return;
            }
            var emit = new List<int>();
            var emitted = new Slot[relation.Emit.Count];
            var references = new Dictionary<int, int>();
            for (int i = 0; i < emitted.Length; i++)
            {
                var slot = slots[relation.Emit[i]];
                if (slot.Store == null)
                {
                    emitted[i] = new Slot(emit.Count);
                    emit.Add(slot.Position);
                    continue;
                }
                if (!references.TryGetValue(slot.Position, out var reference))
                {
                    // One reference column serves every stored column emitted
                    reference = emit.Count;
                    references.Add(slot.Position, reference);
                    emit.Add(slot.Position);
                }
                emitted[i] = slot.At(reference);
            }
            relation.Emit = emit;
            Register(relation, emitted, emit.Count);
        }

        // One read of a store through a reference column
        private sealed class Read
        {
            // The column when it is one of the input's, else -1
            public int Column = -1;
            // The read whose column holds the references, with that stored index
            public Read? Parent;
            public int ParentStored;
            public required string Store;
            public readonly List<int> Columns = new List<int>();
        }

        // Reads stored columns back, all when need is null
        private Relation Fetch(Relation relation, bool[]? need)
        {
            var layout = Of(relation);
            if (layout == null)
            {
                return relation;
            }
            var slots = (Slot[])layout.Slots.Clone();
            // Parents come before the reads that follow their references
            var reads = new List<Read>();
            Read Reader(int column, Read? parent, int parentStored, string store, int stored)
            {
                var read = reads.Find(x => x.Column == column && ReferenceEquals(x.Parent, parent) && (parent == null || x.ParentStored == parentStored) && x.Store == store);
                if (read == null)
                {
                    read = new Read() { Column = column, Parent = parent, ParentStored = parentStored, Store = store };
                    reads.Add(read);
                }
                if (!read.Columns.Contains(stored))
                {
                    read.Columns.Add(stored);
                }
                return read;
            }
            var readOf = new Read?[slots.Length];
            bool storedLeft = false;
            for (int i = 0; i < slots.Length; i++)
            {
                if (slots[i].Store == null)
                {
                    continue;
                }
                if (need != null && !need[i])
                {
                    storedLeft = true;
                    continue;
                }
                // Through every store that keeps the reference, outermost first
                Read? parent = null;
                int parentStored = -1;
                for (var hop = slots[i].Via; hop != null; hop = hop.Next)
                {
                    parent = Reader(parent == null ? slots[i].Position : -1, parent, parentStored, hop.Store, hop.Stored);
                    parentStored = hop.Stored;
                }
                readOf[i] = Reader(parent == null ? slots[i].Position : -1, parent, parentStored, slots[i].Store!, slots[i].Stored);
            }
            if (reads.Count == 0)
            {
                if (need == null)
                {
                    throw new InvalidOperationException("Late materialization moved columns without storing one, the plan cannot be put back.");
                }
                return relation;
            }
            int length = layout.Length;
            var start = new Dictionary<Read, int>(ReferenceEqualityComparer.Instance);
            var fetches = new List<RowStoreFetch>();
            foreach (var read in reads)
            {
                start.Add(read, length);
                length += read.Columns.Count;
                int reference = read.Parent == null ? read.Column : start[read.Parent] + read.Parent.Columns.IndexOf(read.ParentStored);
                fetches.Add(new RowStoreFetch() { ReferenceColumn = reference, StoreName = read.Store, Columns = read.Columns });
            }
            var result = new FetchRequiredColumnsRelation() { Input = relation, Fetches = fetches };
            // A reference column nothing reads through is dropped
            var keep = new bool[layout.Length];
            Array.Fill(keep, true);
            foreach (var read in reads)
            {
                if (read.Parent == null)
                {
                    keep[read.Column] = false;
                }
            }
            for (int i = 0; i < slots.Length; i++)
            {
                if (slots[i].Store != null && need != null && !need[i])
                {
                    keep[slots[i].Position] = true;
                }
            }
            var emit = new List<int>();
            var moved = new int[layout.Length];
            for (int i = 0; i < layout.Length && storedLeft; i++)
            {
                moved[i] = emit.Count;
                if (keep[i])
                {
                    emit.Add(i);
                }
            }
            for (int i = 0; i < slots.Length; i++)
            {
                var read = readOf[i];
                int position = slots[i].Position;
                if (read != null)
                {
                    position = start[read] + read.Columns.IndexOf(slots[i].Stored);
                }
                if (!storedLeft)
                {
                    // Every column is a value again, in the order it had
                    emit.Add(position);
                    continue;
                }
                if (read != null)
                {
                    // Two names of one stored column each get a column
                    slots[i] = new Slot(emit.Count);
                    emit.Add(position);
                }
                else
                {
                    slots[i] = slots[i].At(moved[position]);
                }
            }
            bool asIs = emit.Count == length;
            for (int i = 0; i < emit.Count && asIs; i++)
            {
                asIs = emit[i] == i;
            }
            if (!asIs)
            {
                result.Emit = emit;
            }
            if (storedLeft)
            {
                Register(result, slots, emit.Count);
            }
            return result;
        }
    }
}
