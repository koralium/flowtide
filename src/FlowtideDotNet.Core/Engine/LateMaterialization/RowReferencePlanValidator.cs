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
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    // Checks at build where row references may go
    internal sealed class RowReferencePlanValidator : OptimizerBaseVisitor
    {
        // The first reference column an input gave
        private sealed class Frame
        {
            public string? StoreName { get; set; }

            public int Column { get; set; }
        }

        private readonly IReadOnlyList<Relation> _relations;
        private readonly NullColumns _nulls;
        private readonly Dictionary<string, Relation> _hosts;
        private readonly IFunctionsRegister _functions;
        private readonly int _parallelism;
        // The store behind each output column, null for a value
        private readonly Dictionary<Relation, string?[]> _columns = new Dictionary<Relation, string?[]>(ReferenceEqualityComparer.Instance);
        // Per store: the store each stored column refers into
        private readonly Dictionary<string, string?[]> _storedReferences = new Dictionary<string, string?[]>(StringComparer.Ordinal);
        private readonly HashSet<Relation> _visiting = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
        private readonly List<Frame> _stack = new List<Frame>();

        private RowReferencePlanValidator(IReadOnlyList<Relation> relations, Dictionary<string, Relation> hosts, IFunctionsRegister functions, int parallelism)
        {
            _relations = relations;
            _nulls = new NullColumns(relations);
            _hosts = hosts;
            _functions = functions;
            _parallelism = parallelism;
        }

        // Throws when a reference goes where it cannot be taken
        public static void Validate(IReadOnlyList<Relation> relations, IFunctionsRegister? functions = null, int parallelism = 1, bool columnStore = true)
        {
            var hosts = RowStoreHostCollector.Collect(relations);
            if (hosts.Count > 0 && !columnStore)
            {
                throw new InvalidOperationException("A plan with a row store needs the column store, the row operators cannot take row references.");
            }
            if (functions == null)
            {
                // Left out, the built-in functions are assumed
                var builtIn = new FunctionsRegister();
                BuiltinFunctions.RegisterFunctions(builtIn);
                functions = builtIn;
            }
            var validator = new RowReferencePlanValidator(relations, hosts, functions, parallelism);
            for (int i = 0; i < relations.Count; i++)
            {
                validator.Visit(relations[i], null!);
            }
        }

        public override Relation Visit(Relation relation, object state)
        {
            if (!_columns.TryGetValue(relation, out var columns))
            {
                if (!_visiting.Add(relation))
                {
                    // A loop reads its own output, checked where it is built
                    return relation;
                }
                _stack.Add(new Frame());
                base.Visit(relation, state);
                var frame = _stack[_stack.Count - 1];
                _stack.RemoveAt(_stack.Count - 1);
                columns = Columns(relation, frame);
                _columns.Add(relation, columns);
                _visiting.Remove(relation);
            }
            if (_stack.Count > 0)
            {
                var parent = _stack[_stack.Count - 1];
                for (int i = 0; i < columns.Length && parent.StoreName == null; i++)
                {
                    if (columns[i] != null)
                    {
                        parent.StoreName = columns[i];
                        parent.Column = i;
                    }
                }
            }
            return relation;
        }

        private string?[] Columns(Relation relation, Frame inputs)
        {
            switch (relation)
            {
                case ReadRelation read:
                    return ReadColumns(read);
                case NormalizationRelation normalization:
                    RefuseReferences(relation, inputs);
                    return HostColumns(normalization, normalization.RowStore, normalization.OutputLengthWithoutRowStore);
                case FetchRequiredColumnsRelation fetch:
                    return FetchColumns(fetch);
                case StoreDataColumnsRelation store:
                    return StoreColumns(store);
                case ReferenceRelation reference:
                    return ReferenceColumns(reference);
                case FilterRelation filter:
                    return FilterColumns(filter);
                case ProjectRelation project:
                    return ProjectColumns(project);
                case MergeJoinRelation join:
                    return JoinColumns(join);
                case ExchangeRelation exchange:
                    return ExchangeColumns(exchange);
                case StandardOutputExchangeReferenceRelation exchangeOutput:
                    return ExchangeOutputColumns(exchangeOutput);
                case SetRelation set when set.Operation == SetOperation.UnionAll:
                    return UnionColumns(set);
                case AggregateRelation aggregate when aggregate.Groupings != null && aggregate.Groupings.Count == 1:
                    return AggregateColumns(aggregate);
                case RootRelation root:
                    return _columns.TryGetValue(root.Input, out var rootInput) ? rootInput : new string?[root.Input.OutputLength];
                default:
                    RefuseReferences(relation, inputs);
                    return new string?[relation.OutputLength];
            }
        }

        private static void RefuseReferences(Relation relation, Frame inputs)
        {
            if (inputs.StoreName != null)
            {
                throw new InvalidOperationException(
                    $"A {Name(relation)} gets row references of row store '{inputs.StoreName}' in column {inputs.Column} of an input, it cannot take them. Read the stored columns with a fetch before it.");
            }
        }

        private string?[] Input(Relation input)
        {
            return _columns.TryGetValue(input, out var known) ? known : new string?[input.OutputLength];
        }

        private static bool HasReferences(string?[] columns)
        {
            for (int i = 0; i < columns.Length; i++)
            {
                if (columns[i] != null)
                {
                    return true;
                }
            }
            return false;
        }

        // A carrier passes references on and never reads them
        // Kept columns pass on, also other stores' references, the own reference comes last
        private string?[] StoreColumns(StoreDataColumnsRelation store)
        {
            var input = Input(store.Input);
            if (store.RowStore == null)
            {
                throw new InvalidOperationException("A store data columns relation has no row store. The stream builder places one or takes the relation out; a plan built by hand names the store and its columns.");
            }
            if (store.EmitSet)
            {
                throw new InvalidOperationException($"Row store '{store.RowStore.Name}' has an emit, a store of its own sends its kept columns and the reference.");
            }
            // Name and positions are checked as for a host
            HostColumns(store, store.RowStore, input.Length);
            var stored = store.RowStore.StoredColumns;
            // A stored reference is read back as a reference
            _storedReferences[store.RowStore.Name] = stored.Select(x => input[x]).ToArray();
            var columns = new string?[store.OutputLength];
            int at = 0;
            for (int i = 0; i < input.Length; i++)
            {
                if (!stored.Contains(i))
                {
                    columns[at++] = input[i];
                }
            }
            columns[at] = store.RowStore.Name;
            return columns;
        }

        private string?[] FilterColumns(FilterRelation filter)
        {
            var input = Input(filter.Input);
            if (!HasReferences(input))
            {
                return new string?[filter.OutputLength];
            }
            RowReferenceExpressionCheck.Check(filter, "condition", filter.Condition, input, _functions);
            return Emitted(filter, input);
        }

        // A group column may be a reference, as a plain field
        private string?[] AggregateColumns(AggregateRelation aggregate)
        {
            var input = Input(aggregate.Input);
            if (!HasReferences(input))
            {
                return new string?[aggregate.OutputLength];
            }
            if (_parallelism > 1)
            {
                throw new InvalidOperationException(
                    "An aggregate gets row references and the stream runs with parallelism set on the builder, that groups rows as row events and a row reference cannot be one. Fetch the stored columns before the aggregate.");
            }
            var groupings = aggregate.Groupings![0].GroupingExpressions;
            int measures = aggregate.Measures?.Count ?? 0;
            var columns = new string?[groupings.Count + measures];
            for (int i = 0; i < groupings.Count; i++)
            {
                if (groupings[i] is DirectFieldReference { Root: RootReference } direct &&
                    direct.ReferenceSegment is StructReferenceSegment segment &&
                    segment.Child == null &&
                    segment.Field >= 0 && segment.Field < input.Length)
                {
                    if (input[segment.Field] is { } store)
                    {
                        if (!_storedReferences.TryGetValue(store, out var nested))
                        {
                            // A keyed store: equal values, a reference per row
                            throw new InvalidOperationException(
                                $"An aggregate groups on a reference of row store '{store}', which a source holds by its key: rows with equal values have different references there and would be separate groups. Fetch the stored columns before the aggregate, or group on a row store of the stream's own.");
                        }
                        if (nested.Any(x => x != null))
                        {
                            throw new InvalidOperationException(
                                $"An aggregate groups on a reference of row store '{store}', which holds references of another row store among its values: rows with equal values can have different references there and would be separate groups. Fetch the stored columns before the aggregate.");
                        }
                        // The operator then also sends its groups at a checkpoint
                        aggregate.Hint.Optimizations.Properties[LateMaterializationHints.GroupsOnReference] = "true";
                    }
                    // One group a stored row, the reference goes on
                    columns[i] = input[segment.Field];
                }
                else
                {
                    RowReferenceExpressionCheck.Check(aggregate, "groupings", groupings[i], input, _functions);
                }
            }
            for (int i = 0; i < measures; i++)
            {
                var measure = aggregate.Measures![i];
                foreach (var argument in measure.Measure.Arguments)
                {
                    RowReferenceExpressionCheck.Check(aggregate, "measures", argument, input, _functions);
                }
                if (measure.Filter != null)
                {
                    RowReferenceExpressionCheck.Check(aggregate, "measures", measure.Filter, input, _functions);
                }
            }
            return Emitted(aggregate, columns);
        }

        private string?[] ProjectColumns(ProjectRelation project)
        {
            var input = Input(project.Input);
            if (!HasReferences(input))
            {
                return new string?[project.OutputLength];
            }
            var columns = new string?[input.Length + project.Expressions.Count];
            Array.Copy(input, columns, input.Length);
            for (int i = 0; i < project.Expressions.Count; i++)
            {
                // A plain field reference gives the reference on
                if (project.Expressions[i] is DirectFieldReference direct &&
                    direct.ReferenceSegment is StructReferenceSegment segment &&
                    segment.Child == null &&
                    segment.Field >= 0 && segment.Field < input.Length)
                {
                    columns[input.Length + i] = input[segment.Field];
                }
                else
                {
                    RowReferenceExpressionCheck.Check(project, "expressions", project.Expressions[i], input, _functions);
                }
            }
            return Emitted(project, columns);
        }

        private string?[] JoinColumns(MergeJoinRelation join)
        {
            var left = Input(join.Left);
            var right = Input(join.Right);
            if (!HasReferences(left) && !HasReferences(right))
            {
                return new string?[join.OutputLength];
            }
            if (join.MultiJoinGroup == null && _parallelism > 1)
            {
                throw new InvalidOperationException(
                    "A merge join gets row references and the stream runs with parallelism set on the builder, that partitions rows as row events and a row reference cannot be one. Fetch the stored columns before the join, or parallelize in the plan with exchanges.");
            }
            var both = new string?[left.Length + right.Length];
            Array.Copy(left, both, left.Length);
            Array.Copy(right, 0, both, left.Length, right.Length);
            for (int i = 0; i < join.LeftKeys.Count; i++)
            {
                RowReferenceExpressionCheck.Check(join, "keys", join.LeftKeys[i], both, _functions);
            }
            for (int i = 0; i < join.RightKeys.Count; i++)
            {
                RowReferenceExpressionCheck.Check(join, "keys", join.RightKeys[i], both, _functions);
            }
            if (join.PostJoinFilter != null)
            {
                RowReferenceExpressionCheck.Check(join, "condition", join.PostJoinFilter, both, _functions);
            }
            if (join.Type == JoinType.LeftMark)
            {
                // The mark is a value
                var marked = new string?[left.Length + 1];
                Array.Copy(left, marked, left.Length);
                return Emitted(join, marked);
            }
            return Emitted(join, both);
        }

        private string?[] ExchangeColumns(ExchangeRelation exchange)
        {
            var input = Input(exchange.Input);
            if (!HasReferences(input))
            {
                return new string?[exchange.OutputLength];
            }
            for (int i = 0; i < exchange.Targets.Count; i++)
            {
                if (exchange.Targets[i] is not StandardOutputExchangeTarget)
                {
                    throw new InvalidOperationException(
                        $"An exchange gets row references of row store '{First(input, out var column)}' in column {column} and sends them out of the stream, a reference is only good next to its store. Fetch the stored columns before it.");
                }
            }
            if (exchange.ExchangeKind is ScatterExchangeKind scatter)
            {
                // Rows are routed on values, never on a reference
                for (int i = 0; i < scatter.Fields.Count; i++)
                {
                    RowReferenceExpressionCheck.Check(exchange, "scatter fields", scatter.Fields[i], input, _functions);
                }
            }
            else if (exchange.ExchangeKind is not BroadcastExchangeKind)
            {
                throw new InvalidOperationException(
                    $"An exchange of kind {exchange.ExchangeKind.Type} gets row references of row store '{First(input, out var column)}' in column {column}, only scatter and broadcast exchanges pass them on.");
            }
            // At run time an exchange sends its input as it is
            if (exchange.EmitSet)
            {
                throw new InvalidOperationException(
                    $"An exchange gets row references of row store '{First(input, out var column)}' in column {column} and has an emit, the emit is not applied when the stream runs.");
            }
            return input;
        }

        private string?[] ExchangeOutputColumns(StandardOutputExchangeReferenceRelation output)
        {
            if (output.RelationId < 0 || output.RelationId >= _relations.Count)
            {
                return new string?[output.OutputLength];
            }
            var columns = RootColumns(_relations[output.RelationId]);
            if (columns == null || !HasReferences(columns))
            {
                return new string?[output.OutputLength];
            }
            // At run time the exchange's output is linked as it is
            if (output.EmitSet)
            {
                throw new InvalidOperationException($"A reference to exchange {output.RelationId} has an emit and that exchange gives row references, the emit is not applied when the stream runs.");
            }
            if (output.ReferenceOutputLength != columns.Length)
            {
                throw new InvalidOperationException($"A reference to exchange {output.RelationId} says it has {output.ReferenceOutputLength} columns, the exchange gives {columns.Length} with its row references.");
            }
            return columns;
        }

        private string?[] UnionColumns(SetRelation set)
        {
            var first = Input(set.Inputs[0]);
            bool references = HasReferences(first);
            for (int i = 1; i < set.Inputs.Count; i++)
            {
                references |= HasReferences(Input(set.Inputs[i]));
            }
            if (!references)
            {
                return new string?[set.OutputLength];
            }
            // A null column stands for a null reference
            var columns = (string?[])first.Clone();
            var from = new int[columns.Length];
            for (int i = 1; i < set.Inputs.Count; i++)
            {
                var other = Input(set.Inputs[i]);
                for (int c = 0; c < columns.Length || c < other.Length; c++)
                {
                    var here = c < columns.Length ? columns[c] : null;
                    var there = c < other.Length ? other[c] : null;
                    if (here == there)
                    {
                        continue;
                    }
                    int values = here == null && c < columns.Length && there != null ? ValuesBefore(set, c, i) : -1;
                    if (here == null && c < columns.Length && there != null && values < 0)
                    {
                        columns[c] = there;
                        from[c] = i;
                        continue;
                    }
                    if (values >= 0)
                    {
                        from[c] = values;
                    }
                    if (there == null && c < other.Length && _nulls.IsNull(set.Inputs[i], c))
                    {
                        continue;
                    }
                    throw new InvalidOperationException(
                        $"A union gets {Describe(here)} in column {c} of input {(c < from.Length ? from[c] : 0)} and {Describe(there)} in column {c} of input {i}, one fetch must be able to read the column. Fetch the stored columns before the union.");
                }
            }
            return Emitted(set, columns);
        }

        // The first earlier input with values in the column, or -1
        private int ValuesBefore(SetRelation set, int column, int input)
        {
            for (int i = 0; i < input; i++)
            {
                if (!_nulls.IsNull(set.Inputs[i], column))
                {
                    return i;
                }
            }
            return -1;
        }

        private static string Describe(string? store)
        {
            return store == null ? "values" : $"row references of row store '{store}'";
        }

        private static string First(string?[] columns, out int column)
        {
            for (int i = 0; i < columns.Length; i++)
            {
                if (columns[i] != null)
                {
                    column = i;
                    return columns[i]!;
                }
            }
            column = -1;
            return "";
        }

        // Columns of a numbered relation, null inside a loop
        private string?[]? RootColumns(Relation target)
        {
            if (!_columns.TryGetValue(target, out var columns))
            {
                if (_visiting.Contains(target))
                {
                    return null;
                }
                // Visited as a root, not as this relation's input
                var stack = new List<Frame>(_stack);
                _stack.Clear();
                Visit(target, null!);
                _stack.AddRange(stack);
                columns = _columns[target];
            }
            return columns;
        }

        private static string Name(Relation relation)
        {
            var name = relation.GetType().Name;
            return name.EndsWith("Relation") ? name.Substring(0, name.Length - "Relation".Length) + " relation" : name;
        }

        // A read's row store and its content store
        private string?[] ReadColumns(ReadRelation read)
        {
            var content = read.ContentStore;
            if (content == null)
            {
                return HostColumns(read, read.RowStore, read.OutputLengthWithoutRowStore);
            }
            int length = read.OutputLengthWithoutRowStore;
            // Name and positions are checked as for a row store
            HostColumns(read, content, length, false);
            if (read.RowStore != null)
            {
                HostColumns(read, read.RowStore, length, false);
                if (read.RowStore.Name == content.Name)
                {
                    throw new InvalidOperationException($"The read of '{read.NamedTable.DotSeperated}' names its row store and its content store '{content.Name}' alike.");
                }
                foreach (var position in content.StoredColumns)
                {
                    if (read.RowStore.StoredColumns.Contains(position))
                    {
                        throw new InvalidOperationException($"Output column {position} of the read of '{read.NamedTable.DotSeperated}' is in row store '{read.RowStore.Name}' and in content store '{content.Name}'.");
                    }
                }
            }
            // The source refuses these at start, the plan is refused here
            var contentColumns = new List<int>();
            foreach (var position in content.StoredColumns)
            {
                int column = read.EmitSet ? read.Emit[position] : position;
                if (contentColumns.Contains(column))
                {
                    throw new InvalidOperationException($"Content store '{content.Name}' names the same column twice, at output column {position}.");
                }
                contentColumns.Add(column);
            }
            for (int i = 0; i < length; i++)
            {
                if (!content.StoredColumns.Contains(i) && contentColumns.Contains(read.EmitSet ? read.Emit[i] : i))
                {
                    throw new InvalidOperationException($"Output column {i} of the read of '{read.NamedTable.DotSeperated}' sends a column that content store '{content.Name}' holds, a column is stored or sent, not both.");
                }
            }
            // Equal values, one reference: grouped on as an own store
            _storedReferences[content.Name] = new string?[content.StoredColumns.Count];
            var columns = new string?[read.OutputLength];
            if (read.RowStore != null)
            {
                columns[columns.Length - 1] = read.RowStore.Name;
                columns[columns.Length - 2] = content.Name;
            }
            else
            {
                columns[columns.Length - 1] = content.Name;
            }
            return columns;
        }

        private static string?[] HostColumns(Relation relation, RowStoreDefinition? rowStore, int lengthWithoutStore, bool reference = true)
        {
            if (rowStore == null)
            {
                return new string?[relation.OutputLength];
            }
            if (string.IsNullOrEmpty(rowStore.Name))
            {
                throw new InvalidOperationException($"A {Name(relation)} has a row store without a name.");
            }
            if (rowStore.StoredColumns.Count == 0)
            {
                throw new InvalidOperationException($"Row store '{rowStore.Name}' stores no column.");
            }
            for (int i = 0; i < rowStore.StoredColumns.Count; i++)
            {
                int position = rowStore.StoredColumns[i];
                if (position < 0 || position >= lengthWithoutStore)
                {
                    throw new InvalidOperationException($"Row store '{rowStore.Name}' stores output column {position}, the relation has {lengthWithoutStore}.");
                }
                if (rowStore.StoredColumns.IndexOf(position) != i)
                {
                    throw new InvalidOperationException($"Row store '{rowStore.Name}' names output column {position} twice.");
                }
            }
            var columns = new string?[relation.OutputLength];
            if (reference)
            {
                columns[columns.Length - 1] = rowStore.Name;
            }
            return columns;
        }

        private string?[] FetchColumns(FetchRequiredColumnsRelation fetch)
        {
            var input = Input(fetch.Input);
            int length = input.Length;
            for (int i = 0; i < fetch.Fetches.Count; i++)
            {
                for (int k = 0; k < i; k++)
                {
                    if (fetch.Fetches[k].ReferenceColumn == fetch.Fetches[i].ReferenceColumn)
                    {
                        throw new InvalidOperationException($"Two fetches read through reference column {fetch.Fetches[i].ReferenceColumn}, name every column of a store in one fetch.");
                    }
                }
            }
            // Fetched columns hold values, or the references a store kept
            var read = new List<string?>();
            for (int f = 0; f < fetch.Fetches.Count; f++)
            {
                var store = fetch.Fetches[f];
                if (!_hosts.TryGetValue(store.StoreName, out var host))
                {
                    throw new InvalidOperationException($"A fetch reads from row store '{store.StoreName}', no relation of the plan hosts it.");
                }
                if (store.ReferenceColumn < 0)
                {
                    throw new InvalidOperationException($"A fetch from row store '{store.StoreName}' reads its references from column {store.ReferenceColumn}, the input has {input.Length}.");
                }
                // The reference comes from the input or from an earlier fetch
                string? references = fetch.ReferenceIsFetched(f, out int earlier, out int earlierColumn)
                    ? StoredReference(fetch.Fetches[earlier].StoreName, fetch.Fetches[earlier].Columns[earlierColumn])
                    : input[store.ReferenceColumn];
                if (references == null)
                {
                    throw new InvalidOperationException($"A fetch from row store '{store.StoreName}' reads its references from column {store.ReferenceColumn}, that column holds no row references.");
                }
                if (references != store.StoreName)
                {
                    throw new InvalidOperationException($"A fetch from row store '{store.StoreName}' reads its references from column {store.ReferenceColumn}, that column holds references of row store '{references}'.");
                }
                if (store.Columns.Count == 0)
                {
                    throw new InvalidOperationException($"A fetch from row store '{store.StoreName}' reads no column.");
                }
                int stored = RowStoreHostCollector.RowStoreOf(host, store.StoreName)!.StoredColumns.Count;
                foreach (var column in store.Columns)
                {
                    if (column < 0 || column >= stored)
                    {
                        throw new InvalidOperationException($"A fetch asks for stored column {column} of row store '{store.StoreName}', it stores {stored}.");
                    }
                    read.Add(StoredReference(store.StoreName, column));
                }
            }
            var columns = new string?[length + read.Count];
            Array.Copy(input, columns, input.Length);
            read.CopyTo(columns, length);
            return Emitted(fetch, columns);
        }

        private string? StoredReference(string store, int column)
        {
            return _storedReferences.TryGetValue(store, out var references) && column < references.Length ? references[column] : null;
        }

        private string?[] ReferenceColumns(ReferenceRelation reference)
        {
            if (reference.RelationId < 0 || reference.RelationId >= _relations.Count)
            {
                return new string?[reference.OutputLength];
            }
            var columns = RootColumns(_relations[reference.RelationId]);
            if (columns == null || !HasReferences(columns))
            {
                return new string?[reference.OutputLength];
            }
            // At run time the target's output is linked as it is
            if (reference.EmitSet)
            {
                throw new InvalidOperationException($"A reference to relation {reference.RelationId} has an emit and that relation gives row references, the emit is not applied when the stream runs.");
            }
            if (reference.ReferenceOutputLength != columns.Length)
            {
                throw new InvalidOperationException($"A reference to relation {reference.RelationId} says it has {reference.ReferenceOutputLength} columns, that relation gives {columns.Length} with its row references.");
            }
            return columns;
        }

        private static string?[] Emitted(Relation relation, string?[] columns)
        {
            if (!relation.EmitSet)
            {
                return columns;
            }
            var emitted = new string?[relation.Emit.Count];
            for (int i = 0; i < emitted.Length; i++)
            {
                int column = relation.Emit[i];
                if (column < 0 || column >= columns.Length)
                {
                    throw new InvalidOperationException($"A {Name(relation)} emits column {column}, it has {columns.Length}.");
                }
                emitted[i] = columns[column];
            }
            return emitted;
        }
    }
}
