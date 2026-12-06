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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Exceptions;
using FlowtideDotNet.Core.Optimizer.EmitPushdown;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Hints;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Optimizer.ReadMerge
{
    /// <summary>
    /// Reads a table once however many places read it.
    /// The one read takes every column a place takes.
    /// Its filter is the OR of the places' filters.
    /// Each place filters and picks columns over a reference.
    /// </summary>
    internal static class ReadMergeOptimizer
    {
        public static Plan Optimize(Plan plan, IConnectorManager? connectorManager = null)
        {
            // Substream plans place relations in streams, left alone
            foreach (var relation in plan.Relations)
            {
                if (relation is SubStreamRootRelation)
                {
                    return plan;
                }
            }

            var collector = new ReadCollector();
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                // A read that is its own relation is shared already
                if (plan.Relations[i] is ReadRelation)
                {
                    continue;
                }
                collector.Visit(plan.Relations[i], null!);
            }

            var replacements = new Dictionary<ReadRelation, Relation>(ReferenceEqualityComparer.Instance);
            foreach (var group in Group(collector.Reads))
            {
                if (group.Count < 2)
                {
                    continue;
                }
                Merge(plan, group, replacements, connectorManager);
            }
            if (replacements.Count == 0)
            {
                return plan;
            }

            var replacer = new ReadReplacer(replacements);
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                plan.Relations[i] = replacer.Visit(plan.Relations[i], null!);
            }
            return plan;
        }

        // Reads of one table, alike but for columns and filter
        private static List<List<ReadRelation>> Group(List<ReadRelation> reads)
        {
            var groups = new List<List<ReadRelation>>();
            foreach (var read in reads)
            {
                if (!CanShare(read))
                {
                    continue;
                }
                List<ReadRelation>? found = null;
                foreach (var group in groups)
                {
                    if (SameSource(group[0], read) && TypesAgree(group, read))
                    {
                        found = group;
                        break;
                    }
                }
                if (found == null)
                {
                    found = new List<ReadRelation>();
                    groups.Add(found);
                }
                found.Add(read);
            }
            return groups;
        }

        private static bool CanShare(ReadRelation read)
        {
            if (read.RowStore != null || read.BaseSchema.Struct == null ||
                read.BaseSchema.Struct.Types.Count != read.BaseSchema.Names.Count)
            {
                return false;
            }
            // Columns are matched by their exact name
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var name in read.BaseSchema.Names)
            {
                if (!names.Add(name))
                {
                    return false;
                }
            }
            // Same answer per row from both, and booleans only
            return read.Filter == null || (IsBoolean(read.Filter) && !VolatileFinder.IsVolatile(read.Filter));
        }

        // The one read gets it when every place has it
        private const string WatermarkOutputMode = "WATERMARK_OUTPUT_MODE";

        private static bool SameSource(ReadRelation first, ReadRelation read)
        {
            // The exact name, part by part: sources may tell case apart
            if (!first.NamedTable.Names.SequenceEqual(read.NamedTable.Names, StringComparer.Ordinal))
            {
                return false;
            }
            // Every other hint tells the source how to read
            var left = first.Hint.Optimizations.Properties;
            var right = read.Hint.Optimizations.Properties;
            foreach (var property in left)
            {
                if (!IsWatermarkOutputMode(property.Key) &&
                    (!right.TryGetValue(property.Key, out var value) || !string.Equals(property.Value, value, StringComparison.OrdinalIgnoreCase)))
                {
                    return false;
                }
            }
            foreach (var property in right)
            {
                if (!IsWatermarkOutputMode(property.Key) && !left.ContainsKey(property.Key))
                {
                    return false;
                }
            }
            return true;
        }

        private static bool IsWatermarkOutputMode(string property)
        {
            return property.Equals(WatermarkOutputMode, StringComparison.OrdinalIgnoreCase);
        }

        private static Hint SharedHint(List<ReadRelation> group)
        {
            var hint = new Hint();
            foreach (var property in group[0].Hint.Optimizations.Properties)
            {
                if (!IsWatermarkOutputMode(property.Key))
                {
                    hint.Optimizations.Properties.Add(property.Key, property.Value);
                }
            }
            // A place without the mode waits for the watermark
            if (group[0].Hint.Optimizations.Properties.TryGetValue(WatermarkOutputMode, out var mode))
            {
                foreach (var read in group)
                {
                    if (!read.Hint.Optimizations.Properties.TryGetValue(WatermarkOutputMode, out var other) ||
                        !string.Equals(mode, other, StringComparison.OrdinalIgnoreCase))
                    {
                        return hint;
                    }
                }
                hint.Optimizations.Properties.Add(WatermarkOutputMode, mode);
            }
            return hint;
        }

        private static bool TypesAgree(List<ReadRelation> group, ReadRelation read)
        {
            for (int i = 0; i < read.BaseSchema.Names.Count; i++)
            {
                foreach (var member in group)
                {
                    int index = IndexOf(member.BaseSchema.Names, read.BaseSchema.Names[i]);
                    if (index >= 0 && !Equals(member.BaseSchema.Struct!.Types[index], read.BaseSchema.Struct!.Types[i]))
                    {
                        return false;
                    }
                }
            }
            return true;
        }

        // A filter takes any true value, OR only booleans
        private static bool IsBoolean(Expression filter)
        {
            switch (filter)
            {
                case BoolLiteral:
                case SingularOrListExpression:
                case MultiOrListExpression:
                    return true;
                case ScalarFunction function when function.ExtensionUrn == FunctionsBoolean.Urn:
                    return function.ExtensionName is FunctionsBoolean.And or FunctionsBoolean.Or or FunctionsBoolean.Not or FunctionsBoolean.Xor;
                case ScalarFunction function when function.ExtensionUrn == FunctionsComparison.Urn:
                    return function.ExtensionName is FunctionsComparison.Equal or FunctionsComparison.NotEqual
                        or FunctionsComparison.GreaterThan or FunctionsComparison.GreaterThanOrEqual
                        or FunctionsComparison.LessThan or FunctionsComparison.LessThanOrEqual
                        or FunctionsComparison.IsNotNull or FunctionsComparison.IsNull or FunctionsComparison.Between;
                default:
                    return false;
            }
        }

        private static int IndexOf(List<string> names, string name)
        {
            for (int i = 0; i < names.Count; i++)
            {
                if (names[i].Equals(name, StringComparison.Ordinal))
                {
                    return i;
                }
            }
            return -1;
        }

        private static void Merge(Plan plan, List<ReadRelation> group, Dictionary<ReadRelation, Relation> replacements, IConnectorManager? connectorManager)
        {
            // Every column a place takes, in the order the places come
            var names = new List<string>();
            var types = new List<SubstraitBaseType>();
            var mappings = new List<Dictionary<int, int>>(group.Count);
            foreach (var read in group)
            {
                var mapping = new Dictionary<int, int>();
                for (int i = 0; i < read.BaseSchema.Names.Count; i++)
                {
                    int index = IndexOf(names, read.BaseSchema.Names[i]);
                    if (index < 0)
                    {
                        index = names.Count;
                        names.Add(read.BaseSchema.Names[i]);
                        types.Add(read.BaseSchema.Struct!.Types[i]);
                    }
                    mapping.Add(i, index);
                }
                mappings.Add(mapping);
            }

            // Each place's filter over the shared columns
            var filters = new List<Expression?>(group.Count);
            for (int i = 0; i < group.Count; i++)
            {
                filters.Add(Remap(group[i].Filter, mappings[i]));
            }
            var shared = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = group[0].NamedTable.Names.ToList() },
                BaseSchema = new NamedStruct()
                {
                    Names = names,
                    Nullable = group[0].BaseSchema.Nullable,
                    Struct = new Struct() { Types = types }
                },
                Filter = AnyOf(filters),
                Hint = SharedHint(group),
                // A fixed output: a source may add key columns behind them
                Emit = Enumerable.Range(0, names.Count).ToList()
            };
            if (connectorManager != null && !SourceAgrees(connectorManager, shared, group))
            {
                return;
            }
            int relationId = plan.Relations.Count;
            plan.Relations.Add(shared);

            for (int i = 0; i < group.Count; i++)
            {
                var read = group[i];
                var emit = new List<int>(read.OutputLength);
                if (read.EmitSet)
                {
                    foreach (var column in read.Emit)
                    {
                        emit.Add(mappings[i][column]);
                    }
                }
                else
                {
                    for (int column = 0; column < read.BaseSchema.Names.Count; column++)
                    {
                        emit.Add(mappings[i][column]);
                    }
                }
                var reference = new ReferenceRelation()
                {
                    RelationId = relationId,
                    ReferenceOutputLength = names.Count
                };
                if (filters[i] != null && !Equals(filters[i], shared.Filter))
                {
                    // The shared read lets more through than this place asked for
                    replacements.Add(read, new FilterRelation()
                    {
                        Condition = filters[i]!,
                        Input = reference,
                        Emit = emit
                    });
                }
                else if (IsEveryColumnInOrder(emit, names.Count))
                {
                    replacements.Add(read, reference);
                }
                else
                {
                    replacements.Add(read, new ProjectRelation()
                    {
                        Expressions = [],
                        Input = reference,
                        Emit = emit
                    });
                }
            }
        }

        // The source knows what the shared filter costs it
        private static bool SourceAgrees(IConnectorManager connectorManager, ReadRelation shared, List<ReadRelation> group)
        {
            IConnectorSourceFactory factory;
            try
            {
                factory = connectorManager.GetSourceFactory(shared);
            }
            catch (FlowtideException)
            {
                // No source for the table: the build says so later
                return false;
            }
            // Copies: an answer must not change the plan
            return factory.CanShareRead(Detached(shared), group.Select(Detached).ToList());
        }

        private static ReadRelation Detached(ReadRelation read)
        {
            var copy = read.Copy();
            copy.Filter = read.Filter?.Clone();
            copy.Emit = read.Emit?.ToList();
            return copy;
        }

        private static Expression? Remap(Expression? filter, Dictionary<int, int> mapping)
        {
            if (filter == null)
            {
                return null;
            }
            // A copy: later steps change the two apart
            var copy = filter.Clone();
            new ExpressionFieldReplaceVisitor(mapping).Visit(copy, default);
            return copy;
        }

        // The rows any place wants, all if one has no filter
        private static Expression? AnyOf(List<Expression?> filters)
        {
            var distinct = new List<Expression>();
            foreach (var filter in filters)
            {
                if (filter == null)
                {
                    return null;
                }
                if (!distinct.Contains(filter))
                {
                    distinct.Add(filter.Clone());
                }
            }
            if (distinct.Count == 1)
            {
                return distinct[0];
            }
            return new ScalarFunction()
            {
                ExtensionUrn = FunctionsBoolean.Urn,
                ExtensionName = FunctionsBoolean.Or,
                Arguments = distinct
            };
        }

        private static bool IsEveryColumnInOrder(List<int> emit, int width)
        {
            if (emit.Count != width)
            {
                return false;
            }
            for (int i = 0; i < emit.Count; i++)
            {
                if (emit[i] != i)
                {
                    return false;
                }
            }
            return true;
        }

        private sealed class ReadCollector : OptimizerBaseVisitor
        {
            private readonly HashSet<ReadRelation> _seen = new HashSet<ReadRelation>(ReferenceEqualityComparer.Instance);

            public List<ReadRelation> Reads { get; } = new List<ReadRelation>();

            public override Relation VisitReadRelation(ReadRelation readRelation, object state)
            {
                // One object standing in two places is one read
                if (_seen.Add(readRelation))
                {
                    Reads.Add(readRelation);
                }
                return readRelation;
            }

            public override Relation VisitIterationRelation(IterationRelation iterationRelation, object state)
            {
                // Loop internals cannot use references, only visit the input
                if (iterationRelation.Input != null)
                {
                    Visit(iterationRelation.Input, state);
                }
                return iterationRelation;
            }
        }

        private sealed class ReadReplacer : OptimizerBaseVisitor
        {
            private readonly Dictionary<ReadRelation, Relation> _replacements;
            // The column picks this step put in a read's place
            private readonly HashSet<Relation> _placed = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

            public ReadReplacer(Dictionary<ReadRelation, Relation> replacements)
            {
                _replacements = replacements;
                foreach (var replacement in replacements.Values)
                {
                    if (replacement is ProjectRelation)
                    {
                        _placed.Add(replacement);
                    }
                }
            }

            public override Relation VisitReadRelation(ReadRelation readRelation, object state)
            {
                return _replacements.TryGetValue(readRelation, out var replacement) ? replacement : readRelation;
            }

            public override Relation VisitProjectRelation(ProjectRelation projectRelation, object state)
            {
                var result = base.VisitProjectRelation(projectRelation, state);
                // One pick of columns over the reference, not two
                if (projectRelation.Expressions.Count == 0 && projectRelation.EmitSet &&
                    projectRelation.Input is ProjectRelation picked && _placed.Contains(picked))
                {
                    var emit = new List<int>(projectRelation.Emit.Count);
                    foreach (var column in projectRelation.Emit)
                    {
                        emit.Add(picked.Emit![column]);
                    }
                    projectRelation.Emit = emit;
                    projectRelation.Input = picked.Input;
                }
                return result;
            }

            public override Relation VisitIterationRelation(IterationRelation iterationRelation, object state)
            {
                if (iterationRelation.Input != null)
                {
                    iterationRelation.Input = Visit(iterationRelation.Input, state);
                }
                return iterationRelation;
            }
        }

        private sealed class VolatileFinder : ExpressionVisitor<object, object?>
        {
            private bool _found;

            public static bool IsVolatile(Expression expression)
            {
                var finder = new VolatileFinder();
                finder.Visit(expression, default);
                return finder._found;
            }

            public override object? VisitScalarFunction(ScalarFunction scalarFunction, object? state)
            {
                if (scalarFunction.ExtensionName == FunctionsDatetime.GetTimestamp)
                {
                    _found = true;
                }
                return base.VisitScalarFunction(scalarFunction, state);
            }
        }
    }
}
