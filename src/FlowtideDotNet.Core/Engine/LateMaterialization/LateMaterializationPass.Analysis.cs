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
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    internal sealed partial class LateMaterializationPass
    {
        // The constants of the cost model, bytes per row
        internal static class Cost
        {
            // A row reference, and the least a column counts
            public const int Reference = 8;
            // A column whose type is not known
            public const int UnknownWidth = 16;
            // Strings and binary, the values are not known
            public const int VariableWidth = 32;
            public const int NestedWidth = 48;
            // One read of a row through its reference
            public const int Fetch = 16;
            // A keyed host keeps a hash next to the reference
            public const int Hash = 8;
            // A keyed host reads the heap back when hashes meet
            public const int Verification = 8;
            // A store must save this much, unless the stream says otherwise
            public const int Threshold = 128;
            // Copies counted for a row joined to a growing table
            public const int Repeat = 1024;
        }

        // Where a column's values come from, counted along every path
        private sealed class Origin
        {
            public required Relation Producer { get; init; }
            public required int Position { get; init; }
            public required bool Host { get; init; }
            public required int Width { get; set; }
            // The host's own column behind this output position
            public int Column { get; init; } = -1;
            // Places holding its reference, by their share of rows
            public Dictionary<Relation, double> Held { get; } = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            // Places keeping a copy before a reader, by row share
            public Dictionary<Relation, double> Sites { get; } = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            public double Copies => Sites.Values.Sum();
            // The relations that read it back, by row share
            public Dictionary<Relation, double> Readers { get; } = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            // At a place: the stored column whose reference passes it
            public Origin? Inner { get; init; }
            // Read right behind its place, the reference stays in the row
            public bool Immediate { get; set; }
            // The place does not keep this reference after all
            public bool Left { get; set; }

            // Fetched behind a place: the column it was read from
            public Origin? From { get; init; }
            // Its column reaches the place twice, by either reference
            public bool Twice { get; set; }

            // The store whose reference this column sits behind
            public Relation Store
            {
                get
                {
                    var inner = Inner ?? this;
                    while (inner.Inner != null && inner.Left)
                    {
                        // A place that left the reference is no store
                        inner = inner.Inner;
                    }
                    return inner.Producer;
                }
            }
        }

        // Reads the plan and changes nothing
        private sealed class Analysis : Optimizer.OptimizerBaseVisitor
        {
            private readonly List<Relation> _relations;
            private readonly IConnectorManager? _connectorManager;
            private readonly IFunctionsRegister _functions;
            private readonly int _parallelism;
            private readonly HashSet<int> _referenced;
            private readonly HashSet<int> _exactRoots;
            private readonly Dictionary<Relation, Origin?[]> _origins = new Dictionary<Relation, Origin?[]>(ReferenceEqualityComparer.Instance);
            // A relation's part of the rows, less under a scatter
            private readonly Dictionary<Relation, double> _shares = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            private readonly int[] _rootState;
            private readonly NullColumns _nulls;
            // Per relation: its growth with the tables marked as fast growing
            private readonly Dictionary<Relation, Growth> _growth = new Dictionary<Relation, Growth>(ReferenceEqualityComparer.Instance);
            // Per relation: column sets that are unique in its rows
            private readonly Dictionary<Relation, IReadOnlyList<int[]>> _unique = new Dictionary<Relation, IReadOnlyList<int[]>>(ReferenceEqualityComparer.Instance);
            // Per union: the columns its inputs repeat where they give them
            private readonly Dictionary<Relation, HashSet<Origin>> _unionRepeated = new Dictionary<Relation, HashSet<Origin>>(ReferenceEqualityComparer.Instance);
            // Stands for a sink's key fetch, one per write
            private readonly Dictionary<Relation, Relation> _keyFetches = new Dictionary<Relation, Relation>(ReferenceEqualityComparer.Instance);
            // The relation a stand-in fetch sits on
            private readonly Dictionary<Relation, Relation> _standsFor = new Dictionary<Relation, Relation>(ReferenceEqualityComparer.Instance);
            // Stands for the fetch between an input and its join
            private readonly Dictionary<Relation, Relation> _sideFetches = new Dictionary<Relation, Relation>(ReferenceEqualityComparer.Instance);

            // The input may read stored columns itself, under its own fetch
            private Relation SideFetch(Relation input)
            {
                if (!_sideFetches.TryGetValue(input, out var fetch))
                {
                    fetch = new ReferenceRelation();
                    _sideFetches.Add(input, fetch);
                    _standsFor.Add(fetch, input);
                }
                return fetch;
            }
            // Inputs of the relation being read, innermost last
            private readonly List<List<Relation>> _inputs = new List<List<Relation>>();
            private int _loopDepth;
            private bool _underNormalization;
            // A sink reads the rest at upload, not right away
            private bool _atUpload;
            // Plain projections over a place, and that place
            private readonly Dictionary<Relation, HashSet<Relation>> _overPlace = new Dictionary<Relation, HashSet<Relation>>(ReferenceEqualityComparer.Instance);

            // Places the estimate tries, judged by what they save
            private readonly HashSet<Relation> _proposed;
            private readonly Dictionary<Relation, HashSet<int>> _narrow;
            // Sources tried without a store, their values are stored later
            private readonly HashSet<Relation> _without;
            // Columns a source keeps in its content store
            private readonly Dictionary<Relation, HashSet<int>> _content;
            // Columns that reach a join from both sides, as two references
            private readonly HashSet<Origin> _split = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
            // Relations a first look gave a store of their own
            private readonly HashSet<Relation> _own;
            // What the connectors answered, kept over the tries
            private readonly Dictionary<Relation, IReadOnlyList<string>?> _sourceKeys;
            private readonly Dictionary<Relation, IReadOnlyList<int>?> _sinkKeys;

            public Analysis(List<Relation> relations, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, ReferenceScan scan, Trial? trial = null)
            {
                _proposed = trial?.Proposed ?? new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                _narrow = trial?.Narrow ?? new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);
                _content = trial?.Content ?? new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);
                _without = trial?.Without ?? new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                _own = trial?.Own ?? new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                _sourceKeys = trial?.SourceKeys ?? new Dictionary<Relation, IReadOnlyList<string>?>(ReferenceEqualityComparer.Instance);
                _sinkKeys = trial?.SinkKeys ?? new Dictionary<Relation, IReadOnlyList<int>?>(ReferenceEqualityComparer.Instance);
                _relations = relations;
                _connectorManager = connectorManager;
                _functions = functions;
                _parallelism = parallelism;
                _referenced = scan.Referenced;
                _exactRoots = scan.Exact;
                _rootState = new int[relations.Count];
                _nulls = new NullColumns(relations);
            }

            // Every origin made, in plan order
            public List<Origin> All { get; } = new List<Origin>();

            // Tables the plan marks as fast growing
            public SortedSet<string> Growing { get; } = new SortedSet<string>(StringComparer.Ordinal);

            // Places by hand, and how many hosts' references pass
            public Dictionary<Relation, int> Places { get; } = new Dictionary<Relation, int>(ReferenceEqualityComparer.Instance);

            // Per place: the sources whose stored columns pass it
            public Dictionary<Relation, HashSet<Relation>> PlaceHosts { get; } = new Dictionary<Relation, HashSet<Relation>>(ReferenceEqualityComparer.Instance);

            // Relations whose rows a join or a sink keeps
            public List<Relation> Kept { get; } = new List<Relation>();

            public bool Proposed(Relation place) => _proposed.Contains(place);

            // An aggregate already groups on this place's reference
            public bool GroupsOn(Relation place) => _groupsOn.Contains(place);

            private readonly HashSet<Relation> _groupsOn = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

            // The plan has a union: own stores get a second look
            public bool HasUnion { get; private set; }

            // Each union can let one more wave of stores be admitted
            public int UnionCount { get; private set; }

            // The looks this result took besides its own
            public int Looks { get; set; }

            // Every relation's row width, summed: an analysis costs that
            public int Work => _origins.Values.Sum(x => x.Length);

            // The place's rows grow and something it stores repeats
            public bool Repeats(Relation place, IEnumerable<Origin> stored)
            {
                var growth = GrowthOf(place);
                return growth.Grows && stored.Any(growth.Repeated.Contains);
            }

            // Hosts under a place by hand store whatever it saves
            public HashSet<Relation> AskedHosts { get; } = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

            // Columns each union with null inputs passes on as references
            public Dictionary<Relation, List<int>> Unions { get; } = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);

            // Grouping columns each aggregate groups on a reference
            public Dictionary<Relation, List<int>> GroupKeys { get; } = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);

            // A place's columns that every aggregate reading it groups by
            public Dictionary<Relation, HashSet<int>> GroupedAt { get; } = new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);

            // A source's columns that every aggregate reading it groups by
            public Dictionary<Relation, HashSet<int>> GroupedHosts { get; } = new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);

            // Why the plan cannot be rewritten safely, if so
            public string? Mismatch { get; private set; }

            // Hosts in plan order: table, and if the heap adds a copy
            public List<(Relation Host, string Table, bool AddsCopy)> Hosts { get; } = new List<(Relation, string, bool)>();

            public void Root(int index)
            {
                if (_rootState[index] != 0)
                {
                    return;
                }
                _rootState[index] = 1;
                int loopDepth = _loopDepth;
                bool underNormalization = _underNormalization;
                _loopDepth = 0;
                _underNormalization = false;
                Visit(_relations[index], null!);
                if (!_referenced.Contains(index) || _exactRoots.Contains(index))
                {
                    // Nothing takes references from this relation
                    Read(_origins[_relations[index]], _relations[index], _relations[index]);
                }
                _loopDepth = loopDepth;
                _underNormalization = underNormalization;
                _rootState[index] = 2;
            }

            private Origin Make(Relation producer, int position, bool host, int width, int column = -1, Origin? inner = null, Origin? from = null)
            {
                var origin = new Origin() { Producer = producer, Position = position, Host = host, Width = width, Column = column, Inner = inner, From = from };
                All.Add(origin);
                return origin;
            }

            // A fresh origin per column: values a later store could defer
            private Origin?[] Fresh(Relation relation, int length)
            {
                var origins = new Origin?[length];
                for (int i = 0; i < length && _loopDepth == 0; i++)
                {
                    origins[i] = Make(relation, i, false, Cost.UnknownWidth);
                }
                return origins;
            }

            private double Share(Relation relation)
            {
                return _shares.TryGetValue(relation, out var share) ? share : 1;
            }

            // A row that stays is repeated in rows that grow
            private double Repeat(Origin origin, Relation rows)
            {
                return GrowthOf(rows).Repeated.Contains(origin) ? Cost.Repeat : 1;
            }

            // Read here: a deferred column is fetched in front
            private Origin? Read(Origin? origin, Relation reader, int position, Relation input)
            {
                if (origin == null)
                {
                    return null;
                }
                double share = Share(input) * Repeat(origin, input);
                // Counted for every origin, a store of its own pays fetches too
                origin.Readers[reader] = origin.Readers.TryGetValue(reader, out var before) ? before + share : share;
                for (var inner = origin.Inner; inner != null; inner = inner.Inner)
                {
                    // One more fetch for each store on the way
                    inner.Readers[reader] = inner.Readers.TryGetValue(reader, out var earlier) ? earlier + share : share;
                }
                if (origin.Inner != null && !_atUpload && (ReferenceEquals(input, origin.Producer) || (_overPlace.TryGetValue(input, out var under) && under.Contains(origin.Producer))))
                {
                    origin.Immediate = true;
                }
                // A stand-in is no place in the plan, its input is
                var producer = _standsFor.TryGetValue(reader, out var place) ? place : reader;
                // Read for a join behind its place, the column stays stored
                var from = FromPlace(origin) && ReferenceEquals(producer, origin.Producer) ? origin : null;
                return _loopDepth == 0 ? Make(producer, position, false, origin.Width, -1, null, from) : null;
            }

            // Every column of the input is read by the reader
            private void Read(Origin?[] origins, Relation reader, Relation input)
            {
                var seen = new Dictionary<Origin, Origin?>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < origins.Length; i++)
                {
                    var origin = origins[i];
                    if (origin != null && seen.TryGetValue(origin, out var first))
                    {
                        // A second name of one column is one read, fetched alike
                        origins[i] = Make(_standsFor.TryGetValue(reader, out var place) ? place : reader, i, false, origin.Width, -1, null, first?.From);
                        continue;
                    }
                    origins[i] = Read(origin, reader, i, input);
                    if (origin != null)
                    {
                        seen.Add(origin, origins[i]);
                    }
                }
            }

            private void Read(Origin?[] origins, bool[] need, Relation reader, Relation input)
            {
                var read = new Dictionary<Origin, Origin?>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < origins.Length; i++)
                {
                    var origin = origins[i];
                    if (origin == null || !need[i])
                    {
                        continue;
                    }
                    if (!read.TryGetValue(origin, out var after))
                    {
                        after = Read(origin, reader, i, input);
                        read.Add(origin, after);
                    }
                    origins[i] = after;
                }
                // Every name of a read column holds the value
                for (int i = 0; i < origins.Length; i++)
                {
                    if (origins[i] != null && read.TryGetValue(origins[i]!, out var after))
                    {
                        if (!need[i] && FromPlace(origins[i]!))
                        {
                            // A name not read stays behind its reference
                            continue;
                        }
                        origins[i] = after;
                    }
                }
            }

            // The input keeps one copy of every column carried past it
            private void Stored(Origin?[] origins, Relation input, Origin?[] before, double[] valued)
            {
                for (int i = 0; i < origins.Length; i++)
                {
                    // What the relation read itself is a value it keeps anyway.
                    // A second name of a column is the same copy.
                    if (ReferenceEquals(origins[i], before[i]))
                    {
                        if (origins[i] == null)
                        {
                            continue;
                        }
                        // The rows a sink keeps are its input's
                        var rows = input is WriteRelation write ? write.Input : input;
                        if (Kept.Count == 0 || !ReferenceEquals(Kept[Kept.Count - 1], rows))
                        {
                            Kept.Add(rows);
                        }
                        double repeat = Repeat(origins[i]!, rows);
                        double every = Share(rows);
                        // A value is saved only in the rows that hold one
                        double held = every * (i < valued.Length ? valued[i] : 1);
                        origins[i]!.Sites.TryAdd(input, held * repeat);
                        // A null reference takes its 8 bytes too
                        origins[i]!.Held.TryAdd(input, every * repeat);
                        for (var inner = origins[i]!.Inner; inner != null; inner = inner.Inner)
                        {
                            // Counted as without the place, the place takes the credit
                            inner.Sites.TryAdd(input, held * repeat);
                            inner.Held.TryAdd(input, every * repeat);
                        }
                    }
                }
            }

            private readonly Dictionary<Relation, double[]> _valued = new Dictionary<Relation, double[]>(ReferenceEqualityComparer.Instance);
            private readonly Dictionary<Relation, List<Relation>> _inputsOf = new Dictionary<Relation, List<Relation>>(ReferenceEqualityComparer.Instance);

            private static double[] Full(int length)
            {
                var full = new double[length];
                Array.Fill(full, 1);
                return full;
            }

            // The part of the rows that hold a value, by column
            private double[] Valued(Relation relation)
            {
                if (_loopDepth > 0)
                {
                    // Nothing is stored in a loop, its roots are unread
                    return Full(relation.OutputLength);
                }
                if (_valued.TryGetValue(relation, out var known))
                {
                    return known;
                }
                // A loop back to here counts every row
                _valued[relation] = Full(relation.OutputLength);
                double[]? values = null;
                // These give out their target's columns as they are
                bool emits = relation.EmitSet;
                switch (relation)
                {
                    case ReferenceRelation reference when reference.RelationId >= 0 && reference.RelationId < _relations.Count:
                        values = Reached(reference.RelationId);
                        emits = false;
                        break;
                    case StandardOutputExchangeReferenceRelation output when output.RelationId >= 0 && output.RelationId < _relations.Count:
                        values = Reached(output.RelationId);
                        emits = false;
                        break;
                    case SubStreamRootRelation root:
                        values = Valued(root.Input);
                        emits = false;
                        break;
                    case IterationRelation iteration:
                        // The loop's rows are not followed, its roots may be unread
                        values = Full(relation.OutputLength);
                        if (iteration.Input != null)
                        {
                            Array.Fill(values, Least(Valued(iteration.Input)));
                        }
                        emits = false;
                        break;
                    case SetRelation set when set.Operation == SetOperation.UnionAll && set.Inputs.Count > 0:
                        values = UnionValued(set);
                        break;
                    case MergeJoinRelation join:
                        values = JoinValued(join);
                        break;
                    case ProjectRelation project:
                        var input = Valued(project.Input);
                        values = new double[input.Length + project.Expressions.Count];
                        input.CopyTo(values, 0);
                        for (int i = 0; i < project.Expressions.Count; i++)
                        {
                            values[input.Length + i] = ExpressionValued(project.Expressions[i], input);
                        }
                        break;
                    case ConsistentPartitionWindowRelation window:
                        var windowed = Valued(window.Input);
                        values = new double[windowed.Length + window.WindowFunctions.Count];
                        windowed.CopyTo(values, 0);
                        // A function's result is not followed: the least of its input
                        Array.Fill(values, Least(windowed), windowed.Length, window.WindowFunctions.Count);
                        break;
                    case FilterRelation filter:
                        values = Valued(filter.Input);
                        break;
                    case NormalizationRelation normalization:
                        values = Valued(normalization.Input);
                        break;
                    case ExchangeRelation exchange:
                        values = Valued(exchange.Input);
                        break;
                    case StoreDataColumnsRelation place:
                        values = Valued(place.Input);
                        break;
                    case BufferRelation buffer:
                        values = Valued(buffer.Input);
                        break;
                    case SortRelation sort:
                        values = Valued(sort.Input);
                        break;
                    case CheckRelation check:
                        values = Valued(check.Input);
                        break;
                }
                if (values != null && emits && relation.Emit != null)
                {
                    var emitted = new double[relation.Emit.Count];
                    for (int i = 0; i < emitted.Length; i++)
                    {
                        emitted[i] = relation.Emit[i] >= 0 && relation.Emit[i] < values.Length ? values[relation.Emit[i]] : Least(values);
                    }
                    values = emitted;
                }
                if (values == null || values.Length != relation.OutputLength)
                {
                    // Not followed: no column is raised above the inputs' least
                    double least = 1;
                    if (_inputsOf.TryGetValue(relation, out var inputs))
                    {
                        foreach (var from in inputs)
                        {
                            least = Math.Min(least, Least(Valued(from)));
                        }
                    }
                    values = Full(relation.OutputLength);
                    Array.Fill(values, least);
                }
                _valued[relation] = values;
                return values;
            }

            // A numbered relation is read first, so its shares are known
            private double[]? Reached(int relationId)
            {
                Root(relationId);
                // Still being read: a cycle, not followed
                return _rootState[relationId] == 2 ? Valued(_relations[relationId]) : null;
            }

            private sealed class NullFinder : ExpressionVisitor<object?, object?>
            {
                public bool Found { get; private set; }

                public override object? VisitNullLiteral(Substrait.Expressions.Literals.NullLiteral nullLiteral, object? state)
                {
                    Found = true;
                    return null;
                }
            }

            private static double Least(double[] values)
            {
                double least = 1;
                foreach (var value in values)
                {
                    least = Math.Min(least, value);
                }
                return least;
            }

            // A cast keeps null; else the least of what is read
            private double ExpressionValued(Expression expression, double[] input)
            {
                switch (expression)
                {
                    case Substrait.Expressions.Literals.NullLiteral:
                        return 0;
                    case CastExpression cast:
                        return ExpressionValued(cast.Expression, input);
                    case DirectFieldReference { Root: RootReference, ReferenceSegment: StructReferenceSegment { Child: null } segment } when segment.Field >= 0 && segment.Field < input.Length:
                        return input[segment.Field];
                }
                var nulls = new NullFinder();
                nulls.Visit(expression, null);
                if (nulls.Found)
                {
                    // A null inside may make it null, counted as it does
                    return 0;
                }
                var need = Needed(input.Length, [expression]);
                if (need == null)
                {
                    return Least(input);
                }
                double least = 1;
                for (int i = 0; i < need.Length; i++)
                {
                    if (need[i])
                    {
                        least = Math.Min(least, input[i]);
                    }
                }
                return least;
            }

            // An input's rows with null there hold no value
            private double[] UnionValued(SetRelation set)
            {
                int length = Valued(set.Inputs[0]).Length;
                var rows = new double[length];
                double total = 0;
                foreach (var input in set.Inputs)
                {
                    double share = Share(input);
                    total += share;
                    var values = Valued(input);
                    var nulls = _nulls.Of(input);
                    for (int c = 0; c < length; c++)
                    {
                        bool isNull = c < nulls.Length && nulls[c];
                        rows[c] += isNull ? 0 : share * (c < values.Length ? values[c] : 1);
                    }
                }
                // The partitions come together again, as the share does
                total = Math.Min(1, total);
                for (int c = 0; c < length; c++)
                {
                    rows[c] = total > 0 ? Math.Min(1, Math.Min(1, rows[c]) / total) : 1;
                }
                return rows;
            }

            // A side is null where the other side's key is
            private double[] JoinValued(MergeJoinRelation join)
            {
                var left = Valued(join.Left);
                var right = Valued(join.Right);
                // A null key meets no comparison, equal or range
                double leftKeys = KeysValued(left, join.LeftKeys, 0);
                double rightKeys = KeysValued(right, join.RightKeys, left.Length);
                if (join.PostJoinFilter != null)
                {
                    // The filter decides a match as the keys do
                    var read = Needed(left.Length + right.Length, [join.PostJoinFilter]);
                    for (int i = 0; i < left.Length + right.Length; i++)
                    {
                        if (read != null && !read[i])
                        {
                            continue;
                        }
                        if (i < left.Length)
                        {
                            leftKeys = Math.Min(leftKeys, left[i]);
                        }
                        else
                        {
                            rightKeys = Math.Min(rightKeys, right[i - left.Length]);
                        }
                    }
                }
                if (join.Type == JoinType.LeftMark)
                {
                    var marked = new double[left.Length + 1];
                    left.CopyTo(marked, 0);
                    marked[left.Length] = 1;
                    return marked;
                }
                // An inner join drops those rows, counted as without values
                bool scaleLeft = join.Type is JoinType.Inner or JoinType.Right or JoinType.Outer;
                bool scaleRight = join.Type is JoinType.Inner or JoinType.Left or JoinType.Outer;
                var both = new double[left.Length + right.Length];
                for (int i = 0; i < left.Length; i++)
                {
                    both[i] = left[i] * (scaleLeft ? rightKeys : 1);
                }
                for (int i = 0; i < right.Length; i++)
                {
                    both[left.Length + i] = right[i] * (scaleRight ? leftKeys : 1);
                }
                return both;
            }

            private static double KeysValued(double[] values, List<FieldReference> keys, int offset)
            {
                double least = 1;
                foreach (var key in keys)
                {
                    if (key is DirectFieldReference { Root: RootReference, ReferenceSegment: StructReferenceSegment { Child: null } segment })
                    {
                        int field = segment.Field - offset;
                        if (field >= 0 && field < values.Length)
                        {
                            least = Math.Min(least, values[field]);
                        }
                    }
                }
                return least;
            }

            private static Origin?[] Emitted(Relation relation, Origin?[] origins)
            {
                if (!relation.EmitSet)
                {
                    return origins;
                }
                var emitted = new Origin?[relation.Emit.Count];
                for (int i = 0; i < emitted.Length; i++)
                {
                    emitted[i] = origins[relation.Emit[i]];
                }
                return emitted;
            }

            private Origin?[] Of(Relation relation)
            {
                return (Origin?[])_origins[relation].Clone();
            }

            // A relation's output columns, empty when it was not reached
            // A numbered relation whose readers need its plain values
            public bool ExactRoot(Relation relation)
            {
                foreach (var index in _exactRoots)
                {
                    if (index >= 0 && index < _relations.Count && ReferenceEquals(_relations[index], relation))
                    {
                        return true;
                    }
                }
                return false;
            }

            public Origin?[] OutputOf(Relation relation)
            {
                return _origins.TryGetValue(relation, out var origins) ? origins : Array.Empty<Origin?>();
            }

            public override Relation Visit(Relation relation, object state)
            {
                if (_inputs.Count > 0)
                {
                    _inputs[_inputs.Count - 1].Add(relation);
                }
                _inputs.Add(new List<Relation>());
                Origin?[] origins;
                switch (relation)
                {
                    case ReadRelation read:
                        origins = ReadOrigins(read);
                        break;
                    case NormalizationRelation normalization:
                        origins = NormalizationOrigins(normalization);
                        break;
                    case FilterRelation filter:
                        origins = FilterOrigins(filter, null);
                        break;
                    case ProjectRelation project:
                        origins = ProjectOrigins(project);
                        break;
                    case StoreDataColumnsRelation place when place.RowStore == null:
                        origins = PlaceOrigins(place);
                        break;
                    case MergeJoinRelation join:
                        origins = JoinOrigins(join);
                        break;
                    case ExchangeRelation exchange:
                        origins = ExchangeOrigins(exchange);
                        break;
                    case ReferenceRelation reference:
                        origins = Target(reference.RelationId, reference);
                        break;
                    case StandardOutputExchangeReferenceRelation output:
                        origins = Target(output.RelationId, output);
                        break;
                    case SetRelation set when set.Operation == SetOperation.UnionAll:
                        origins = UnionOrigins(set);
                        break;
                    case WriteRelation write:
                        origins = WriteOrigins(write);
                        break;
                    case AggregateRelation aggregate when aggregate.Groupings != null && aggregate.Groupings.Count == 1 && _parallelism <= 1 && _loopDepth == 0:
                        origins = AggregateOrigins(aggregate);
                        break;
                    default:
                        origins = OtherOrigins(relation);
                        break;
                }
                var inputs = _inputs[_inputs.Count - 1];
                _inputs.RemoveAt(_inputs.Count - 1);
                _origins[relation] = origins;
                if (relation is ReadRelation table && Marked(table))
                {
                    Growing.Add(table.NamedTable.DotSeperated);
                }
                _shares[relation] = ShareOf(relation, inputs);
                _inputsOf[relation] = inputs;
                return relation;
            }

            private static bool Marked(ReadRelation read)
            {
                return read.Hint.Optimizations.Properties.TryGetValue(LateMaterializationHints.FastGrowing, out var value) && string.Equals(value, bool.TrueString, StringComparison.OrdinalIgnoreCase);
            }

            // Whether rows grow with a marked table, what repeats
            private Growth GrowthOf(Relation relation)
            {
                if (_growth.TryGetValue(relation, out var known))
                {
                    return known;
                }
                // A loop back to this relation adds nothing
                _growth[relation] = Growth.None;
                var growth = Growth.None;
                switch (relation)
                {
                    case ReadRelation read:
                        growth = Marked(read) ? Growth.Growing : Growth.None;
                        break;
                    case ReferenceRelation reference:
                        growth = Numbered(reference.RelationId);
                        break;
                    case StandardOutputExchangeReferenceRelation output:
                        growth = Numbered(output.RelationId);
                        break;
                    case SubstreamExchangeReferenceRelation:
                    case PullExchangeReferenceRelation:
                        growth = Growth.Unknown;
                        break;
                    case MergeJoinRelation join:
                        growth = Joined(join.Left, join.Right, join.Type, join);
                        break;
                    case JoinRelation join:
                        growth = Joined(join.Left, join.Right, join.Type, null);
                        break;
                    case SetRelation set when set.Operation == SetOperation.UnionAll:
                        // Each input's rows are in the union once
                        bool grows = set.Inputs.Any(x => GrowthOf(x).Grows);
                        bool unseen = set.Inputs.Any(x => GrowthOf(x).Unseen);
                        _unionRepeated.TryGetValue(set, out var repeats);
                        if (grows || unseen)
                        {
                            growth = new Growth(grows, grows && repeats != null ? repeats : Growth.None.Repeated, unseen);
                        }
                        break;
                    case TableFunctionRelation function:
                        growth = function.Input != null ? GrowthOf(function.Input) : Growth.None;
                        break;
                    case NormalizationRelation normalization:
                        growth = GrowthOf(normalization.Input);
                        break;
                    case FilterRelation filter:
                        growth = GrowthOf(filter.Input);
                        break;
                    case ProjectRelation project:
                        growth = GrowthOf(project.Input);
                        break;
                    case ExchangeRelation exchange:
                        growth = GrowthOf(exchange.Input);
                        break;
                    case StoreDataColumnsRelation store:
                        growth = Behind(GrowthOf(store.Input), store);
                        break;
                    case FetchRequiredColumnsRelation fetch:
                        growth = GrowthOf(fetch.Input);
                        break;
                    case BufferRelation buffer:
                        growth = GrowthOf(buffer.Input);
                        break;
                    case ConsistentPartitionWindowRelation window:
                        growth = GrowthOf(window.Input);
                        break;
                    case SortRelation sort:
                        growth = GrowthOf(sort.Input);
                        break;
                    case CheckRelation check:
                        growth = GrowthOf(check.Input);
                        break;
                    case SubStreamRootRelation root:
                        growth = GrowthOf(root.Input);
                        break;
                    default:
                        // An aggregate, a top N and the like bound their rows
                        break;
                }
                growth = Carried(growth, relation);
                _growth[relation] = growth;
                return growth;
            }

            private Growth Numbered(int relationId)
            {
                return relationId >= 0 && relationId < _relations.Count ? GrowthOf(_relations[relationId]) : Growth.None;
            }

            // Repeated in front of a place, repeated behind it
            private Growth Behind(Growth growth, Relation place)
            {
                if (growth.Repeated.Count == 0 || !_origins.TryGetValue(place, out var origins))
                {
                    return growth;
                }
                var repeated = new HashSet<Origin>(growth.Repeated, ReferenceEqualityComparer.Instance);
                foreach (var origin in origins.Where(x => x?.Inner != null && growth.Repeated.Contains(x.Inner)))
                {
                    repeated.Add(origin!);
                }
                return new Growth(growth.Grows, repeated, growth.Unseen);
            }

            // Only what the relation still carries repeats in its rows
            private Growth Carried(Growth growth, Relation relation)
            {
                if (growth.Repeated.Count == 0 || !_origins.TryGetValue(relation, out var origins))
                {
                    return growth;
                }
                var carried = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                foreach (var origin in origins)
                {
                    if (origin != null && growth.Repeated.Contains(origin))
                    {
                        carried.Add(origin);
                    }
                }
                return carried.Count == growth.Repeated.Count ? growth : new Growth(growth.Grows, carried, growth.Unseen);
            }

            private Growth Joined(Relation left, Relation right, JoinType type, MergeJoinRelation? keys)
            {
                var first = GrowthOf(left);
                if (type == JoinType.LeftMark)
                {
                    // One row per left row, whatever the right has
                    return first;
                }
                var second = GrowthOf(right);
                var both = first.With(second);
                if (!both.Grows)
                {
                    return both;
                }
                var repeated = new HashSet<Origin>(both.Repeated, ReferenceEqualityComparer.Instance);
                // Joined on the growing side's key: one row each
                if (second.Grows && !(keys != null && Covers(right, Fields(keys, keys.RightKeys, left.OutputLength))))
                {
                    Stays(left, repeated);
                }
                if (first.Grows && !(keys != null && Covers(left, Fields(keys, keys.LeftKeys, 0))))
                {
                    Stays(right, repeated);
                }
                return new Growth(true, repeated, both.Unseen);
            }

            // The columns of one side that the join's keys name
            private static HashSet<int> Fields(MergeJoinRelation join, List<FieldReference> keys, int offset)
            {
                var fields = new HashSet<int>();
                for (int i = 0; i < keys.Count; i++)
                {
                    // A range on a key lets many rows match
                    if (join.GetComparisonType(i) == JoinComparisonType.Equal && keys[i] is DirectFieldReference { Root: RootReference, ReferenceSegment: StructReferenceSegment { Child: null } segment })
                    {
                        fields.Add(segment.Field - offset);
                    }
                }
                return fields;
            }

            // The columns hold a key of the relation's rows
            private bool Covers(Relation relation, HashSet<int> columns)
            {
                return UniqueOf(relation).Any(x => x.All(columns.Contains));
            }

            // Column sets unique in the relation's rows, by position
            private IReadOnlyList<int[]> UniqueOf(Relation relation)
            {
                if (_unique.TryGetValue(relation, out var known))
                {
                    return known;
                }
                // A loop back to this relation says nothing
                _unique[relation] = s_noKeys;
                var keys = s_noKeys;
                switch (relation)
                {
                    case ReadRelation read:
                        if (_sourceKeys.TryGetValue(read, out var names) && names != null && names.Count > 0)
                        {
                            var columns = names.Select(x => KeyColumn(read.BaseSchema.Names, x)).ToArray();
                            keys = columns.All(x => x >= 0) ? [columns] : s_noKeys;
                        }
                        break;
                    case NormalizationRelation normalization:
                        keys = normalization.KeyIndex.Count > 0 ? [normalization.KeyIndex.ToArray()] : s_noKeys;
                        break;
                    case ReferenceRelation reference when reference.RelationId >= 0 && reference.RelationId < _relations.Count:
                        keys = UniqueOf(_relations[reference.RelationId]);
                        break;
                    case StandardOutputExchangeReferenceRelation output when output.RelationId >= 0 && output.RelationId < _relations.Count:
                        keys = UniqueOf(_relations[output.RelationId]);
                        break;
                    case AggregateRelation aggregate:
                        if (aggregate.Groupings != null && aggregate.Groupings.Count == 1 && aggregate.Groupings[0].GroupingExpressions.Count > 0)
                        {
                            // One row a group: the grouping columns come first
                            keys = [Enumerable.Range(0, aggregate.Groupings[0].GroupingExpressions.Count).ToArray()];
                        }
                        break;
                    case MergeJoinRelation join:
                        var merged = new List<int[]>();
                        bool oneRight = Covers(join.Right, Fields(join, join.RightKeys, join.Left.OutputLength));
                        bool oneLeft = Covers(join.Left, Fields(join, join.LeftKeys, 0));
                        if (join.Type == JoinType.LeftMark || (oneRight && join.Type is JoinType.Inner or JoinType.Left))
                        {
                            // Each left row is in the result once
                            merged.AddRange(UniqueOf(join.Left));
                        }
                        if (oneLeft && join.Type is JoinType.Inner or JoinType.Right)
                        {
                            merged.AddRange(UniqueOf(join.Right).Select(x => x.Select(y => y + join.Left.OutputLength).ToArray()));
                        }
                        keys = merged;
                        break;
                    case FilterRelation filter:
                        keys = UniqueOf(filter.Input);
                        break;
                    case ProjectRelation project:
                        keys = UniqueOf(project.Input);
                        if (keys.Count > 0)
                        {
                            // A column given out again holds the key too
                            var again = new Dictionary<int, List<int>>();
                            for (int i = 0; i < project.Expressions.Count; i++)
                            {
                                if (project.Expressions[i] is DirectFieldReference { Root: RootReference, ReferenceSegment: StructReferenceSegment { Child: null } segment })
                                {
                                    (again.TryGetValue(segment.Field, out var at) ? at : again[segment.Field] = new List<int>()).Add(project.Input.OutputLength + i);
                                }
                            }
                            keys = Named(keys, x => again.TryGetValue(x, out var at) ? at.Prepend(x) : [x]);
                        }
                        break;
                    case ExchangeRelation exchange:
                        keys = UniqueOf(exchange.Input);
                        break;
                    case StoreDataColumnsRelation { RowStore: null } place:
                        keys = UniqueOf(place.Input);
                        break;
                    case BufferRelation buffer:
                        keys = UniqueOf(buffer.Input);
                        break;
                    case ConsistentPartitionWindowRelation window:
                        keys = UniqueOf(window.Input);
                        break;
                    case SortRelation sort:
                        keys = UniqueOf(sort.Input);
                        break;
                    case CheckRelation check:
                        keys = UniqueOf(check.Input);
                        break;
                    case SubStreamRootRelation root:
                        keys = UniqueOf(root.Input);
                        break;
                }
                if (relation.EmitSet && keys.Count > 0)
                {
                    // A key with a column not given out is none
                    keys = Named(keys, x => Enumerable.Range(0, relation.Emit.Count).Where(y => relation.Emit[y] == x));
                }
                _unique[relation] = keys;
                return keys;
            }

            private static readonly IReadOnlyList<int[]> s_noKeys = Array.Empty<int[]>();

            // Each key under every name of its columns
            private static IReadOnlyList<int[]> Named(IReadOnlyList<int[]> keys, Func<int, IEnumerable<int>> names)
            {
                var named = new List<int[]>();
                foreach (var key in keys)
                {
                    var spellings = new List<int[]>() { Array.Empty<int>() };
                    foreach (var column in key)
                    {
                        var places = names(column).ToList();
                        spellings = spellings.SelectMany(x => places.Select(y => x.Append(y).ToArray())).Take(MaxKeySpellings).ToList();
                    }
                    named.AddRange(spellings);
                }
                return named.Count > MaxKeySpellings ? named.Take(MaxKeySpellings).ToList() : named;
            }

            private const int MaxKeySpellings = 16;

            // Columns of tables that stay, in many rows now
            private void Stays(Relation side, HashSet<Origin> repeated)
            {
                if (!_origins.TryGetValue(side, out var origins))
                {
                    return;
                }
                foreach (var origin in origins)
                {
                    if (origin == null)
                    {
                        continue;
                    }
                    // Rows of another substream cannot be told to stay
                    var producer = GrowthOf(origin.Producer);
                    if (!producer.Grows && !producer.Unseen)
                    {
                        repeated.Add(origin);
                    }
                }
            }

            private sealed class Growth
            {
                private static readonly HashSet<Origin> s_nothing = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                public static readonly Growth None = new Growth(false, s_nothing, false);
                public static readonly Growth Growing = new Growth(true, s_nothing, false);
                public static readonly Growth Unknown = new Growth(false, s_nothing, true);

                public Growth(bool grows, HashSet<Origin> repeated, bool unseen)
                {
                    Grows = grows;
                    Repeated = repeated;
                    Unseen = unseen;
                }

                // Some rows come from another substream, unknown here
                public bool Unseen { get; }

                // The rows are as many as a marked table's
                public bool Grows { get; }

                // Columns whose rows are in many of these rows
                public HashSet<Origin> Repeated { get; }

                public Growth With(Growth other)
                {
                    if (other.Repeated.Count == 0 && (Grows || !other.Grows) && (Unseen || !other.Unseen))
                    {
                        return this;
                    }
                    var repeated = new HashSet<Origin>(Repeated, ReferenceEqualityComparer.Instance);
                    repeated.UnionWith(other.Repeated);
                    return new Growth(Grows || other.Grows, repeated, Unseen || other.Unseen);
                }
            }

            // A scatter sends each row to one of its targets
            private double ShareOf(Relation relation, List<Relation> inputs)
            {
                if (relation is StandardOutputExchangeReferenceRelation output && output.RelationId >= 0 && output.RelationId < _relations.Count)
                {
                    var target = _relations[output.RelationId];
                    if (target is ExchangeRelation exchange && exchange.ExchangeKind is ScatterExchangeKind && exchange.Targets.Count > 0)
                    {
                        // A target without partitions of its own gets every row
                        int partitions = exchange.PartitionCount ?? exchange.Targets.Count;
                        int mine = output.TargetId >= 0 && output.TargetId < exchange.Targets.Count ? exchange.Targets[output.TargetId].PartitionIds.Count : 0;
                        return Share(target) * (mine == 0 || partitions <= 0 ? 1 : Math.Min(1, (double)mine / partitions));
                    }
                    return Share(target);
                }
                if (relation is ReferenceRelation reference && reference.RelationId >= 0 && reference.RelationId < _relations.Count)
                {
                    return Share(_relations[reference.RelationId]);
                }
                if (inputs.Count == 0)
                {
                    return 1;
                }
                if (relation is SetRelation set && set.Operation == SetOperation.UnionAll)
                {
                    // The partitions come together again
                    return Math.Min(1, inputs.Sum(Share));
                }
                // A join's rows follow its smallest input's part
                return inputs.Min(Share);
            }

            // Any other relation reads whole rows from every input
            private Origin?[] OtherOrigins(Relation relation)
            {
                bool loop = relation is IterationRelation;
                if (loop)
                {
                    _loopDepth++;
                }
                relation.Accept(this, null!);
                foreach (var input in _inputs[_inputs.Count - 1])
                {
                    Read(_origins[input], relation, input);
                }
                if (loop)
                {
                    _loopDepth--;
                }
                var origins = Fresh(relation, relation.OutputLength);
                if (relation is AggregateRelation aggregate && aggregate.Measures != null)
                {
                    TypedMeasures(aggregate, origins);
                }
                return origins;
            }

            // True when the grouped columns are all the place's reference holds
            private bool Whole(Relation place, Origin?[] origins, HashSet<Origin> here, bool[] read)
            {
                foreach (var origin in All)
                {
                    if (!ReferenceEquals(origin.Producer, place))
                    {
                        continue;
                    }
                    if (!here.Contains(origin))
                    {
                        // Held nowhere it is not stored, as a join's key
                        if (origin.Copies == 0 && origin.Inner == null)
                        {
                            continue;
                        }
                        return false;
                    }
                    // A nested reference: more than the grouped values
                    if (origin.Inner != null || origin.From != null || origin.Left || origin.Twice)
                    {
                        return false;
                    }
                    int at = -1;
                    for (int i = 0; i < origins.Length; i++)
                    {
                        if (!ReferenceEquals(origins[i], origin))
                        {
                            continue;
                        }
                        // Read as a value, or two usages with a reference each
                        if (read[i] || at >= 0)
                        {
                            return false;
                        }
                        at = i;
                    }
                }
                return true;
            }

            // Checks made again when every branch has been walked
            private readonly List<(AggregateRelation Aggregate, Relation Place, Func<bool> Whole)> _wholeAtTheEnd = new List<(AggregateRelation, Relation, Func<bool>)>();

            // Aggregate and place pairs barred in this walk
            public List<(Relation Aggregate, Relation Place)> Barred { get; init; } = new List<(Relation, Relation)>();

            private bool IsBarred(Relation aggregate, Relation place)
            {
                foreach (var (barredAggregate, barredPlace) in Barred)
                {
                    if (ReferenceEquals(barredAggregate, aggregate) && ReferenceEquals(barredPlace, place))
                    {
                        return true;
                    }
                }
                return false;
            }

            // A later branch may hold an ungrouped column
            public List<(Relation Aggregate, Relation Place)> RecheckGroupKeys()
            {
                var undone = new List<(Relation, Relation)>();
                foreach (var (aggregate, place, whole) in _wholeAtTheEnd)
                {
                    if (!whole())
                    {
                        undone.Add((aggregate, place));
                    }
                }
                return undone;
            }

            // One grouping set: a group column may stay behind its reference.
            // Every column its store holds must be grouped, else groups split.
            private Origin?[] AggregateOrigins(AggregateRelation aggregate)
            {
                Visit(aggregate.Input, null!);
                var origins = Of(aggregate.Input);
                var groupings = aggregate.Groupings![0].GroupingExpressions;
                var fields = new int[groupings.Count];
                var plain = new HashSet<int>();
                for (int i = 0; i < groupings.Count; i++)
                {
                    fields[i] = groupings[i] is DirectFieldReference { Root: RootReference, ReferenceSegment: StructReferenceSegment { Child: null } segment } && segment.Field >= 0 && segment.Field < origins.Length ? segment.Field : -1;
                    if (fields[i] >= 0)
                    {
                        plain.Add(fields[i]);
                    }
                }
                // Columns grouped as they are, by their place
                var here = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                foreach (var field in plain)
                {
                    if (origins[field] != null)
                    {
                        here.Add(origins[field]!);
                    }
                }
                // What this aggregate groups by of each proposed place
                foreach (var place in here.Where(x => x is { Host: false, Inner: null, From: null, Producer: StoreDataColumnsRelation { RowStore: null } }).GroupBy(x => x.Producer, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance))
                {
                    var positions = place.Select(x => x.Position).ToHashSet();
                    if (GroupedAt.TryGetValue(place.Key, out var before2))
                    {
                        // Two aggregates: only what both group by serves both
                        before2.IntersectWith(positions);
                    }
                    else
                    {
                        GroupedAt.Add(place.Key, positions);
                    }
                }
                // A source's own columns: a store there could serve
                foreach (var host in here.Where(x => x is { Inner: null, From: null, Twice: false, Producer: ReadRelation }).GroupBy(x => x.Producer, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance))
                {
                    var positions = host.Select(x => x.Position).ToHashSet();
                    if (GroupedHosts.TryGetValue(host.Key, out var earlier))
                    {
                        earlier.IntersectWith(positions);
                    }
                    else
                    {
                        GroupedHosts.Add(host.Key, positions);
                    }
                }
                var measured = new List<Expression?>();
                if (aggregate.Measures != null)
                {
                    foreach (var measure in aggregate.Measures)
                    {
                        measured.AddRange(measure.Measure.Arguments);
                        measured.Add(measure.Filter);
                    }
                }
                // A computed grouping reads its columns as a measure does
                measured.AddRange(groupings.Where((x, i) => fields[i] < 0));
                // Null: a measure reads whole rows
                var byMeasure = Needed(origins.Length, measured);
                var whole = new Dictionary<Relation, bool>(ReferenceEqualityComparer.Instance);
                var grouped = new List<int>();
                var read = new List<Expression?>(measured);
                var input = (Origin?[])origins.Clone();
                for (int i = 0; i < groupings.Count; i++)
                {
                    int field = fields[i];
                    if (field < 0)
                    {
                        // Already among the expressions that are read
                        continue;
                    }
                    // A store of the stream's own: equal values, one reference
                    if (byMeasure != null && field >= 0 && origins[field] is { Host: false, Inner: null, Twice: false, From: null, Left: false, Producer: StoreDataColumnsRelation { RowStore: null } place } && !IsBarred(aggregate, place))
                    {
                        if (!whole.TryGetValue(place, out var all))
                        {
                            all = Whole(place, origins, here, byMeasure);
                            whole.Add(place, all);
                        }
                        if (all)
                        {
                            grouped.Add(i);
                            continue;
                        }
                    }
                    read.Add(groupings[i]);
                }
                Read(origins, Needed(origins.Length, read), aggregate, false, aggregate.Input);
                foreach (var index in grouped)
                {
                    _groupsOn.Add(origins[fields[index]]!.Producer);
                }
                if (grouped.Count > 0)
                {
                    GroupKeys[aggregate] = grouped;
                    foreach (var place in whole.Where(x => x.Value).Select(x => x.Key))
                    {
                        _wholeAtTheEnd.Add((aggregate, place, () => Whole(place, input, here, byMeasure!)));
                    }
                }
                var output = new Origin?[aggregate.OutputLength];
                for (int i = 0; i < output.Length; i++)
                {
                    int column = aggregate.EmitSet ? aggregate.Emit[i] : i;
                    // The same column goes on, a union can pass it
                    output[i] = column < groupings.Count && grouped.Contains(column) ? origins[fields[column]] : Make(aggregate, i, false, Cost.UnknownWidth);
                }
                if (aggregate.Measures != null)
                {
                    TypedMeasures(aggregate, output);
                }
                return output;
            }

            // A measure with a declared type gets that type's width
            private static void TypedMeasures(AggregateRelation aggregate, Origin?[] origins)
            {
                int groups = aggregate.Groupings?.Sum(x => x.GroupingExpressions.Count) ?? 0;
                if (aggregate.Groupings != null && aggregate.Groupings.Count > 1)
                {
                    groups++;
                }
                for (int i = 0; i < origins.Length; i++)
                {
                    int measure = (aggregate.EmitSet ? aggregate.Emit[i] : i) - groups;
                    var type = measure >= 0 && measure < aggregate.Measures!.Count ? aggregate.Measures[measure].Measure.OutputType : null;
                    if (origins[i] != null && type != null)
                    {
                        origins[i]!.Width = Width(type);
                    }
                }
            }

            private static int Width(SubstraitBaseType? type)
            {
                switch (type?.Type)
                {
                    case SubstraitType.Bool:
                    case SubstraitType.Int32:
                    case SubstraitType.Int64:
                    case SubstraitType.Fp32:
                    case SubstraitType.Fp64:
                    case SubstraitType.Date:
                    case SubstraitType.TimestampTz:
                    case SubstraitType.Null:
                        // No column counts below a reference
                        return Cost.Reference;
                    case SubstraitType.Decimal:
                        return 16;
                    case SubstraitType.String:
                    case SubstraitType.Binary:
                        return Cost.VariableWidth;
                    case SubstraitType.List:
                    case SubstraitType.Map:
                    case SubstraitType.Struct:
                        return Cost.NestedWidth;
                    default:
                        return Cost.UnknownWidth;
                }
            }

            private static int Width(ReadRelation read, int column)
            {
                var types = read.BaseSchema.Struct?.Types;
                return types != null && column >= 0 && column < types.Count ? Width(types[column]) : Cost.UnknownWidth;
            }

            private Origin?[] ReadOrigins(ReadRelation read)
            {
                int length = read.OutputLength;
                var origins = new Origin?[length];
                if (_loopDepth > 0 || read.NamedTable.DotSeperated == "__gettimestamp")
                {
                    return origins;
                }
                List<int>? keys = null;
                if (!_underNormalization && _connectorManager != null)
                {
                    if (!_sourceKeys.TryGetValue(read, out var names))
                    {
                        names = AskConnector(read.NamedTable.DotSeperated, () => _connectorManager.GetSourceFactory(read).GetRowStoreKeyColumns(read));
                        _sourceKeys.Add(read, names);
                    }
                    if (_without.Contains(read))
                    {
                        // Tried as a source that holds no store
                        names = null;
                    }
                    if (names != null)
                    {
                        keys = new List<int>();
                        foreach (var name in names)
                        {
                            int column = KeyColumn(read.BaseSchema.Names, name);
                            if (column < 0)
                            {
                                keys = null;
                                break;
                            }
                            keys.Add(column);
                        }
                    }
                }
                if (keys != null)
                {
                    // A source without keys keeps no rows of its own
                    Hosts.Add((read, read.NamedTable.DotSeperated, keys.Count == 0));
                }
                for (int i = 0; i < length; i++)
                {
                    int column = read.EmitSet ? read.Emit[i] : i;
                    if (keys != null && keys.Contains(column))
                    {
                        continue;
                    }
                    // A content column is the place's, not the row store's
                    bool hosted = keys != null && !(_content.TryGetValue(read, out var content) && content.Contains(i));
                    origins[i] = Make(read, i, hosted, Width(read, column), column);
                }
                return origins;
            }

            private Origin?[] NormalizationOrigins(NormalizationRelation normalization)
            {
                bool before = _underNormalization;
                _underNormalization = true;
                Visit(normalization.Input, null!);
                _underNormalization = before;
                var widths = _origins[normalization.Input].Select(x => x?.Width ?? Cost.UnknownWidth).ToArray();
                Read(_origins[normalization.Input], normalization, normalization.Input);
                int length = normalization.OutputLength;
                var origins = new Origin?[length];
                if (_loopDepth > 0)
                {
                    return origins;
                }
                var read = normalization.Input as ReadRelation;
                // Tried without a store, its columns are plain values
                bool hosts = !_without.Contains(normalization);
                if (hosts)
                {
                    Hosts.Add((normalization, read != null ? read.NamedTable.DotSeperated : "normalization", false));
                }
                for (int i = 0; i < length; i++)
                {
                    int column = normalization.EmitSet ? normalization.Emit[i] : i;
                    if (normalization.KeyIndex.Contains(column))
                    {
                        continue;
                    }
                    int width = column >= 0 && column < widths.Length ? widths[column] : Cost.UnknownWidth;
                    origins[i] = Make(normalization, i, hosts, width, column);
                }
                return origins;
            }

            // The columns the expressions read, null for whole rows
            private bool[]? Needed(int length, IEnumerable<Expression?> expressions)
            {
                var need = new bool[length];
                var reader = new FieldReader(_functions, need);
                foreach (var expression in expressions)
                {
                    if (expression != null)
                    {
                        reader.Visit(expression, null);
                    }
                }
                return reader.Rows ? null : need;
            }

            private void Read(Origin?[] origins, bool[]? need, Relation reader, bool all, Relation input)
            {
                if (need == null || all)
                {
                    Read(origins, reader, input);
                }
                else
                {
                    Read(origins, need, reader, input);
                }
            }

            // A group's reads are kept until its inputs are counted
            private Origin?[] FilterOrigins(FilterRelation filter, GroupReads? group)
            {
                Origin?[] origins;
                if (group != null && filter.Input is MergeJoinRelation below && below.MultiJoinGroup == group.Group)
                {
                    origins = GroupJoin(below, group);
                    group.Add(origins, Needed(origins.Length, [filter.Condition]));
                    return Emitted(filter, origins);
                }
                Visit(filter.Input, null!);
                origins = Of(filter.Input);
                Read(origins, Needed(origins.Length, [filter.Condition]), filter, false, filter.Input);
                return Emitted(filter, origins);
            }

            // A place by hand: a store of its own goes here.
            // Values start anew at this point, references of hosts pass it.
            private Origin?[] PlaceOrigins(StoreDataColumnsRelation place)
            {
                Visit(place.Input, null!);
                var origins = Of(place.Input);
                var widths = origins.Select(x => x?.Width ?? Cost.UnknownWidth).ToArray();
                var values = new bool[origins.Length];
                // Stores only some columns, the others stay
                _narrow.TryGetValue(place, out var only);
                for (int i = 0; i < origins.Length; i++)
                {
                    // A stored column passes, behind a host or another place
                    values[i] = origins[i] != null && !origins[i]!.Host && !FromPlace(origins[i]!) && (only == null || only.Contains(i));
                }
                Read(origins, values, place, place.Input);
                for (int i = 0; i < origins.Length && _loopDepth == 0; i++)
                {
                    if (only != null && !only.Contains(i))
                    {
                        continue;
                    }
                    // A column no host holds is a value here
                    origins[i] ??= Make(place, i, false, widths[i]);
                }
                origins = Emitted(place, origins);
                var hosts = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                var behind = new Dictionary<Origin, Origin>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < origins.Length && _loopDepth == 0; i++)
                {
                    if (origins[i] == null)
                    {
                        continue;
                    }
                    if (only != null && (origins[i]!.Host || FromPlace(origins[i]!)) && !ReferenceEquals(origins[i]!.Producer, place))
                    {
                        // A narrowed place takes no reference in
                        continue;
                    }
                    if (origins[i]!.Host || (FromPlace(origins[i]!) && !ReferenceEquals(origins[i]!.Producer, place)))
                    {
                        var stored = origins[i]!;
                        var root = stored;
                        while (root.Inner != null)
                        {
                            root = root.Inner;
                        }
                        if (root.Host)
                        {
                            hosts.Add(root.Producer);
                        }
                        if (!behind.TryGetValue(stored, out var here))
                        {
                            // Its reference may go into this place's store
                            here = Make(place, i, false, stored.Width, -1, stored);
                            behind.Add(stored, here);
                        }
                        else if (_split.Contains(stored) || stored.Twice)
                        {
                            // Two rows' references, not two names of one
                            here.Twice = true;
                        }
                        origins[i] = here;
                    }
                    else if (origins[i]!.Position != i && (only == null || only.Contains(i)))
                    {
                        // An origin's position is its place in the output
                        origins[i] = Make(place, i, false, origins[i]!.Width);
                    }
                }
                Places[place] = hosts.Count;
                PlaceHosts[place] = hosts;
                if (!_proposed.Contains(place))
                {
                    // The source is the better place for what it can hold
                    AskedHosts.UnionWith(hosts);
                }
                return origins;
            }

            private Origin?[] ProjectOrigins(ProjectRelation project)
            {
                Visit(project.Input, null!);
                var input = Of(project.Input);
                var computed = new List<Expression>();
                foreach (var expression in project.Expressions)
                {
                    if (!IsPlain(expression, input.Length, out _))
                    {
                        computed.Add(expression);
                    }
                }
                Read(input, Needed(input.Length, computed), project, false, project.Input);
                // Its reader reads right behind the place too
                Over(project, [project.Input]);
                var origins = new Origin?[input.Length + project.Expressions.Count];
                Array.Copy(input, origins, input.Length);
                for (int i = 0; i < project.Expressions.Count; i++)
                {
                    // A plain reference is a second name of its column
                    origins[input.Length + i] = IsPlain(project.Expressions[i], input.Length, out var field)
                        ? input[field]
                        : (_loopDepth == 0 ? Make(project, input.Length + i, false, Cost.UnknownWidth) : null);
                }
                return Emitted(project, origins);
            }

            // What the conditions of one marked group read
            private sealed class GroupReads
            {
                public required int Group { get; init; }
                public bool Rows { get; set; }
                public HashSet<Origin> Read { get; } = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                public List<(Origin?[] Origins, Relation Relation)> Inputs { get; } = new List<(Origin?[], Relation)>();
                // Stand-ins for second names of a place's columns, and the column
                public Dictionary<Origin, Origin> Names { get; } = new Dictionary<Origin, Origin>(ReferenceEqualityComparer.Instance);

                public void Add(Origin?[] origins, bool[]? need)
                {
                    if (need == null)
                    {
                        Rows = true;
                        return;
                    }
                    for (int i = 0; i < origins.Length; i++)
                    {
                        if (need[i] && origins[i] != null)
                        {
                            Read.Add(origins[i]!);
                        }
                    }
                }
            }

            private Origin?[] JoinOrigins(MergeJoinRelation join)
            {
                if (join.MultiJoinGroup == null)
                {
                    Visit(join.Left, null!);
                    Visit(join.Right, null!);
                    var left = Of(join.Left);
                    var right = Of(join.Right);
                    var leftBefore = (Origin?[])left.Clone();
                    var rightBefore = (Origin?[])right.Clone();
                    var need = Needed(left.Length + right.Length, join.LeftKeys.Concat<Expression?>(join.RightKeys).Append(join.PostJoinFilter));
                    // A plain join under builder parallelism works on whole rows
                    bool all = _parallelism > 1;
                    // Each side has a fetch of its own
                    Read(left, need?.AsSpan(0, left.Length).ToArray(), SideFetch(join.Left), all, join.Left);
                    Read(right, need?.AsSpan(left.Length).ToArray(), SideFetch(join.Right), all, join.Right);
                    // Each input of a join keeps its rows
                    Stored(left, join.Left, leftBefore, Valued(join.Left));
                    Stored(right, join.Right, rightBefore, Valued(join.Right));
                    var both = left.Concat(right).ToArray();
                    var joined = JoinOutput(join, both, left.Length);
                    // What each side alone gives out of the join
                    var fromLeft = JoinOutput(join, left.Concat(new Origin?[right.Length]).ToArray(), left.Length);
                    var fromRight = JoinOutput(join, new Origin?[left.Length].Concat(right).ToArray(), left.Length);
                    Split(leftBefore, rightBefore, fromLeft, fromRight);
                    return joined;
                }
                var group = new GroupReads() { Group = join.MultiJoinGroup.Value };
                var origins = GroupJoin(join, group);
                var after = new Dictionary<Origin, Origin?>(ReferenceEqualityComparer.Instance);
                foreach (var (input, relation) in group.Inputs)
                {
                    var valued = Valued(relation);
                    var here = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                    var copies = new Dictionary<Origin, Origin?>(ReferenceEqualityComparer.Instance);
                    for (int i = 0; i < input.Length; i++)
                    {
                        var name = input[i];
                        if (name == null || !here.Add(name))
                        {
                            continue;
                        }
                        // The column behind a second name
                        var origin = group.Names.TryGetValue(name, out var column) ? column : name;
                        if (group.Rows || group.Read.Contains(name))
                        {
                            if (!copies.TryGetValue(origin, out var read))
                            {
                                // Read by a condition of the group, fetched under this input
                                read = Read(origin, SideFetch(relation), i, relation);
                                copies.Add(origin, read);
                            }
                            after.TryAdd(name, read);
                        }
                        else
                        {
                            // A group keeps each input once, whatever its joins
                            Stored([origin], relation, [origin], [i < valued.Length ? valued[i] : 1]);
                            after.TryAdd(name, origin);
                        }
                    }
                }
                for (int i = 0; i < origins.Length; i++)
                {
                    if (origins[i] != null && after.TryGetValue(origins[i]!, out var now))
                    {
                        origins[i] = now;
                    }
                }
                // A group's sides are not told apart: twice out is enough
                var twice = origins.Where(x => x != null).GroupBy(x => x!, (IEqualityComparer<Origin>)ReferenceEqualityComparer.Instance).Where(x => x.Count() >= 2).Select(x => x.Key).ToArray();
                if (twice.Length > 0)
                {
                    var sides = group.Inputs.Select(x => Columns(x.Origins, group)).ToList();
                    for (int i = 0; i < sides.Count; i++)
                    {
                        for (int k = i + 1; k < sides.Count; k++)
                        {
                            Split(sides[i], sides[k], twice, twice);
                        }
                    }
                }
                return origins;
            }

            private Origin?[] JoinOutput(MergeJoinRelation join, Origin?[] both, int leftLength)
            {
                if (join.Type == JoinType.LeftMark)
                {
                    var marked = new Origin?[leftLength + 1];
                    Array.Copy(both, marked, leftLength);
                    return Emitted(join, marked);
                }
                return Emitted(join, both);
            }

            // One join of a group, nothing is counted yet
            private Origin?[] GroupJoin(MergeJoinRelation join, GroupReads group)
            {
                var left = GroupSide(join.Left, group);
                var right = GroupSide(join.Right, group);
                var both = left.Concat(right).ToArray();
                group.Add(both, Needed(both.Length, join.LeftKeys.Concat<Expression?>(join.RightKeys).Append(join.PostJoinFilter)));
                return JoinOutput(join, both, left.Length);
            }

            // Kept for a relation inside a group: columns, no stand-ins
            private static Origin?[] Columns(Origin?[] names, GroupReads group)
            {
                return Array.ConvertAll(names, x => x != null && group.Names.TryGetValue(x, out var column) ? column : x);
            }

            private Origin?[] GroupSide(Relation input, GroupReads group)
            {
                if (input is MergeJoinRelation join && join.MultiJoinGroup == group.Group)
                {
                    var origins = GroupJoin(join, group);
                    _origins[input] = Columns(origins, group);
                    return (Origin?[])origins.Clone();
                }
                if (input is FilterRelation filter && filter.Input is MergeJoinRelation below && below.MultiJoinGroup == group.Group)
                {
                    var origins = FilterOrigins(filter, group);
                    _origins[input] = Columns(origins, group);
                    return (Origin?[])origins.Clone();
                }
                Visit(input, null!);
                var leaf = Of(input);
                var first = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < leaf.Length; i++)
                {
                    // A second name of a place's column is read by itself
                    if (leaf[i] != null && !first.Add(leaf[i]!) && FromPlace(leaf[i]!))
                    {
                        var name = new Origin() { Producer = leaf[i]!.Producer, Position = i, Host = false, Width = leaf[i]!.Width };
                        group.Names.Add(name, leaf[i]!);
                        leaf[i] = name;
                    }
                }
                group.Inputs.Add((leaf, input));
                return leaf;
            }

            private Origin?[] ExchangeOrigins(ExchangeRelation exchange)
            {
                Visit(exchange.Input, null!);
                var origins = Of(exchange.Input);
                bool passes = !exchange.EmitSet && exchange.ExchangeKind is ScatterExchangeKind or BroadcastExchangeKind;
                foreach (var target in exchange.Targets)
                {
                    passes &= target is StandardOutputExchangeTarget;
                }
                bool[]? need = new bool[origins.Length];
                if (exchange.ExchangeKind is ScatterExchangeKind scatter)
                {
                    need = Needed(origins.Length, scatter.Fields);
                }
                Read(origins, need, exchange, !passes, exchange.Input);
                return Emitted(exchange, origins);
            }

            private Origin?[] Target(int relationId, Relation reference)
            {
                if (relationId < 0 || relationId >= _relations.Count || _rootState[relationId] == 1 || _loopDepth > 0)
                {
                    return new Origin?[reference.OutputLength];
                }
                Root(relationId);
                var origins = Of(_relations[relationId]);
                if (origins.Length != reference.OutputLength)
                {
                    // The rewrite sizes its work from this width, it cannot be trusted
                    Mismatch = $"a reference to relation {relationId} says it has {reference.OutputLength} columns, the relation has {origins.Length}";
                    Read(origins, reference, _relations[relationId]);
                }
                return origins;
            }

            private Origin?[] UnionOrigins(SetRelation set)
            {
                bool same = true;
                foreach (var input in set.Inputs)
                {
                    Visit(input, null!);
                    same &= SameStored(_origins[input], _origins[set.Inputs[0]]);
                }
                // A union hands its reader's need to its inputs
                Over(set, set.Inputs);
                HasUnion = true;
                UnionCount++;
                // What each input gives, before the union reads any of it
                // In a loop a numbered input may not be reached yet
                var given = _loopDepth > 0 ? [] : set.Inputs.Select(x => (Of(x), GrowthOf(x))).ToList();
                if (!same)
                {
                    var carried = Carried(set);
                    if (carried == null)
                    {
                        foreach (var input in set.Inputs)
                        {
                            Read(_origins[input], set, input);
                        }
                        _unionRepeated[set] = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                        return Emitted(set, Fresh(set, set.Inputs[0].OutputLength));
                    }
                    // Every other column is read in the input that has it
                    var need = new bool[carried.Length];
                    for (int i = 0; i < need.Length; i++)
                    {
                        need[i] = carried[i] == null;
                    }
                    foreach (var input in set.Inputs)
                    {
                        Read(_origins[input], need, set, input);
                    }
                    for (int i = 0; i < carried.Length; i++)
                    {
                        if (carried[i] == null && _loopDepth == 0)
                        {
                            carried[i] = Make(set, i, false, Cost.UnknownWidth);
                        }
                    }
                    _unionRepeated[set] = RepeatedIn(carried, given);
                    return Emitted(set, carried);
                }
                var origins = Of(set.Inputs[0]);
                // Every input has the same stored columns, all of them pass
                Unions[set] = Enumerable.Range(0, origins.Length).Where(x => origins[x] != null && Stored(origins[x]!)).ToList();
                for (int i = 0; i < origins.Length; i++)
                {
                    // Values of several inputs are new values here
                    if (origins[i] != null && !Stored(origins[i]!))
                    {
                        origins[i] = Make(set, i, false, origins[i]!.Width);
                    }
                }
                _unionRepeated[set] = RepeatedIn(origins, given);
                return Emitted(set, origins);
            }

            // A column repeats when the input that gives it repeats it
            private static HashSet<Origin> RepeatedIn(Origin?[] union, List<(Origin?[] Origins, Growth Growth)> given)
            {
                var repeated = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                for (int c = 0; c < union.Length; c++)
                {
                    foreach (var (origins, growth) in given)
                    {
                        if (union[c] != null && c < origins.Length && ReferenceEquals(origins[c], union[c]) && growth.Repeated.Contains(union[c]!))
                        {
                            repeated.Add(union[c]!);
                        }
                    }
                }
                return repeated;
            }

            // Stored columns that pass a union whose inputs differ, see Pad
            private Origin?[]? Carried(SetRelation set)
            {
                int length = _origins[set.Inputs[0]].Length;
                var nulls = new bool[set.Inputs.Count][];
                for (int i = 0; i < set.Inputs.Count; i++)
                {
                    nulls[i] = _nulls.Of(set.Inputs[i]);
                    if (_origins[set.Inputs[i]].Length != length || nulls[i].Length != length)
                    {
                        return null;
                    }
                }
                var carried = new Origin?[length];
                for (int c = 0; c < length; c++)
                {
                    bool kept = true;
                    for (int i = 0; i < set.Inputs.Count; i++)
                    {
                        var origin = _origins[set.Inputs[i]][c];
                        // A null column gives nothing to carry, stored or not
                        if (origin != null && Stored(origin) && !nulls[i][c])
                        {
                            // Two stored columns meeting here both give values
                            kept &= carried[c] == null || ReferenceEquals(carried[c], origin);
                            carried[c] = origin;
                        }
                    }
                    for (int i = 0; i < set.Inputs.Count && kept && carried[c] != null; i++)
                    {
                        kept = ReferenceEquals(_origins[set.Inputs[i]][c], carried[c]) || nulls[i][c];
                    }
                    if (!kept)
                    {
                        carried[c] = null;
                    }
                }
                // An input with a store's reference has all its columns here:
                // its reference would read a stored value for a null
                bool changed = true;
                while (changed)
                {
                    changed = false;
                    foreach (var input in set.Inputs)
                    {
                        var origins = _origins[input];
                        var has = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                        for (int c = 0; c < length; c++)
                        {
                            if (carried[c] != null && ReferenceEquals(origins[c], carried[c]))
                            {
                                has.Add(Carrier(carried[c]!));
                            }
                        }
                        for (int c = 0; c < length; c++)
                        {
                            if (carried[c] != null && !ReferenceEquals(origins[c], carried[c]) && has.Contains(Carrier(carried[c]!)))
                            {
                                carried[c] = null;
                                changed = true;
                            }
                        }
                    }
                }
                if (!carried.Any(x => x != null))
                {
                    return null;
                }
                // The rewrite passes on these columns and no others
                Unions[set] = Enumerable.Range(0, length).Where(x => carried[x] != null).ToList();
                return carried;
            }

            // The places a relation's reader reads right behind
            private void Over(Relation relation, IEnumerable<Relation> inputs)
            {
                HashSet<Relation>? places = null;
                foreach (var input in inputs)
                {
                    if (input is StoreDataColumnsRelation { RowStore: null })
                    {
                        (places ??= new HashSet<Relation>(ReferenceEqualityComparer.Instance)).Add(input);
                    }
                    else if (_overPlace.TryGetValue(input, out var under))
                    {
                        (places ??= new HashSet<Relation>(ReferenceEqualityComparer.Instance)).UnionWith(under);
                    }
                }
                if (places != null)
                {
                    _overPlace[relation] = places;
                }
            }

            // A column a join gives out from both inputs: a self-join
            private void Split(Origin?[] first, Origin?[] second, Origin?[] firstOut, Origin?[] secondOut)
            {
                var other = new HashSet<Origin?>(second, ReferenceEqualityComparer.Instance);
                var outFirst = new HashSet<Origin?>(firstOut, ReferenceEqualityComparer.Instance);
                var outSecond = new HashSet<Origin?>(secondOut, ReferenceEqualityComparer.Instance);
                foreach (var origin in first.Where(x => x != null && other.Contains(x) && outFirst.Contains(x) && outSecond.Contains(x)))
                {
                    _split.Add(origin!);
                }
            }

            // The store whose reference the row carries, as read so far
            private Relation Carrier(Origin origin)
            {
                if (origin.Inner == null)
                {
                    return origin.Producer;
                }
                // Read right behind its place, the inner reference stays
                bool left = All.Any(x => x.Immediate && x.Inner != null && ReferenceEquals(x.Producer, origin.Producer) && ReferenceEquals(x.Inner.Producer, origin.Inner.Producer));
                return left ? Carrier(origin.Inner) : origin.Producer;
            }

            // Behind a reference: a source's column or an own store's
            private bool Stored(Origin origin)
            {
                // A copy is a value; two references are not told apart
                if (origin.From != null || origin.Twice)
                {
                    return false;
                }
                // The test switch keeps a source's columns in own stores
                bool host = origin.Host && !OwnStoresOnlyForTests;
                return host || FromPlace(origin) || _own.Contains(origin.Producer);
            }

            // A column a place may have stored
            private static bool FromPlace(Origin origin)
            {
                // A copy a join fetched is a plain value
                return !origin.Host && origin.From == null && (origin.Inner != null || origin.Producer is StoreDataColumnsRelation { RowStore: null });
            }

            // The inputs carry the same stored columns at the same places
            private bool SameStored(Origin?[] first, Origin?[] other)
            {
                if (first.Length != other.Length)
                {
                    return false;
                }
                for (int i = 0; i < first.Length; i++)
                {
                    if ((first[i]?.Twice ?? false) || (other[i]?.Twice ?? false))
                    {
                        // Read in each input, the two references are not one
                        return false;
                    }
                    bool storedFirst = first[i] != null && Stored(first[i]!);
                    bool storedOther = other[i] != null && Stored(other[i]!);
                    if (storedFirst != storedOther || (storedFirst && !ReferenceEquals(first[i], other[i])))
                    {
                        return false;
                    }
                }
                return true;
            }

            private Origin?[] WriteOrigins(WriteRelation write)
            {
                Visit(write.Input, null!);
                var origins = Of(write.Input);
                IReadOnlyList<int>? keys = null;
                if (_connectorManager != null && !write.EmitSet)
                {
                    if (!_sinkKeys.TryGetValue(write, out keys))
                    {
                        keys = AskConnector(write.NamedObject.DotSeperated, () => _connectorManager.GetSinkFactory(write).GetRowStoreFetchKeyColumns(write));
                        _sinkKeys.Add(write, keys);
                    }
                }
                // A key outside the columns: the sink does not fetch
                if (keys != null && keys.Count > 0 && keys.All(x => x >= 0 && x < origins.Length))
                {
                    var need = new bool[origins.Length];
                    foreach (var key in keys)
                    {
                        need[key] = true;
                    }
                    var before = (Origin?[])origins.Clone();
                    // A stored key is fetched under the sink's own fetch
                    if (!_keyFetches.TryGetValue(write, out var keyFetch))
                    {
                        keyFetch = new ReferenceRelation();
                        _keyFetches.Add(write, keyFetch);
                        _standsFor.Add(keyFetch, write.Input);
                    }
                    Read(origins, need, keyFetch, write.Input);
                    // The sink keeps its rows and reads the rest at upload
                    Stored(origins, write, before, Valued(write.Input));
                    _atUpload = true;
                }
                Read(origins, write, write.Input);
                _atUpload = false;
                return origins;
            }
        }

        /// <summary>
        /// Decides which hosts get a store, the plan is not changed.
        /// </summary>
        public static LateMaterializationReport Analyze(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, bool everyPlace = false, int minimumSaving = Cost.Threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSaving);
            return Analyze(plan, connectorManager, functions, parallelism, everyPlace, new Trial() { MinimumSaving = minimumSaving }).Report;
        }

        // What a store must save when the stream sets nothing
        public const int DefaultMinimumSaving = Cost.Threshold;

        // What one try of the estimate is given
        private sealed class Trial
        {
            public HashSet<Relation> Proposed { get; init; } = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            public HashSet<Relation> Without { get; init; } = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            // Relations with an own store, known from a first look
            public HashSet<Relation>? Own { get; init; }
            // How many looks came before this one
            public int Looks { get; init; }
            public Dictionary<Relation, IReadOnlyList<string>?> SourceKeys { get; init; } = new Dictionary<Relation, IReadOnlyList<string>?>(ReferenceEqualityComparer.Instance);
            public Dictionary<Relation, IReadOnlyList<int>?> SinkKeys { get; init; } = new Dictionary<Relation, IReadOnlyList<int>?>(ReferenceEqualityComparer.Instance);
            // Analyses the tries may still run
            public int Left { get; set; }
            // Bytes a row a store must save to be placed
            public int MinimumSaving { get; init; } = Cost.Threshold;
            // Stores a later look declined, never tried again
            public HashSet<Relation> Rejected { get; init; } = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            // Places that store only these of their input's columns
            public Dictionary<Relation, HashSet<int>> Narrow { get; init; } = new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);
            // Sources and the positions their content store holds
            public Dictionary<Relation, HashSet<int>> Content { get; init; } = new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance);
        }

        // Looks at one plan until its own stores are settled
        private const int MaxLooks = 64;
        // Places the estimate may add to a plan, and try
        private const int MaxProposed = 8;
        private const int MaxTried = 16;
        // Columns its analyses of one plan may pass in all
        public const int DefaultTrialBudget = 1_000_000;

        /// <summary>
        /// Analyze, and tries a store wherever rows are kept.
        /// Places that pay are in the report, the plan is unchanged.
        /// </summary>
        public static LateMaterializationReport Decide(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, int minimumSaving = Cost.Threshold, int trialBudget = DefaultTrialBudget)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSaving);
            ArgumentOutOfRangeException.ThrowIfNegative(trialBudget);
            var keys = new Trial() { MinimumSaving = minimumSaving };
            var (report, analysis) = Analyze(plan, connectorManager, functions, parallelism, false, keys);
            if (analysis == null || report.Skipped.Length > 0 || OwnStoresOnlyForTests)
            {
                return report;
            }
            // A source's own rows are the candidate there already
            var points = analysis.Kept.Where(x => x is not ReadRelation && x is not StoreDataColumnsRelation && x is not NormalizationRelation && CanStandAlone(x) && !plan.Relations.Any(y => ReferenceEquals(x, y)))
                .Distinct((IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance)
                // Those that carry the most bytes through copies first
                .OrderByDescending(x => analysis.OutputOf(x).Where(y => y != null).Distinct().Sum(y => (double)y!.Width * y.Copies)).Take(MaxTried).ToList();
            // A grouped table: a store of those columns on it
            // Sources that hold stores first, the others last
            var grouping = analysis.GroupedHosts.Where(x => x.Value.Count > 0 && CanStandAlone(x.Key) && !analysis.AskedHosts.Contains(x.Key)).ToDictionary(x => x.Key, x => x.Value, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance);
            points.InsertRange(0, grouping.Keys.Where(x => keys.SourceKeys.TryGetValue(x, out var named) && named != null));
            points.AddRange(grouping.Keys.Where(x => !keys.SourceKeys.TryGetValue(x, out var named) || named == null));
            points = points.Take(MaxTried).ToList();
            // A large plan gets few tries, each is long
            keys.Left = trialBudget / Math.Max(1, analysis.Work);
            var chosen = new List<(Relation Target, StoreDataColumnsRelation Place)>();
            var without = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            while (chosen.Count < MaxProposed && keys.Left > 0)
            {
                (Relation Target, StoreDataColumnsRelation Place, HashSet<Relation> Without, LateMaterializationReport Report, HashSet<int>? Narrow, bool Hosted)? best = null;
                foreach (var point in points)
                {
                    if (chosen.Any(x => ReferenceEquals(x.Target, point)))
                    {
                        continue;
                    }
                    var place = new StoreDataColumnsRelation() { Input = point };
                    grouping.TryGetValue(point, out var groupedColumns);
                    foreach (bool values in groupedColumns != null ? new[] { true } : new[] { false, true })
                    {
                        var tried = Try(plan, connectorManager, functions, parallelism, keys, chosen, point, place, without, values, groupedColumns);
                        if (tried != null && Total(tried.Value.Report) > Total(best?.Report ?? report))
                        {
                            best = (point, place, tried.Value.Without, tried.Value.Report, tried.Value.Narrow, tried.Value.Hosted);
                        }
                    }
                }
                if (best == null)
                {
                    break;
                }
                chosen.Add((best.Value.Target, best.Value.Place));
                without = best.Value.Without;
                report = best.Value.Report;
                if (best.Value.Narrow != null)
                {
                    keys.Narrow[best.Value.Place] = best.Value.Narrow;
                    if (best.Value.Hosted)
                    {
                        keys.Content[best.Value.Target] = best.Value.Narrow;
                    }
                }
            }
            Record(plan, report, chosen, without, keys.Narrow, keys.Content);
            return report;
        }

        // Where the places and the left-out sources are, by walk order
        private static void Record(Plan plan, LateMaterializationReport report, List<(Relation Target, StoreDataColumnsRelation Place)> chosen, HashSet<Relation> without, Dictionary<Relation, HashSet<int>> narrow, Dictionary<Relation, HashSet<int>> content)
        {
            var walk = RowStorePlaces.Walk(plan.Relations);
            report.Proposed.AddRange(chosen);
            report.ProposedAt.AddRange(chosen.Select(x => walk.FindIndex(y => ReferenceEquals(x.Target, y))));
            // Empty for a place that stores whatever passes it
            report.NarrowAt.AddRange(chosen.Select(x => narrow.TryGetValue(x.Place, out var only) ? only.Order().ToList() : new List<int>()));
            report.HostedAt.AddRange(chosen.Select(x => content.ContainsKey(x.Target)));
            report.WithoutAt.AddRange(without.Select(x => walk.FindIndex(y => ReferenceEquals(x, y))).Order());
            report.Without.AddRange(without.Select(x => x is ReadRelation read ? read.NamedTable.DotSeperated : x is NormalizationRelation { Input: ReadRelation under } ? under.NamedTable.DotSeperated : "normalization").Order(StringComparer.Ordinal));
        }

        /// <summary>
        /// Decides a copy of a plan as that plan was decided.
        /// </summary>
        public static LateMaterializationReport Decide(Plan copy, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, LateMaterializationReport like, int minimumSaving = Cost.Threshold)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSaving);
            if (like.ProposedAt.Count == 0 && like.WithoutAt.Count == 0)
            {
                return Analyze(copy, connectorManager, functions, parallelism, minimumSaving: minimumSaving);
            }
            var walk = RowStorePlaces.Walk(copy.Relations);
            if (like.ProposedAt.Concat(like.WithoutAt).Any(x => x < 0 || x >= walk.Count))
            {
                // Not the same plan, the caller sees that
                return Analyze(copy, connectorManager, functions, parallelism, minimumSaving: minimumSaving);
            }
            var chosen = like.ProposedAt.Select(x => (Target: walk[x], Place: new StoreDataColumnsRelation() { Input = walk[x] })).ToList();
            var without = like.WithoutAt.Select(x => walk[x]).ToHashSet((IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance);
            var trial = new Trial() { Without = without, MinimumSaving = minimumSaving };
            trial.Proposed.UnionWith(chosen.Select(x => x.Place));
            for (int i = 0; i < chosen.Count && i < like.NarrowAt.Count; i++)
            {
                if (like.NarrowAt[i].Count > 0)
                {
                    trial.Narrow[chosen[i].Place] = like.NarrowAt[i].ToHashSet();
                    if (i < like.HostedAt.Count && like.HostedAt[i])
                    {
                        trial.Content[chosen[i].Target] = like.NarrowAt[i].ToHashSet();
                    }
                }
            }
            RowStorePlaces.Insert(copy.Relations, chosen);
            LateMaterializationReport report;
            try
            {
                report = Analyze(copy, connectorManager, functions, parallelism, false, trial).Report;
            }
            finally
            {
                RowStorePlaces.Take(copy.Relations, chosen.Select(x => x.Place).ToList());
            }
            Record(copy, report, chosen, without, trial.Narrow, trial.Content);
            return report;
        }

        // Everything the admitted stores save, less what they cost
        private static long Total(LateMaterializationReport report)
        {
            return report.Hosts.Where(x => x.Admitted).Sum(x => x.Net) + report.MidPlan.Where(x => x.Admitted).Sum(x => x.Net);
        }

        // One more place: over the stores under it, or their values
        private static (LateMaterializationReport Report, HashSet<Relation> Without, HashSet<int>? Narrow, bool Hosted)? Try(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, Trial keys,
            List<(Relation Target, StoreDataColumnsRelation Place)> chosen, Relation point, StoreDataColumnsRelation place, HashSet<Relation> without, bool values, HashSet<int>? onSource = null)
        {
            // A source that can hold stores hosts the grouped columns itself
            if (onSource != null && !without.Contains(point) && keys.SourceKeys.TryGetValue(point, out var names) && names != null)
            {
                var hosted = TryCore(plan, connectorManager, functions, parallelism, keys, chosen, point, place, without, values, onSource, true);
                // Taken only when the trial saw the source host
                if (hosted != null && hosted.Value.Report.Hosts.Any(x => ReferenceEquals(x.Host, point)))
                {
                    return hosted;
                }
                if (keys.Left <= 0)
                {
                    return null;
                }
            }
            return TryCore(plan, connectorManager, functions, parallelism, keys, chosen, point, place, without, values, onSource, false);
        }

        private static (LateMaterializationReport Report, HashSet<Relation> Without, HashSet<int>? Narrow, bool Hosted)? TryCore(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, Trial keys,
            List<(Relation Target, StoreDataColumnsRelation Place)> chosen, Relation point, StoreDataColumnsRelation place, HashSet<Relation> without, bool values, HashSet<int>? onSource, bool hostedBySource)
        {
            var places = chosen.Append((Target: point, Place: place)).ToList();
            var left = new HashSet<Relation>(without, ReferenceEqualityComparer.Instance);
            var narrowing = keys.Narrow;
            var content = keys.Content;
            if (onSource != null)
            {
                narrowing = new Dictionary<Relation, HashSet<int>>(keys.Narrow, ReferenceEqualityComparer.Instance) { [place] = onSource };
                if (hostedBySource)
                {
                    // The source keeps its row store for its other columns
                    content = new Dictionary<Relation, HashSet<int>>(keys.Content, ReferenceEqualityComparer.Instance) { [point] = onSource };
                }
                else
                {
                    // The place holds these columns in the source's stead
                    left.Add(point);
                }
            }
            RowStorePlaces.Insert(plan.Relations, places);
            try
            {
                // A source under the place stores only if that pays
                for (int round = 0; round < 4 && keys.Left > 0; round++)
                {
                    keys.Left--;
                    var trial = new Trial() { Without = left, SourceKeys = keys.SourceKeys, SinkKeys = keys.SinkKeys, MinimumSaving = keys.MinimumSaving, Narrow = narrowing, Content = content };
                    trial.Proposed.UnionWith(places.Select(x => x.Place));
                    var (report, analysis) = Analyze(plan, connectorManager, functions, parallelism, false, trial);
                    // Every further look is an analysis the budget pays for
                    keys.Left -= analysis?.Looks ?? 0;
                    if (analysis == null || report.Skipped.Length > 0 || !analysis.PlaceHosts.TryGetValue(place, out var hosts))
                    {
                        return null;
                    }
                    // A source a place by hand asked for keeps its store
                    var declined = hosts.Where(x => !analysis.AskedHosts.Contains(x) && (values || !report.Hosts.Any(y => ReferenceEquals(y.Host, x) && y.Admitted))).Where(x => !left.Contains(x)).ToList();
                    if (declined.Count == 0)
                    {
                        // Every place tried must pay
                        bool pays = places.All(x => report.MidPlan.Any(y => ReferenceEquals(y.Relation, x.Place) && y.Admitted));
                        // An aggregate above groups by some of its columns only:
                        // holding just those lets it group on the reference
                        if (onSource != null)
                        {
                            return pays ? (report, left, onSource, hostedBySource) : null;
                        }
                        if (keys.Left > 0 && analysis.GroupedAt.TryGetValue(place, out var only) && only.Count > 0 && !analysis.GroupsOn(place))
                        {
                            keys.Left--;
                            var narrow = new Dictionary<Relation, HashSet<int>>(keys.Narrow, ReferenceEqualityComparer.Instance) { [place] = only };
                            var narrowed = new Trial() { Without = left, SourceKeys = keys.SourceKeys, SinkKeys = keys.SinkKeys, MinimumSaving = keys.MinimumSaving, Narrow = narrow, Content = content };
                            narrowed.Proposed.UnionWith(places.Select(x => x.Place));
                            var (other, otherAnalysis) = Analyze(plan, connectorManager, functions, parallelism, false, narrowed);
                            keys.Left -= otherAnalysis?.Looks ?? 0;
                            bool otherPays = otherAnalysis != null && other.Skipped.Length == 0 && places.All(x => other.MidPlan.Any(y => ReferenceEquals(y.Relation, x.Place) && y.Admitted));
                            if (otherPays && (!pays || Total(other) > Total(report)))
                            {
                                return (other, left, only, false);
                            }
                        }
                        return pays ? (report, left, null, false) : null;
                    }
                    left.UnionWith(declined);
                }
                return null;
            }
            catch (Exception e) when (e is not Connectors.RowStoreKeyLookupException)
            {
                // Unreadable with this place: the place is not taken
                return null;
            }
            finally
            {
                RowStorePlaces.Take(plan.Relations, places.Select(x => x.Place).ToList());
            }
        }

        /// <summary>
        /// Puts the places a report proposes into the plan, before Run.
        /// </summary>
        public static void Place(Plan plan, LateMaterializationReport report)
        {
            RowStorePlaces.Insert(plan.Relations, report.Proposed);
        }

        private static (LateMaterializationReport Report, Analysis? Analysis) Analyze(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, bool everyPlace, Trial? trial)
        {
            var report = new LateMaterializationReport();
            if (RowStoreHostCollector.UsesRowStores(plan.Relations))
            {
                report.Skip("the plan has stores placed by hand");
                return (report, null);
            }
            var scan = new ReferenceScan();
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                scan.Visit(plan.Relations[i], null!);
            }
            if (scan.Shared)
            {
                report.Skip("a relation is used in two places");
                return (report, null);
            }
            // What a store must save for each row to be placed
            int bar = trial?.MinimumSaving ?? Cost.Threshold;
            var barred = new List<(Relation Aggregate, Relation Place)>();
            Analysis analysis;
            Analysis Walk(List<(Relation Aggregate, Relation Place)> without)
            {
                var walked = new Analysis(plan.Relations, connectorManager, functions, parallelism, scan, trial) { Barred = without };
                for (int i = 0; i < plan.Relations.Count; i++)
                {
                    walked.Root(i);
                }
                return walked;
            }
            while (true)
            {
                analysis = Walk(barred);
                // A grouping a later branch undid: walked again without it
                var undone = analysis.RecheckGroupKeys();
                if (undone.Count == 0)
                {
                    break;
                }
                barred.AddRange(undone);
            }
            // A bar another undone grouping caused is lifted again
            for (int i = 0; i < barred.Count; i++)
            {
                var fewer = barred.Where((x, at) => at != i).ToList();
                var retried = Walk(fewer);
                // Kept only when no aggregate loses a grouping for it
                if (retried.RecheckGroupKeys().Count == 0 && analysis.GroupKeys.All(x => retried.GroupKeys.TryGetValue(x.Key, out var kept) && x.Value.All(kept.Contains)))
                {
                    analysis = retried;
                    barred = fewer;
                    i--;
                }
            }
            Settle(analysis);
            foreach (var (host, table, addsCopy) in analysis.Hosts)
            {
                // A column read before any stored copy saves nothing
                var own = analysis.All.Where(x => ReferenceEquals(x.Producer, host) && x.Host).ToList();
                var columns = own.Where(x => x.Copies > 0).ToList();
                var readers = Readers(columns);
                // Columns that cost more than they save are dropped, never all
                bool dropped = true;
                while (dropped)
                {
                    dropped = false;
                    foreach (var reader in readers.Keys.ToList())
                    {
                        var without = columns.Where(x => !x.Readers.ContainsKey(reader)).ToList();
                        if (without.Count > 0 && without.Count < columns.Count && Gain(own, without, addsCopy) >= Gain(own, columns, addsCopy))
                        {
                            columns = without;
                            readers = Readers(without);
                            dropped = true;
                            break;
                        }
                    }
                }
                double saving = columns.Sum(x => x.Width * x.Copies);
                // The reference is kept where a column would have been
                double copies = Sites(columns).Values.Sum();
                double cost = saving - Gain(own, columns, addsCopy);
                var candidate = new RowStoreCandidate()
                {
                    Host = host,
                    Table = table,
                    Columns = columns.Select(x => x.Position).ToList(),
                    Copies = copies,
                    Fetches = readers.Count,
                    Saving = (long)Math.Round(saving),
                    Cost = (long)Math.Round(cost)
                };
                if (columns.Count == 0)
                {
                    candidate.Reason = "no column passes a stored copy before it is read";
                }
                else if (candidate.Net < bar && !analysis.AskedHosts.Contains(host))
                {
                    candidate.Reason = $"saves {candidate.Net} bytes per row, under {bar}";
                }
                else
                {
                    candidate.Admitted = true;
                }
                report.Hosts.Add(candidate);
            }
            if (analysis.Mismatch != null)
            {
                report.Skip(analysis.Mismatch);
            }
            var judged = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
            foreach (var producer in analysis.All.Where(x => (!x.Host || OwnStoresOnlyForTests) && x.Copies > 0 && CanStandAlone(x.Producer) && !analysis.ExactRoot(x.Producer)).GroupBy(x => x.Producer, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance))
            {
                var output = analysis.OutputOf(producer.Key);
                // References the place keeps, counted apart from its values
                var nested = producer.Where(x => x.Inner != null && !x.Left).ToList();
                if (nested.Count == 0 && !producer.Any(x => x.Twice))
                {
                    // Judged here: without a value to store it keeps nothing
                    judged.Add(producer.Key);
                }
                // Only what the relation itself gives out can be stored after it
                var columns = producer.Where(x => x.Inner == null && Array.IndexOf(output, x) >= 0).ToList();
                if (columns.Count == 0 && nested.Count == 0 && producer.Any(x => x.Inner != null))
                {
                    // Only references that stay in the row pass here
                    continue;
                }
                if (columns.Count == 0)
                {
                    // Reported as before, there is nothing here to store
                    columns = producer.Where(x => x.Inner == null && x.From == null).ToList();
                }
                if (columns.Count == 0 && nested.Count == 0)
                {
                    // Only fetched copies of stored columns, nothing to store
                    continue;
                }
                // Counted per row of the tables that stay, see Cost.Repeat
                double scale = analysis.Repeats(producer.Key, columns.Concat(nested)) ? Cost.Repeat : 1;
                var (positions, saving, cost) = Place(output, columns, nested, scale);
                // Columns read early cost a fetch each time: left out when that is better
                bool dropped = true;
                while (dropped)
                {
                    dropped = false;
                    foreach (var reader in Readers(columns).Keys.ToList())
                    {
                        var without = columns.Where(x => !x.Readers.ContainsKey(reader)).ToList();
                        if (without.Count == 0 || without.Count == columns.Count)
                        {
                            continue;
                        }
                        var (fewer, lessSaving, lessCost) = Place(output, without, nested, scale);
                        if (fewer.Count > 0 && lessSaving - lessCost >= saving - cost)
                        {
                            columns = without;
                            (positions, saving, cost) = (fewer, lessSaving, lessCost);
                            dropped = true;
                            break;
                        }
                    }
                }
                if (positions.Count == 0 && nested.Count > 0 && nested.Select(x => x.Store).Distinct((IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance).Count() < 2)
                {
                    // No value is stored: one reference alone stays in the row
                    nested.ForEach(x => x.Left = true);
                    nested = new List<Origin>();
                    (positions, saving, cost) = Place(output, columns, nested, scale);
                    if (!producer.Any(x => x.Twice))
                    {
                        judged.Add(producer.Key);
                    }
                }
                // ForceOn asks for every place, a place by hand for itself
                bool asked = everyPlace || (producer.Key is StoreDataColumnsRelation && !analysis.Proposed(producer.Key));
                if (saving >= bar || asked)
                {
                    var candidate = new MidPlanCandidate()
                    {
                        Producer = producer.Key.GetType().Name,
                        Columns = columns.Count,
                        References = nested.Select(x => x.Store).Distinct((IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance).Count(),
                        Saving = saving,
                        Relation = producer.Key,
                        Positions = positions,
                        Cost = cost
                    };
                    // With every column stored the rewrite places nothing
                    bool stores = positions.Count > 0 && positions.Count < output.Length;
                    // A store of references alone may keep no column
                    stores |= nested.Count > 0 && producer.Key is StoreDataColumnsRelation;
                    candidate.Admitted = stores && analysis.Mismatch == null && (candidate.Net >= bar || asked) && !(trial?.Rejected.Contains(producer.Key) ?? false);
                    report.MidPlan.Add(candidate);
                }
            }
            report.Growing.AddRange(analysis.Growing);
            foreach (var (place, hosts) in analysis.Places)
            {
                // The rewrite keeps the references when two or more pass
                if (hosts >= 1 && analysis.Mismatch == null && !analysis.Proposed(place) && !report.MidPlan.Any(x => ReferenceEquals(x.Relation, place)))
                {
                    // A place judged above to keep nothing gets no store
                    report.MidPlan.Add(new MidPlanCandidate() { Producer = place.GetType().Name, Columns = 0, Saving = 0, Relation = place, Admitted = !judged.Contains(place) });
                }
            }
            foreach (var (union, columns) in analysis.Unions)
            {
                report.Unions.Add(union, columns);
            }
            foreach (var (aggregate, groupings) in analysis.GroupKeys)
            {
                report.GroupKeys.Add(aggregate, groupings);
            }
            var admittedStores = report.MidPlan.Where(x => x.Admitted && x.Relation != null && x.Relation is not StoreDataColumnsRelation).Select(x => x.Relation!).ToHashSet((IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance);
            int looks = trial?.Looks ?? 0;
            var declined = trial?.Own?.Where(x => !admittedStores.Contains(x)).ToList();
            if (trial != null && declined != null && declined.Count > 0 && report.Skipped.Length == 0)
            {
                // A known store that stopped paying is read without, for good
                var rejected = new HashSet<Relation>(trial.Rejected, ReferenceEqualityComparer.Instance);
                rejected.UnionWith(declined);
                var without = new Trial()
                {
                    Without = trial.Without,
                    SourceKeys = trial.SourceKeys,
                    SinkKeys = trial.SinkKeys,
                    Own = admittedStores,
                    Looks = looks + 1,
                    MinimumSaving = trial.MinimumSaving,
                    Rejected = rejected,
                    Narrow = trial.Narrow,
                    Content = trial.Content
                };
                without.Proposed.UnionWith(trial.Proposed);
                return Analyze(plan, connectorManager, functions, parallelism, everyPlace, without);
            }
            if (trial?.Own != null)
            {
                // The known stores only grow, so the looks end
                admittedStores.UnionWith(trial.Own);
            }
            bool known = trial?.Own != null && trial.Own.SetEquals(admittedStores);
            // Looked at again until the known stores are the admitted
            if (!known && looks <= analysis.UnionCount && looks < MaxLooks && analysis.HasUnion && (admittedStores.Count > 0 || trial?.Own != null) && report.Skipped.Length == 0)
            {
                var again = new Trial()
                {
                    Without = trial?.Without ?? new HashSet<Relation>(ReferenceEqualityComparer.Instance),
                    SourceKeys = trial?.SourceKeys ?? new Dictionary<Relation, IReadOnlyList<string>?>(ReferenceEqualityComparer.Instance),
                    SinkKeys = trial?.SinkKeys ?? new Dictionary<Relation, IReadOnlyList<int>?>(ReferenceEqualityComparer.Instance),
                    Own = admittedStores,
                    Looks = looks + 1,
                    MinimumSaving = trial?.MinimumSaving ?? Cost.Threshold,
                    Rejected = trial?.Rejected ?? new HashSet<Relation>(ReferenceEqualityComparer.Instance),
                    Narrow = trial?.Narrow ?? new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance),
                    Content = trial?.Content ?? new Dictionary<Relation, HashSet<int>>(ReferenceEqualityComparer.Instance)
                };
                if (trial != null)
                {
                    again.Proposed.UnionWith(trial.Proposed);
                }
                return Analyze(plan, connectorManager, functions, parallelism, everyPlace, again);
            }
            if (!known && trial?.Own != null)
            {
                foreach (var late in report.MidPlan.Where(x => x.Admitted && x.Relation != null && x.Relation is not StoreDataColumnsRelation && !trial.Own.Contains(x.Relation)))
                {
                    // Out of looks: its unions were read without it
                    late.Admitted = false;
                }
            }
            analysis.Looks = looks;
            return (report, analysis);
        }

        // Which references each place keeps, as the rewrite will decide
        private static void Settle(Analysis analysis)
        {
            // An inner place first, what it leaves passes on
            foreach (var place in analysis.Places.Keys)
            {
                var behind = analysis.All.Where(x => ReferenceEquals(x.Producer, place) && x.Inner != null).ToList();
                var free = behind.GroupBy(x => x.Store, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance).Where(x => !x.Any(y => y.Immediate)).ToList();
                bool values = analysis.All.Any(x => ReferenceEquals(x.Producer, place) && x.Inner == null && x.From == null && !x.Host && x.Copies > 0);
                // One reference alone would only be swapped for another
                var kept = values || free.Count >= 2 ? free.SelectMany(x => x).ToHashSet() : new HashSet<Origin>();
                foreach (var column in behind.Where(x => !kept.Contains(x)))
                {
                    column.Left = true;
                }
            }
        }

        // Where the columns sit in the output, what storing them saves and costs
        private static (List<int> Positions, long Saving, long Cost) Place(Origin?[] output, List<Origin> columns, List<Origin>? nested = null, double scale = 1)
        {
            nested ??= new List<Origin>();
            var positions = new List<int>();
            double heap = 0;
            for (int i = 0; i < output.Length; i++)
            {
                if (output[i] != null && columns.Contains(output[i]!))
                {
                    // A column given out twice is stored twice
                    positions.Add(i);
                    heap += output[i]!.Width;
                }
            }
            double references = 0;
            foreach (var store in nested.GroupBy(x => x.Store, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance))
            {
                // One reference a store: kept here, not behind
                heap += Cost.Reference;
                references += Cost.Reference * Places(store.SelectMany(x => x.Held)).Values.Sum();
            }
            var all = columns.Concat(nested).ToList();
            // Heap copy, index entry, held references, a fetch per reader
            // The index holds the hash of the stored values
            double index = Cost.Hash + Cost.Reference + sizeof(long) + Cost.Verification;
            double fetches = Math.Max(1, Readers(all).Values.Sum());
            long saving = (long)Math.Round(columns.Sum(x => x.Width * x.Copies) + references);
            // Its rows are as many as the copies saved
            long cost = (long)Math.Round((heap + index) * scale + Cost.Reference * Places(all.SelectMany(x => x.Held)).Values.Sum() + Cost.Fetch * fetches);
            return (positions, saving, cost);
        }

        // Readers point at these relations themselves, no store goes around one
        internal static bool CanStandAlone(Relation relation)
        {
            return relation is not ExchangeRelation && relation is not SubStreamRootRelation && relation is not RootRelation;
        }

        // What storing the columns saves per row, less all it costs
        private static double Gain(List<Origin> own, List<Origin> columns, bool addsCopy)
        {
            if (columns.Count == 0)
            {
                return 0;
            }
            // Without keys the heap is an added copy.
            // A keyed host keeps a reference and hash, and verifies.
            double identity = addsCopy ? Heap(columns) : Cost.Reference + Cost.Hash + Cost.Verification + KeptToo(own, columns);
            return columns.Sum(x => x.Width * x.Copies) - Cost.Reference * Places(columns.SelectMany(x => x.Held)).Values.Sum() - identity - Cost.Fetch * Readers(columns).Values.Sum();
        }

        // Every place that keeps a copy of one of the columns
        private static Dictionary<Relation, double> Sites(List<Origin> columns)
        {
            return Places(columns.SelectMany(x => x.Sites));
        }

        // Each place once, by its largest share
        private static Dictionary<Relation, double> Places(IEnumerable<KeyValuePair<Relation, double>> shares)
        {
            var places = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            foreach (var (place, share) in shares)
            {
                places[place] = places.TryGetValue(place, out var before) ? Math.Max(before, share) : share;
            }
            return places;
        }

        // Heap bytes per row, a column sent twice counts once
        private static double Heap(List<Origin> columns)
        {
            return columns.GroupBy(x => x.Column).Sum(x => (double)x.First().Width);
        }

        // A column sent twice and stored once stays in the host too:
        // the heap is an added copy of it
        private static double KeptToo(List<Origin> own, List<Origin> columns)
        {
            var kept = own.Where(x => !columns.Contains(x)).Select(x => x.Column).ToHashSet();
            return Heap(columns.Where(x => kept.Contains(x.Column)).ToList());
        }

        // Each place that reads a column back, by row share
        private static Dictionary<Relation, double> Readers(List<Origin> columns)
        {
            return Places(columns.SelectMany(x => x.Readers));
        }
    }
}
