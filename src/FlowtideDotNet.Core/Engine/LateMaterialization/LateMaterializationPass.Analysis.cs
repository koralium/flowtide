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
            // A store must save this much to be placed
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
            // Per union: the columns its inputs repeat where they give them
            private readonly Dictionary<Relation, HashSet<Origin>> _unionRepeated = new Dictionary<Relation, HashSet<Origin>>(ReferenceEqualityComparer.Instance);
            // A padded union's row share, for what it saves
            private readonly Dictionary<Relation, double> _unionShares = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
            private readonly Dictionary<Relation, double> _readShares = new Dictionary<Relation, double>(ReferenceEqualityComparer.Instance);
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

            public Analysis(List<Relation> relations, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, ReferenceScan scan)
            {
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

            // Hosts under a place by hand store whatever it saves
            public HashSet<Relation> AskedHosts { get; } = new HashSet<Relation>(ReferenceEqualityComparer.Instance);

            // Columns each union with null inputs passes on as references
            public Dictionary<Relation, List<int>> Unions { get; } = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance);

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

            private Origin Make(Relation producer, int position, bool host, int width, int column = -1)
            {
                var origin = new Origin() { Producer = producer, Position = position, Host = host, Width = width, Column = column };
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

            // The share readers pay for, never below the share that saves
            private double ReadShare(Relation relation)
            {
                return _readShares.TryGetValue(relation, out var share) ? share : Share(relation);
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
                double share = ReadShare(input) * Repeat(origin, input);
                // Counted for every origin, a store of its own pays fetches too
                origin.Readers[reader] = origin.Readers.TryGetValue(reader, out var before) ? before + share : share;
                // A stand-in is no place in the plan, its input is
                var producer = _standsFor.TryGetValue(reader, out var place) ? place : reader;
                return _loopDepth == 0 ? Make(producer, position, false, origin.Width) : null;
            }

            // Every column of the input is read by the reader
            private void Read(Origin?[] origins, Relation reader, Relation input)
            {
                var seen = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < origins.Length; i++)
                {
                    var origin = origins[i];
                    if (origin != null && !seen.Add(origin))
                    {
                        // A second name of one column is one read
                        origins[i] = Make(_standsFor.TryGetValue(reader, out var place) ? place : reader, i, false, origin.Width);
                        continue;
                    }
                    origins[i] = Read(origin, reader, i, input);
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
                        origins[i] = after;
                    }
                }
            }

            // The input keeps one copy of every column carried past it
            private void Stored(Origin?[] origins, double share, Relation input, Origin?[] before)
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
                        double repeat = Repeat(origins[i]!, rows);
                        origins[i]!.Sites.TryAdd(input, share * repeat);
                        // A null reference takes its 8 bytes too
                        origins[i]!.Held.TryAdd(input, ReadShare(rows) * repeat);
                    }
                }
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
                _shares[relation] = ShareOf(relation, inputs, Share);
                double readShare = ShareOf(relation, inputs, ReadShare);
                if (readShare != _shares[relation])
                {
                    _readShares[relation] = readShare;
                }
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
                        growth = Joined(join.Left, join.Right, join.Type);
                        break;
                    case JoinRelation join:
                        growth = Joined(join.Left, join.Right, join.Type);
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
                        growth = GrowthOf(store.Input);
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

            private Growth Joined(Relation left, Relation right, JoinType type)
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
                if (second.Grows)
                {
                    Stays(left, repeated);
                }
                if (first.Grows)
                {
                    Stays(right, repeated);
                }
                return new Growth(true, repeated, both.Unseen);
            }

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
            private double ShareOf(Relation relation, List<Relation> inputs, Func<Relation, double> share)
            {
                if (relation is StandardOutputExchangeReferenceRelation output && output.RelationId >= 0 && output.RelationId < _relations.Count)
                {
                    var target = _relations[output.RelationId];
                    if (target is ExchangeRelation exchange && exchange.ExchangeKind is ScatterExchangeKind && exchange.Targets.Count > 0)
                    {
                        // A target without partitions of its own gets every row
                        int partitions = exchange.PartitionCount ?? exchange.Targets.Count;
                        int mine = output.TargetId >= 0 && output.TargetId < exchange.Targets.Count ? exchange.Targets[output.TargetId].PartitionIds.Count : 0;
                        return share(target) * (mine == 0 || partitions <= 0 ? 1 : Math.Min(1, (double)mine / partitions));
                    }
                    return share(target);
                }
                if (relation is ReferenceRelation reference && reference.RelationId >= 0 && reference.RelationId < _relations.Count)
                {
                    return share(_relations[reference.RelationId]);
                }
                if (inputs.Count == 0)
                {
                    return 1;
                }
                if (relation is SetRelation set && set.Operation == SetOperation.UnionAll)
                {
                    // The partitions come together again
                    return share == Share && _unionShares.TryGetValue(set, out var padded) ? padded : Math.Min(1, inputs.Sum(share));
                }
                // A join's rows follow its smallest input's part
                return inputs.Min(share);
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
                    var names = AskConnector(read.NamedTable.DotSeperated, () => _connectorManager.GetSourceFactory(read).GetRowStoreKeyColumns(read));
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
                    origins[i] = Make(read, i, keys != null, Width(read, column), column);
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
                Hosts.Add((normalization, read != null ? read.NamedTable.DotSeperated : "normalization", false));
                for (int i = 0; i < length; i++)
                {
                    int column = normalization.EmitSet ? normalization.Emit[i] : i;
                    if (normalization.KeyIndex.Contains(column))
                    {
                        continue;
                    }
                    int width = column >= 0 && column < widths.Length ? widths[column] : Cost.UnknownWidth;
                    origins[i] = Make(normalization, i, true, width, column);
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
                for (int i = 0; i < origins.Length; i++)
                {
                    values[i] = origins[i] != null && !origins[i]!.Host;
                }
                Read(origins, values, place, place.Input);
                for (int i = 0; i < origins.Length && _loopDepth == 0; i++)
                {
                    // A column no host holds is a value here
                    origins[i] ??= Make(place, i, false, widths[i]);
                }
                origins = Emitted(place, origins);
                var hosts = new HashSet<Relation>(ReferenceEqualityComparer.Instance);
                for (int i = 0; i < origins.Length; i++)
                {
                    if (origins[i] == null)
                    {
                        continue;
                    }
                    if (origins[i]!.Host)
                    {
                        hosts.Add(origins[i]!.Producer);
                    }
                    else if (origins[i]!.Position != i)
                    {
                        // An origin's position is its place in the output
                        origins[i] = Make(place, i, false, origins[i]!.Width);
                    }
                }
                Places[place] = hosts.Count;
                // The source is the better place for what it can hold
                AskedHosts.UnionWith(hosts);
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
                    Stored(left, Share(join.Left), join.Left, leftBefore);
                    Stored(right, Share(join.Right), join.Right, rightBefore);
                    var both = left.Concat(right).ToArray();
                    return JoinOutput(join, both, left.Length);
                }
                var group = new GroupReads() { Group = join.MultiJoinGroup.Value };
                var origins = GroupJoin(join, group);
                var after = new Dictionary<Origin, Origin?>(ReferenceEqualityComparer.Instance);
                foreach (var (input, relation) in group.Inputs)
                {
                    double share = Share(relation);
                    var here = new HashSet<Origin>(ReferenceEqualityComparer.Instance);
                    for (int i = 0; i < input.Length; i++)
                    {
                        var origin = input[i];
                        if (origin == null || !here.Add(origin))
                        {
                            continue;
                        }
                        if (group.Rows || group.Read.Contains(origin))
                        {
                            // Read by a condition of the group, fetched under this input
                            var read = Read(origin, SideFetch(relation), i, relation);
                            after.TryAdd(origin, read);
                        }
                        else
                        {
                            // A group keeps each input once, whatever its joins
                            origin.Sites.TryAdd(relation, share * Repeat(origin, relation));
                            origin.Held.TryAdd(relation, ReadShare(relation) * Repeat(origin, relation));
                            after.TryAdd(origin, origin);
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

            private Origin?[] GroupSide(Relation input, GroupReads group)
            {
                if (input is MergeJoinRelation join && join.MultiJoinGroup == group.Group)
                {
                    var origins = GroupJoin(join, group);
                    _origins[input] = origins;
                    return (Origin?[])origins.Clone();
                }
                if (input is FilterRelation filter && filter.Input is MergeJoinRelation below && below.MultiJoinGroup == group.Group)
                {
                    var origins = FilterOrigins(filter, group);
                    _origins[input] = origins;
                    return (Origin?[])origins.Clone();
                }
                Visit(input, null!);
                var leaf = Of(input);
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
                // Every input has the same host columns, all of them pass
                Unions[set] = Enumerable.Range(0, origins.Length).Where(x => origins[x] != null && origins[x]!.Host).ToList();
                for (int i = 0; i < origins.Length; i++)
                {
                    // Values of several inputs are new values here
                    if (origins[i] != null && !origins[i]!.Host)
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

            // Host columns that pass a union whose inputs differ, see Pad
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
                for (int c = 0; c < length && !OwnStoresOnlyForTests; c++)
                {
                    bool kept = true;
                    foreach (var input in set.Inputs)
                    {
                        var origin = _origins[input][c];
                        if (origin != null && origin.Host)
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
                // An input with a host's reference has all its columns here:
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
                                has.Add(carried[c]!.Producer);
                            }
                        }
                        for (int c = 0; c < length; c++)
                        {
                            if (carried[c] != null && !ReferenceEquals(origins[c], carried[c]) && has.Contains(carried[c]!.Producer))
                            {
                                carried[c] = null;
                                changed = true;
                            }
                        }
                    }
                }
                double share = 1;
                bool any = false;
                for (int c = 0; c < length; c++)
                {
                    if (carried[c] == null)
                    {
                        continue;
                    }
                    any = true;
                    // Rows of an input without the column are not its rows
                    double rows = 0;
                    foreach (var input in set.Inputs)
                    {
                        rows += ReferenceEquals(_origins[input][c], carried[c]) ? Share(input) : 0;
                    }
                    share = Math.Min(share, rows);
                }
                if (!any)
                {
                    return null;
                }
                _unionShares[set] = share;
                // The rewrite passes on these columns and no others
                Unions[set] = Enumerable.Range(0, length).Where(x => carried[x] != null).ToList();
                return carried;
            }

            // The inputs carry the same host columns at the same places
            private static bool SameStored(Origin?[] first, Origin?[] other)
            {
                if (first.Length != other.Length)
                {
                    return false;
                }
                for (int i = 0; i < first.Length; i++)
                {
                    bool hostFirst = first[i] != null && first[i]!.Host;
                    bool hostOther = other[i] != null && other[i]!.Host;
                    if (hostFirst != hostOther || (hostFirst && !ReferenceEquals(first[i], other[i])))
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
                    keys = AskConnector(write.NamedObject.DotSeperated, () => _connectorManager.GetSinkFactory(write).GetRowStoreFetchKeyColumns(write));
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
                    Stored(origins, Share(write.Input), write, before);
                }
                Read(origins, write, write.Input);
                return origins;
            }
        }

        /// <summary>
        /// Decides which hosts get a store, the plan is not changed.
        /// </summary>
        public static LateMaterializationReport Analyze(Plan plan, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, bool everyPlace = false)
        {
            var report = new LateMaterializationReport();
            if (RowStoreHostCollector.UsesRowStores(plan.Relations))
            {
                report.Skip("the plan has stores placed by hand");
                return report;
            }
            var scan = new ReferenceScan();
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                scan.Visit(plan.Relations[i], null!);
            }
            if (scan.Shared)
            {
                report.Skip("a relation is used in two places");
                return report;
            }
            var analysis = new Analysis(plan.Relations, connectorManager, functions, parallelism, scan);
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                analysis.Root(i);
            }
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
                else if (candidate.Net < Cost.Threshold && !analysis.AskedHosts.Contains(host))
                {
                    candidate.Reason = $"saves {candidate.Net} bytes per row, under {Cost.Threshold}";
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
            foreach (var producer in analysis.All.Where(x => (!x.Host || OwnStoresOnlyForTests) && x.Copies > 0 && CanStandAlone(x.Producer) && !analysis.ExactRoot(x.Producer)).GroupBy(x => x.Producer, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance))
            {
                var output = analysis.OutputOf(producer.Key);
                // Only what the relation itself gives out can be stored after it
                var columns = producer.Where(x => Array.IndexOf(output, x) >= 0).ToList();
                if (columns.Count == 0)
                {
                    // Reported as before, there is nothing here to store
                    columns = producer.ToList();
                }
                var (positions, saving, cost) = Place(output, columns);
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
                        var (fewer, lessSaving, lessCost) = Place(output, without);
                        if (fewer.Count > 0 && lessSaving - lessCost >= saving - cost)
                        {
                            columns = without;
                            (positions, saving, cost) = (fewer, lessSaving, lessCost);
                            dropped = true;
                            break;
                        }
                    }
                }
                // ForceOn asks for every place, a place by hand for itself
                bool asked = everyPlace || producer.Key is StoreDataColumnsRelation;
                if (saving >= Cost.Threshold || asked)
                {
                    var candidate = new MidPlanCandidate()
                    {
                        Producer = producer.Key.GetType().Name,
                        Columns = columns.Count,
                        Saving = saving,
                        Relation = producer.Key,
                        Positions = positions,
                        Cost = cost
                    };
                    // With every column stored the rewrite places nothing
                    candidate.Admitted = positions.Count > 0 && positions.Count < output.Length && analysis.Mismatch == null && (candidate.Net >= Cost.Threshold || asked);
                    report.MidPlan.Add(candidate);
                }
            }
            report.Growing.AddRange(analysis.Growing);
            foreach (var (place, hosts) in analysis.Places)
            {
                // The rewrite keeps the references when two or more pass
                if (hosts >= 1 && analysis.Mismatch == null && !report.MidPlan.Any(x => ReferenceEquals(x.Relation, place)))
                {
                    report.MidPlan.Add(new MidPlanCandidate() { Producer = place.GetType().Name, Columns = 0, Saving = 0, Relation = place, Admitted = true });
                }
            }
            foreach (var (union, columns) in analysis.Unions)
            {
                report.Unions.Add(union, columns);
            }
            return report;
        }

        // Where the columns sit in the output, what storing them saves and costs
        private static (List<int> Positions, long Saving, long Cost) Place(Origin?[] output, List<Origin> columns)
        {
            var positions = new List<int>();
            double keptWidth = 0;
            double heap = 0;
            for (int i = 0; i < output.Length; i++)
            {
                if (output[i] != null && columns.Contains(output[i]!))
                {
                    // A column given out twice is stored twice
                    positions.Add(i);
                    heap += output[i]!.Width;
                }
                else
                {
                    // The index keeps a copy of every column that stays
                    keptWidth += output[i]?.Width ?? Cost.UnknownWidth;
                }
            }
            // The heap copy, the index entry, a reference per site, a fetch per reader
            double index = keptWidth + Cost.Hash + Cost.Reference + sizeof(long) + Cost.Verification;
            double fetches = Math.Max(1, Readers(columns).Values.Sum());
            long saving = (long)Math.Round(columns.Sum(x => x.Width * x.Copies));
            long cost = (long)Math.Round(heap + index + Cost.Reference * Sites(columns).Values.Sum() + Cost.Fetch * fetches);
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
