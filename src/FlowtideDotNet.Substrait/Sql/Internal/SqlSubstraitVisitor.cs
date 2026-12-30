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

using FlowtideDotNet.Substrait.Exceptions;
using FlowtideDotNet.Substrait.Modifier;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using SqlParser;
using SqlParser.Ast;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;

namespace FlowtideDotNet.Substrait.Sql.Internal
{
    internal class SqlSubstraitVisitor : SqlBaseVisitor<RelationData?, object?>
    {
        private readonly TablesMetadata tablesMetadata;
        private readonly SqlPlanBuilder sqlPlanBuilder;
        private readonly SqlFunctionRegister sqlFunctionRegister;
        private readonly Dictionary<string, CTEContainer> cteContainers;
        private readonly Dictionary<string, ExchangeContainer> exchangeRelations;
        private readonly Dictionary<string, ViewContainer> viewRelations;
        private string? subStreamName;
        private int exchangeTargetIdCounter;
        private readonly List<Relation> subRelations;
        private readonly Stack<EmitData> scopeStack = new Stack<EmitData>();

        private SqlExpressionVisitor CreateExpressionVisitor(IReadOnlyDictionary<string, Expression>? columnAliases = null)
        {
            return new SqlExpressionVisitor(sqlFunctionRegister, q => this.Visit(q, null), scopeStack.ToList(), columnAliases);
        }

        public SqlSubstraitVisitor(SqlPlanBuilder sqlPlanBuilder, SqlFunctionRegister sqlFunctionRegister)
        {
            this.sqlPlanBuilder = sqlPlanBuilder;
            this.sqlFunctionRegister = sqlFunctionRegister;
            tablesMetadata = sqlPlanBuilder._tablesMetadata;
            cteContainers = new Dictionary<string, CTEContainer>(StringComparer.OrdinalIgnoreCase);
            exchangeRelations = new Dictionary<string, ExchangeContainer>(StringComparer.OrdinalIgnoreCase);
            viewRelations = new Dictionary<string, ViewContainer>(StringComparer.OrdinalIgnoreCase);
            subRelations = new List<Relation>();
        }

        public List<Relation> GetRelations(Sequence<Statement> statements)
        {
            subRelations.Clear();
            foreach (var statement in statements)
            {
                var relData = Visit(statement, default);
                if (relData == null)
                {
                    continue;
                }
                subRelations.Add(relData.Relation);
            }

            // When the plan uses substreams every root must belong to one, an unwrapped
            // root would be built in every substream and duplicate its sink writes.
            if (subRelations.Any(x => x is SubStreamRootRelation) &&
                subRelations.Any(x => x is not SubStreamRootRelation))
            {
                throw new InvalidOperationException(
                    "The plan mixes substream statements with top level statements. When SUBSTREAM is used, every INSERT must be placed inside a substream, a top level insert would run in every substream and duplicate its output.");
            }

            return subRelations;
        }

        protected override RelationData? VisitInsertStatement(Statement.Insert insert, object? state)
        {
            var source = Visit(insert.InsertOperation.Source!, state);

            Debug.Assert(source != null);

            NamedStruct? tableSchema = null;

            tablesMetadata.TryGetTable(insert.InsertOperation.Name.Values.Select(x => x.Value).ToList(), out var existingTableMetadata);

            if (insert.InsertOperation.Columns != null && insert.InsertOperation.Columns.Count > 0)
            {
                tableSchema = new NamedStruct()
                {
                    Names = insert.InsertOperation.Columns.Select(x => x.Value).ToList(),
                    Struct = new FlowtideDotNet.Substrait.Type.Struct()
                    {
                        Types = insert.InsertOperation.Columns.Select(x => new AnyType() { Nullable = true } as SubstraitBaseType).ToList()
                    }
                };
            }
            else
            {
                var names = source.EmitData.GetNames();
                var types = source.EmitData.GetTypes();

                if (existingTableMetadata != null)
                {
                    for (int i = 0; i < names.Count; i++)
                    {
                        int nameIndex = -1;
                        for (int b = 0; b < existingTableMetadata.Schema.Names.Count; b++)
                        {
                            if (existingTableMetadata.Schema.Names[b].Equals(names[i], StringComparison.OrdinalIgnoreCase))
                            {
                                nameIndex = b;
                                break;
                            }
                        }
                        if (nameIndex < 0)
                        {
                            throw new SubstraitParseException($"Column '{names[i]}' does not exist in table '{insert.InsertOperation.Name.ToSql()}'");
                        }
                        names[i] = existingTableMetadata.Schema.Names[nameIndex];
                        types[i] = existingTableMetadata.Schema.Struct!.Types[nameIndex];
                    }
                }

                tableSchema = new NamedStruct()
                {
                    Names = names.ToList(),
                    Struct = new FlowtideDotNet.Substrait.Type.Struct()
                    {
                        Types = types
                    }
                };
            }

            List<string>? primaryKeyNames = null;
            if (insert.InsertOperation is FlowtideInsertOperation flowtideInsertOperation)
            {
                primaryKeyNames = ResolvePrimaryKeyNames(flowtideInsertOperation, tableSchema);
            }

            var writeRelation = new WriteRelation()
            {
                Input = source.Relation,
                NamedObject = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = insert.InsertOperation.Name.Values.Select(x => x.Value).ToList() },
                TableSchema = tableSchema,
                Overwrite = insert.InsertOperation.Overwrite,
                PrimaryKeyNames = primaryKeyNames
            };

            Relation relation = writeRelation;
            if (subStreamName != null)
            {
                relation = new SubStreamRootRelation()
                {
                    Input = writeRelation,
                    Name = subStreamName
                };
            }

            return new RelationData(relation, source.EmitData);
        }

        /// <summary>
        /// Matches declared primary keys against the written columns.
        /// Returns the names with table schema casing.
        /// </summary>
        private static List<string> ResolvePrimaryKeyNames(FlowtideInsertOperation insertOperation, NamedStruct tableSchema)
        {
            var primaryKeyNames = new List<string>();
            foreach (var primaryKey in insertOperation.PrimaryKeys)
            {
                var nameIndex = -1;
                for (int i = 0; i < tableSchema.Names.Count; i++)
                {
                    if (tableSchema.Names[i].Equals(primaryKey.Value, StringComparison.OrdinalIgnoreCase))
                    {
                        nameIndex = i;
                        break;
                    }
                }
                if (nameIndex < 0)
                {
                    throw new SubstraitParseException($"Primary key column '{primaryKey.Value}' is not written to table '{insertOperation.Name.ToSql()}', all declared primary keys must be part of the insert.");
                }

                var name = tableSchema.Names[nameIndex];
                if (primaryKeyNames.Contains(name))
                {
                    throw new SubstraitParseException($"Primary key column '{primaryKey.Value}' is declared more than once for table '{insertOperation.Name.ToSql()}'.");
                }
                primaryKeyNames.Add(name);
            }
            return primaryKeyNames;
        }

        protected override RelationData? VisitCreateView(Statement.CreateView createView, object? state)
        {
            var relationData = Visit(createView.Query, state);
            Debug.Assert(relationData != null);

            bool isBuffered = false;
            bool isRowStore = false;
            bool isDistributed = false;
            Expressions.FieldReference? scatterField = default;
            int? partitionCount = default;
            if (createView.Options != null && createView.Options is CreateTableOptions.With withOptions)
            {

                foreach (var opt in withOptions.OptionsList)
                {
                    if (opt is SqlOption.KeyValue kvOption)
                    {
                        var upperName = kvOption.Name.ToString().ToUpper();
                        if (upperName == SqlTextResources.Buffered)
                        {
                            var val = kvOption.Value.ToSql();
                            if (string.Equals(val, bool.TrueString, StringComparison.OrdinalIgnoreCase))
                            {
                                isBuffered = true;
                            }
                        }
                        else if (upperName == SqlTextResources.RowStore)
                        {
                            var val = kvOption.Value.ToSql();
                            if (string.Equals(val, bool.TrueString, StringComparison.OrdinalIgnoreCase))
                            {
                                isRowStore = true;
                            }
                        }
                        else if (upperName == SqlTextResources.Distributed)
                        {
                            var val = kvOption.Value.ToSql();
                            if (string.Equals(val, bool.TrueString, StringComparison.OrdinalIgnoreCase))
                            {
                                isDistributed = true;
                            }
                        }
                        else if (upperName == SqlTextResources.ScatterBy)
                        {
                            if (kvOption.Value is Expression.Identifier scatterIdentifier)
                            {
                                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                                // Do a lookup on the partition by field
                                var exprData = exprVisitor.Visit(scatterIdentifier, relationData.EmitData);
                                if (exprData.Expr is Expressions.FieldReference fieldReference)
                                {
                                    scatterField = fieldReference;
                                }
                                else
                                {
                                    throw new SubstraitParseException("SCATTER_BY expects a field reference.");
                                }
                            }
                            else
                            {
                                throw new SubstraitParseException("SCATTER_BY expects an identifier.");
                            }
                        }
                        else if (upperName == SqlTextResources.PartitionCount)
                        {
                            if (int.TryParse(kvOption.Value.ToSql(), out var partitionCountValue))
                            {
                                partitionCount = partitionCountValue;
                            }
                            else
                            {
                                throw new SubstraitParseException($"Invalid partition count expected a number got '{kvOption.Value.ToSql()}'");
                            }
                        }
                        else
                        {
                            throw new SubstraitParseException($"Unknown option '{kvOption.Name}' in create view statement");
                        }
                    }

                }
            }

            var relation = relationData.Relation;
            
            var viewName = createView.Name.ToSql();

            if (isRowStore && isDistributed)
            {
                // An exchange gives its readers values, not references
                throw new SubstraitParseException("ROW_STORE cannot be combined with DISTRIBUTED. Put ROW_STORE on a view that reads one partition of the distributed view.");
            }
            if (isBuffered)
            {
                relation = new BufferRelation()
                {
                    Input = relation
                };
            }
            if (isRowStore)
            {
                // The planner places a row store here, behind the buffer
                relation = new StoreDataColumnsRelation()
                {
                    Input = relation
                };
            }
            if (isDistributed)
            {
                ExchangeKind? exchangeKind;
                if (scatterField != null)
                {
                    exchangeKind = new ScatterExchangeKind()
                    {
                        Fields = [scatterField]
                    };
                }
                else
                {
                    exchangeKind = new BroadcastExchangeKind();
                }
                var exchangeRelation = new ExchangeRelation()
                {
                    Input = relation,
                    ExchangeKind = exchangeKind,
                    PartitionCount = partitionCount,
                    Targets = new List<ExchangeTarget>()
                };

                // Add the exchange relation to a lookup table so usage of the view can add to the targets.
                exchangeRelations.Add(createView.Name.ToSql(), new ExchangeContainer(relationData.EmitData, subRelations.Count, relation.OutputLength, exchangeRelation, subStreamName));

                if (subStreamName == null)
                {
                    relation = exchangeRelation;
                }
                else
                {
                    // Add a sub stream root relation to mark in the plan that this is a sub stream.
                    relation = new SubStreamRootRelation()
                    {
                        Input = exchangeRelation,
                        Name = subStreamName
                    };
                }

                subRelations.Add(relation);
            }
            else
            {
                if (scatterField != null)
                {
                    throw new SubstraitParseException("SCATTER_BY can only be used on a distributed view");
                }
                if (partitionCount != null)
                {
                    throw new SubstraitParseException("PARTITION_COUNT can only be used on a distributed view");
                }
                viewRelations.Add(viewName, new ViewContainer(relationData.EmitData, relation, relation.OutputLength));
            }

            return default;
        }

        protected override RelationData? VisitCreateTable(Statement.CreateTable createTable, object? state)
        {
            var tableName = string.Join(".", createTable.Element.Name.Values.Select(x => x.Value));
            var columnNames = createTable.Element.Columns.Select(x => x.Name.Value).ToList();

            NamedStruct schema = new NamedStruct()
            {
                Names = columnNames,
                Struct = new Struct()
                {
                    Types = createTable.Element.Columns.Select(x => SqlToSubstraitType.GetType(x.DataType)).ToList()
                }
            };

            tablesMetadata.AddTable(tableName, schema);
            return null;
        }

        protected override RelationData? VisitQuery(Query query, object? state)
        {
            if (query.With != null)
            {


                foreach (var with in query.With.CteTables)
                {
                    var emitDataExtractor = new EmitDataExtractorVisitor(tablesMetadata, sqlFunctionRegister);
                    var cteEmitData = emitDataExtractor.Visit(with.Query, state);
                    if (cteEmitData == null)
                    {
                        throw new InvalidOperationException("Could not extract emit information from with query");
                    }
                    var alias = with.Alias.Name.ToSql();
                    var container = new CTEContainer(alias, cteEmitData, cteEmitData.GetNames().Count, with.Query.Body);

                    cteContainers.Add(alias, container);
                    var p = Visit(with.Query, state);

                    if (p == null)
                    {
                        throw new SubstraitParseException($"Could not create a plan for CTE '{alias}'");
                    }

                    // Check if this is recursive CTE
                    if (container.UsageCounter > 0)
                    {
                        p = new RelationData(new IterationRelation()
                        {
                            LoopPlan = p.Relation,
                            IterationName = alias
                        }, p.EmitData);
                    }
                    var plan = new Plan()
                    {
                        Relations = new List<Relation>()
                        {
                            p.Relation
                        }
                    };
                    // Remove from containers since it will be added as a view now.
                    cteContainers.Remove(alias);
                    // With queries should be registered as views in the plan
                    // So they can be reused multiple times in the query
                    viewRelations.Add(alias, new ViewContainer(p.EmitData, p.Relation, p.Relation.OutputLength));
                    tablesMetadata.AddTable(alias, cteEmitData.GetNamedStruct());
                }
            }
            var node = Visit(query.Body, state);

            if (node == null)
            {
                throw new InvalidOperationException("Could not create a plan from the query");
            }
            if (query.OrderBy != null && query.OrderBy.Expressions != null)
            {
                scopeStack.Push(node.EmitData);
                try
                {
                    var exprVisitor = CreateExpressionVisitor();
                    List<Expressions.SortField> sortFields = new List<Expressions.SortField>();
                    foreach (var o in query.OrderBy.Expressions)
                    {
                        var expr = exprVisitor.Visit(o.Expression, node.EmitData);
                        var sortDirection = GetSortDirection(o);

                        sortFields.Add(new Expressions.SortField()
                        {
                            Expression = expr.Expr,
                            SortDirection = sortDirection
                        });
                    }

                    if (node.Relation is FetchRelation fetch)
                    {
                        var rel = new TopNRelation()
                        {
                            Input = fetch.Input,
                            Sorts = sortFields,
                            Count = fetch.Count,
                            Offset = fetch.Offset
                        };
                        // Add the order by before the fetch, since the fetch can come from the TOP N in the select.
                        node = new RelationData(rel, node.EmitData);
                    }
                }
                finally
                {
                    scopeStack.Pop();
                }
            }
            return node;
        }

        private static Expressions.SortDirection GetSortDirection(OrderByExpression o)
        {
            Expressions.SortDirection sortDirection;

            // Find the sort direction of this field
            if (o.Asc != null)
            {
                if (o.Asc.Value)
                {
                    if (o.NullsFirst != null)
                    {
                        if (o.NullsFirst.Value)
                        {
                            sortDirection = Expressions.SortDirection.SortDirectionAscNullsFirst;
                        }
                        else
                        {
                            sortDirection = Expressions.SortDirection.SortDirectionAscNullsLast;
                        }
                    }
                    else
                    {
                        sortDirection = Expressions.SortDirection.SortDirectionAscNullsFirst;
                    }
                }
                else
                {
                    if (o.NullsFirst != null)
                    {
                        if (o.NullsFirst.Value)
                        {
                            sortDirection = Expressions.SortDirection.SortDirectionDescNullsFirst;
                        }
                        else
                        {
                            sortDirection = Expressions.SortDirection.SortDirectionDescNullsLast;
                        }
                    }
                    else
                    {
                        sortDirection = Expressions.SortDirection.SortDirectionDescNullsLast;
                    }
                }
            }
            else
            {
                if (o.NullsFirst != null)
                {
                    if (o.NullsFirst.Value)
                    {
                        sortDirection = Expressions.SortDirection.SortDirectionAscNullsFirst;
                    }
                    else
                    {
                        sortDirection = Expressions.SortDirection.SortDirectionAscNullsLast;
                    }
                }
                else
                {
                    sortDirection = Expressions.SortDirection.SortDirectionAscNullsFirst;
                }
            }
            return sortDirection;
        }

        protected override RelationData? VisitSelect(Select select, object? state)
        {
            RelationData? outNode = default;
            if (select.From != null)
            {
                var firstTable = select.From[0];
                outNode = Visit(firstTable, state);

                if (outNode == null)
                {
                    throw new SubstraitParseException("Could not parse FROM statement");
                }

                for (int i = 1; i < select.From.Count; i++)
                {
                    var otherTable = select.From[i];
                    var otherOut = Visit(otherTable, outNode.EmitData);

                    if (otherOut == null)
                    {
                        throw new SubstraitParseException("Could not parse FROM statement");
                    }

                    var joinRel = new JoinRelation()
                    {
                        Left = outNode.Relation,
                        Right = otherOut.Relation,
                        Type = JoinType.Inner,
                        Expression = new FlowtideDotNet.Substrait.Expressions.Literals.BoolLiteral() { Value = true }
                    };

                    EmitData joinEmitData = new EmitData();
                    joinEmitData.Add(outNode.EmitData, 0);
                    joinEmitData.Add(otherOut.EmitData, outNode.Relation.OutputLength);

                    outNode = new RelationData(joinRel, joinEmitData);

                }
            }

            if (outNode == null)
            {
                if (select.Projection != null)
                {
                    return VisitSelectWithoutFrom(select.Projection);
                }
                else
                {
                    throw new NotImplementedException("Only queries that does 'FROM' with potential joins is supported at this time");
                }
            }

            scopeStack.Push(outNode.EmitData);
            try
            {
                if (select.Selection != null)
                {
                    ContainsWindowFunctionVisitor containsWindowSelectFunctionVisitor = new ContainsWindowFunctionVisitor(sqlFunctionRegister);
                    bool selectionContainsWindow = containsWindowSelectFunctionVisitor.Visit(select.Selection, default);

                    // Select list aliases the where clause uses, e.g. 'WHERE rownum <= 1' on a ROW_NUMBER() alias
                    var filterAliases = GetAliasesUsedInFilter(select, containsWindowSelectFunctionVisitor.Identifiers, outNode.EmitData);

                    // Window functions behind such an alias must be computed before the filter,
                    // the projection then reads that column instead of computing it again
                    outNode = VisitFilterAliasWindowFunctions(filterAliases.Values, outNode);

                    if (selectionContainsWindow)
                    {
                        // Does not include expressions from the window functions in the emit data
                        outNode = VisitFilterWithWindowExpressions(select.Selection, containsWindowSelectFunctionVisitor, outNode, filterAliases);
                    }
                    else
                    {
                        var exprVisitor = CreateExpressionVisitor(filterAliases);
                        var expr = exprVisitor.Visit(select.Selection, outNode.EmitData);
                        outNode = new RelationData(new FilterRelation()
                        {
                            Input = outNode.Relation,
                            Condition = expr.Expr
                        }, outNode.EmitData);
                    }
                }

            ContainsAggregateVisitor containsAggregateVisitor = new ContainsAggregateVisitor(sqlFunctionRegister);
            bool containsAggregate = select.GroupBy != null;
            if (select.Having != null)
            {
                containsAggregate |= containsAggregateVisitor.Visit(select.Having, default);
            }

            bool containsWindow = false;
            ContainsWindowFunctionVisitor containsWindowFunctionVisitor = new ContainsWindowFunctionVisitor(sqlFunctionRegister);

            if (select.Projection != null)
            {
                foreach (var item in select.Projection)
                {
                    containsAggregate |= containsAggregateVisitor.VisitSelectItem(item);
                    containsWindow |= containsWindowFunctionVisitor.VisitSelectItem(item);
                }
            }

            if (containsWindow)
            {
                outNode = VisitWindow(containsWindowFunctionVisitor, outNode);
            }

            if (containsAggregate)
            {
                outNode = VisitSelectAggregate(select, containsAggregateVisitor, outNode);
            }

            if (select.Projection != null)
            {
                outNode = VisitProjection(select.Projection, outNode);
            }

            if (select.Distinct != null)
            {
                if (outNode == null)
                {
                    throw new InvalidOperationException("DISTINCT statement is not supported without a FROM statement");
                }
                var setRelation = new SetRelation()
                {
                    Operation = SetOperation.UnionDistinct,
                    Inputs = new List<Relation>()
                    {
                        outNode.Relation
                    }
                };
                outNode = new RelationData(setRelation, outNode.EmitData);
            }

            if (select.Top != null)
            {
                if (outNode == null)
                {
                    throw new InvalidOperationException("TOP statement is not supported without a FROM statement");
                }

                if (select.Top.Quantity is TopQuantity.Constant topConstant)
                {
                    var literal = topConstant.Quantity;
                    outNode = new RelationData(new FetchRelation()
                    {
                        Input = outNode.Relation,
                        Count = (int)literal
                    }, outNode.EmitData);
                }
                else if (select.Top.Quantity is TopQuantity.TopExpression topExpression)
                {
                    var literal = topExpression.Expression?.AsLiteral()?.Value?.AsNumber();
                    if (literal == null)
                    {
                        throw new NotSupportedException("Only numeric literal values are supported in the TOP statement");
                    }
                    outNode = new RelationData(new FetchRelation()
                    {
                        Input = outNode.Relation,
                        Count = int.Parse(literal.Value)
                    }, outNode.EmitData);
                }
                else
                {
                    throw new SubstraitParseException("TOP statement only supports constant values");
                }
            }
            }
            finally
            {
                scopeStack.Pop();
            }

            return outNode;
        }

        /// <summary>
        /// Finds the select list aliases that the where clause refers to, e.g. 'WHERE rownum &lt;= 1'
        /// where rownum is declared in the select list. Columns of the input win over an alias.
        /// </summary>
        private static Dictionary<string, Expression> GetAliasesUsedInFilter(Select select, IReadOnlySet<string> filterIdentifiers, EmitData emitData)
        {
            var aliases = new Dictionary<string, Expression>(StringComparer.OrdinalIgnoreCase);

            if (select.Projection == null || filterIdentifiers.Count == 0)
            {
                return aliases;
            }

            foreach (var item in select.Projection)
            {
                if (item is not SelectItem.ExpressionWithAlias exprAlias)
                {
                    continue;
                }
                string alias = exprAlias.Alias;
                if (!filterIdentifiers.Contains(alias) || aliases.ContainsKey(alias))
                {
                    continue;
                }
                var identifier = new Expression.CompoundIdentifier(new Sequence<Ident>(new List<Ident>() { new Ident(alias) }));
                if (emitData.TryGetEmitIndex(identifier, out _, out _, out _))
                {
                    continue;
                }
                aliases.Add(alias, exprAlias.Expression);
            }

            return aliases;
        }

        /// <summary>
        /// Computes the window functions that the where clause reaches through a select list alias,
        /// so the filter and the projection share one window relation.
        /// </summary>
        private RelationData VisitFilterAliasWindowFunctions(IEnumerable<Expression> aliasExpressions, RelationData parent)
        {
            var containsWindowFunctionVisitor = new ContainsWindowFunctionVisitor(sqlFunctionRegister);
            bool containsWindow = false;
            foreach (var aliasExpression in aliasExpressions)
            {
                containsWindow |= containsWindowFunctionVisitor.Visit(aliasExpression, default);
            }

            if (!containsWindow)
            {
                return parent;
            }

            return VisitWindow(containsWindowFunctionVisitor, parent);
        }

        private RelationData VisitFilterWithWindowExpressions(
            Expression filter,
            ContainsWindowFunctionVisitor containsWindowFunctionVisitor,
            RelationData parent,
            IReadOnlyDictionary<string, Expression>? columnAliases = null)
        {
            var windowResult = VisitWindow(containsWindowFunctionVisitor, parent);

            var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister, columnAliases: columnAliases);
            var expr = exprVisitor.Visit(filter, windowResult.EmitData);

            var filterRelation = new FilterRelation()
            {
                Input = windowResult.Relation,
                Condition = expr.Expr
            };

            List<int> emitList = new List<int>();
            for (int i = 0; i < parent.EmitData.Count; i++)
            {
                emitList.Add(i);
            }

            filterRelation.Emit = emitList;
            
            var outNode = new RelationData(filterRelation, parent.EmitData);
            return outNode;
        }

        /// <summary>
        /// Helper class to keep partitions and sortings as a key for dictionary.
        /// This allows grouping window functions that share the same partitions and sortings together
        /// </summary>
        private class WindowGroup
        {
            public WindowGroup(List<Expressions.Expression> partitionBy, List<Expressions.SortField> sortings)
            {
                PartitionBy = partitionBy;
                Sortings = sortings;
            }

            public List<Expressions.Expression> PartitionBy { get; }
            public List<Expressions.SortField> Sortings { get; }

            public override bool Equals(object? obj)
            {
                if (obj is not WindowGroup other)
                {
                    return false;
                }
                if (PartitionBy.Count != other.PartitionBy.Count)
                {
                    return false;
                }
                if (Sortings.Count != other.Sortings.Count)
                {
                    return false;
                }
                for (int i = 0; i < PartitionBy.Count; i++)
                {
                    if (!PartitionBy[i].Equals(other.PartitionBy[i]))
                    {
                        return false;
                    }
                }
                for (int i = 0; i < Sortings.Count; i++)
                {
                    if (!Sortings[i].Equals(other.Sortings[i]))
                    {
                        return false;
                    }
                }
                return true;
            }

            public override int GetHashCode()
            {
                HashCode hashCode = new HashCode();

                foreach (var partition in PartitionBy)
                {
                    hashCode.Add(partition);
                }

                foreach (var sort in Sortings)
                {
                    hashCode.Add(sort);
                }

                return hashCode.ToHashCode();
            }
        }

        private RelationData VisitWindow(ContainsWindowFunctionVisitor containsWindowFunctionVisitor, RelationData parent)
        {
            var outputData = parent;

            Dictionary<WindowGroup, List<(Expression.Function, Expressions.WindowFunction, SubstraitBaseType)>> windowOperators = 
                new Dictionary<WindowGroup, List<(Expression.Function, Expressions.WindowFunction, SubstraitBaseType)>>();

            // Go through the found functions, we create one relation per window function at this time
            foreach (var windowFunction in containsWindowFunctionVisitor.WindowFunctions)
            {
                // Already computed, for example hoisted before a where clause that filters on its alias
                if (outputData.EmitData.TryGetEmitIndex(windowFunction, out _, out _, out _))
                {
                    continue;
                }
                if (!sqlFunctionRegister.TryGetWindowMapper(windowFunction.Name, out var mapper))
                {
                    throw new NotSupportedException($"Window function '{windowFunction.Name}' is not supported");
                }
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);

                var aggregateResponse = mapper(windowFunction, exprVisitor, outputData.EmitData);
                var mappedWindowFunction = aggregateResponse.WindowFunction;
                List<Expressions.Expression> partitionByExpressions = new List<Expressions.Expression>();
                List<Expressions.SortField> sortFields = new List<Expressions.SortField>();
                if (windowFunction.Over is WindowType.WindowSpecType windowSpec)
                {
                    if (windowSpec.Spec.PartitionBy != null)
                    {
                        foreach (var partition in windowSpec.Spec.PartitionBy)
                        {
                            var visitResult = exprVisitor.Visit(partition, outputData.EmitData);
                            partitionByExpressions.Add(visitResult.Expr);
                        }
                    }
                    if (windowSpec.Spec.OrderBy != null)
                    {
                        foreach(var orderBy in windowSpec.Spec.OrderBy)
                        {
                            var expr = exprVisitor.Visit(orderBy.Expression, outputData.EmitData);
                            var sortDirection = GetSortDirection(orderBy);

                            sortFields.Add(new Expressions.SortField()
                            {
                                Expression = expr.Expr,
                                SortDirection = sortDirection
                            });
                        }
                    }

                    var windowGrouping = new WindowGroup(partitionByExpressions, sortFields);

                    if (!windowOperators.TryGetValue(windowGrouping, out var functions))
                    {
                        functions = new List<(Expression.Function, Expressions.WindowFunction, SubstraitBaseType)>();
                        windowOperators.Add(windowGrouping, functions);
                    }
                    functions.Add((windowFunction, mappedWindowFunction, aggregateResponse.Type));
                }
            }

            foreach(var windowGroup in windowOperators)
            {
                var windowRel = new ConsistentPartitionWindowRelation()
                {
                    Input = outputData.Relation,
                    OrderBy = windowGroup.Key.Sortings,
                    PartitionBy = windowGroup.Key.PartitionBy,
                    WindowFunctions = windowGroup.Value.Select(x => x.Item2).ToList()
                };

                var emitData = outputData.EmitData.Clone();

                for (int i = 0; i  < windowGroup.Value.Count; i++)
                {
                    // Hidden from '*', the column only exists so the projection can reference the function
                    emitData.Add(windowGroup.Value[i].Item1, emitData.Count, $"$window{i}", windowGroup.Value[i].Item3, hiddenFromWildcard: true);
                }


                outputData = new RelationData(windowRel, emitData);
            }

            return outputData;
        }

        /// <summary>
        /// The name a 'SESSION(...)' grouping is exposed under.
        /// </summary>
        private const string SessionWindowStartName = "window_start";

        private static bool IsSessionGrouping(SqlParser.Ast.Expression expression, [NotNullWhen(true)] out Expression.Function? function)
        {
            if (expression is Expression.Function candidate &&
                candidate.Over == null &&
                string.Equals(string.Join(".", candidate.Name.Values.Select(x => x.Value)), "session", StringComparison.OrdinalIgnoreCase))
            {
                function = candidate;
                return true;
            }
            function = null;
            return false;
        }

        /// <summary>
        /// Returns the accessor name, or null when it is neither.
        /// </summary>
        private static string? GetSessionAccessorName(Expression.Function function)
        {
            var name = string.Join(".", function.Name.Values.Select(x => x.Value));
            if (string.Equals(name, "session_start", StringComparison.OrdinalIgnoreCase))
            {
                return "session_start";
            }
            if (string.Equals(name, "session_end", StringComparison.OrdinalIgnoreCase))
            {
                return "session_end";
            }
            return null;
        }

        private static List<SqlParser.Ast.Expression> GetSessionArguments(Expression.Function function, string functionName)
        {
            var argList = BuiltInSqlFunctions.GetFunctionArguments(function.Args);
            if (argList.Args == null || argList.Args.Count != 3)
            {
                throw new SubstraitParseException($"{functionName} must have three arguments: (timestamp, gap_amount, gap_unit)");
            }

            var expressions = new List<SqlParser.Ast.Expression>();
            for (int i = 0; i < 3; i++)
            {
                if (argList.Args[i] is FunctionArg.Unnamed unnamed &&
                    unnamed.FunctionArgExpression is FunctionArgExpression.FunctionExpression funcArg)
                {
                    expressions.Add(funcArg.Expression);
                }
                else
                {
                    throw new SubstraitParseException($"{functionName} argument {i} is not a valid expression");
                }
            }
            return expressions;
        }

        /// <summary>
        /// A mismatch would silently return the grouping's session instead.
        /// </summary>
        private static void ValidateSessionAccessor(Expression.Function accessor, string accessorName, Expression.Function? sessionGrouping)
        {
            if (sessionGrouping == null)
            {
                throw new SubstraitParseException($"{accessorName} requires a 'SESSION(...)' expression in the GROUP BY");
            }

            var expected = GetSessionArguments(sessionGrouping, "SESSION");
            var actual = GetSessionArguments(accessor, accessorName);

            for (int i = 0; i < expected.Count; i++)
            {
                if (!expected[i].Equals(actual[i]))
                {
                    throw new SubstraitParseException(
                        $"{accessorName} argument {i} does not match the 'SESSION(...)' in the GROUP BY, expected '{expected[i].ToSql()}' but got '{actual[i].ToSql()}'");
                }
            }
        }

        /// <summary>
        /// A SESSION grouping becomes a window relation below the aggregate.
        /// The partition is the rest of the group by.
        /// </summary>
        private RelationData AddSessionWindowRelation(Select select, Expression.Function sessionGrouping, RelationData parent)
        {
            var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
            var argList = BuiltInSqlFunctions.GetFunctionArguments(sessionGrouping.Args);
            if (argList.Args == null || argList.Args.Count != 3)
            {
                throw new SubstraitParseException("SESSION must have three arguments: (timestamp, gap_amount, gap_unit)");
            }

            Expressions.Expression VisitArgument(int index)
            {
                if (argList.Args[index] is FunctionArg.Unnamed unnamed &&
                    unnamed.FunctionArgExpression is FunctionArgExpression.FunctionExpression funcArg)
                {
                    return exprVisitor.Visit(funcArg.Expression, parent.EmitData).Expr;
                }
                throw new SubstraitParseException($"SESSION argument {index} is not a valid expression");
            }

            var timestampExpression = VisitArgument(0);
            var gapAmount = VisitArgument(1);
            var gapUnit = VisitArgument(2);

            var partitionBy = new List<Expressions.Expression>();
            if (select.GroupBy is GroupByExpression.Expressions groupByExpressions)
            {
                foreach (var group in groupByExpressions.ColumnNames)
                {
                    if (ReferenceEquals(group, sessionGrouping))
                    {
                        continue;
                    }
                    partitionBy.Add(exprVisitor.Visit(group, parent.EmitData).Expr);
                }
            }

            var windowRelation = new ConsistentPartitionWindowRelation()
            {
                Input = parent.Relation,
                PartitionBy = partitionBy,
                OrderBy = new List<Expressions.SortField>()
                {
                    new Expressions.SortField()
                    {
                        Expression = timestampExpression,
                        SortDirection = Expressions.SortDirection.SortDirectionAscNullsFirst
                    }
                },
                WindowFunctions = new List<Expressions.WindowFunction>()
                {
                    new Expressions.WindowFunction()
                    {
                        ExtensionUrn = FunctionExtensions.FunctionsDatetime.Urn,
                        ExtensionName = FunctionExtensions.FunctionsDatetime.SessionWindow,
                        Arguments = new List<Expressions.Expression>() { gapAmount, gapUnit }
                    }
                }
            };

            var emitData = parent.EmitData.Clone();
            // Keyed by the SESSION node so the grouping resolves here.
            emitData.Add(sessionGrouping, emitData.Count, "$sessionwindow", new TimestampType(), hiddenFromWildcard: true);

            return new RelationData(windowRelation, emitData);
        }

        private RelationData VisitSelectAggregate(Select select, ContainsAggregateVisitor containsAggregateVisitor, RelationData parent)
        {
            Expression.Function? sessionGrouping = default;
            if (select.GroupBy is GroupByExpression.Expressions sessionSearch)
            {
                foreach (var group in sessionSearch.ColumnNames)
                {
                    if (IsSessionGrouping(group, out var found))
                    {
                        if (sessionGrouping != null)
                        {
                            throw new SubstraitParseException("Only one SESSION expression is supported in a GROUP BY");
                        }
                        sessionGrouping = found;
                    }
                }
            }
            if (sessionGrouping != null)
            {
                parent = AddSessionWindowRelation(select, sessionGrouping, parent);
            }
            var sessionGroupingEmitIndex = -1;

            var aggRel = new AggregateRelation()
            {
                Input = parent.Relation
            };
            aggRel.Measures = new List<AggregateMeasure>();
            Relation outputRelation = aggRel;

            EmitData aggEmitData = new EmitData();

            int emitcount = 0;

            if (select.GroupBy != null)
            {
                aggRel.Groupings = new List<AggregateGrouping>();
                var grouping = new AggregateGrouping()
                {
                    GroupingExpressions = new List<Expressions.Expression>()
                };
                aggRel.Groupings.Add(grouping);

                if (select.GroupBy is GroupByExpression.Expressions groupByExpressions)
                {
                    foreach (var group in groupByExpressions.ColumnNames)
                    {
                        var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                        var result = exprVisitor.Visit(group, parent.EmitData);
                        grouping.GroupingExpressions.Add(result.Expr);

                        var isSession = ReferenceEquals(group, sessionGrouping);
                        aggEmitData.Add(group, emitcount, isSession ? SessionWindowStartName : result.Name, result.Type);
                        if (isSession)
                        {
                            // Also reachable by name, like hopping and tumbling.
                            aggEmitData.AddWithAlias(
                                new Expression.CompoundIdentifier(new Sequence<Ident>(new List<Ident>() { new Ident(SessionWindowStartName) })),
                                emitcount);
                            sessionGroupingEmitIndex = emitcount;
                        }
                        emitcount++;
                    }
                }
                else
                {
                    throw new SubstraitParseException("Only column names are supported in GROUP BY");
                }
            }

            foreach (var foundMeasure in containsAggregateVisitor.AggregateFunctions)
            {
                var accessorName = GetSessionAccessorName(foundMeasure);
                if (accessorName != null)
                {
                    ValidateSessionAccessor(foundMeasure, accessorName, sessionGrouping);

                    if (accessorName == "session_start")
                    {
                        // The start is the grouping column, not a measure.
                        aggEmitData.AddWithAlias(foundMeasure, sessionGroupingEmitIndex);
                        continue;
                    }
                }

                var mapper = sqlFunctionRegister.GetAggregateMapper(foundMeasure.Name);
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);

                Expressions.Expression? filter = default;
                if (foundMeasure.Filter != null)
                {
                    filter = exprVisitor.Visit(foundMeasure.Filter, parent.EmitData).Expr;
                }

                var aggregateResponse = mapper(foundMeasure, exprVisitor, parent.EmitData);
                // Carry the resolved return type onto the function (Substrait places output_type on
                // AggregateFunction). Measures that need a typed output for empty groups (e.g. sum0) read it.
                aggregateResponse.AggregateFunction.OutputType = aggregateResponse.Type;
                aggRel.Measures.Add(new AggregateMeasure()
                {
                    Filter = filter,
                    Measure = aggregateResponse.AggregateFunction
                });
                aggEmitData.Add(foundMeasure, emitcount, $"$expr{emitcount}", aggregateResponse.Type);
                emitcount++;
            }

            if (select.Having != null)
            {
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                outputRelation = new FilterRelation()
                {
                    Condition = exprVisitor.Visit(select.Having, aggEmitData).Expr,
                    Input = aggRel
                };
            }

            return new RelationData(outputRelation, aggEmitData);
        }

        private RelationData? VisitSelectWithoutFrom(SqlParser.Sequence<SelectItem> selects)
        {
            EmitData projectEmitData = new EmitData();
            var emitData = new EmitData();
            List<Expressions.Expression> expressions = new List<Expressions.Expression>();
            int outputCounter = 0;
            foreach (var s in selects)
            {
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                if (s is SelectItem.ExpressionWithAlias exprAlias)
                {
                    var condition = exprVisitor.Visit(exprAlias.Expression, emitData);
                    expressions.Add(condition.Expr);
                    projectEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(exprAlias.Alias) })), outputCounter, exprAlias.Alias, condition.Type);
                    outputCounter++;
                }
                else if (s is SelectItem.UnnamedExpression unnamedExpr)
                {
                    var condition = exprVisitor.Visit(unnamedExpr.Expression, emitData);
                    expressions.Add(condition.Expr);
                    projectEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(condition.Name) })), outputCounter, condition.Name, condition.Type);
                    outputCounter++;
                }
                else if (s is SelectItem.Wildcard)
                {
                    throw new NotImplementedException("Wildcard in select without from is not supported");
                }
                else if (s is SelectItem.QualifiedWildcard qualifiedWildcard)
                {
                    throw new NotImplementedException("Qualified wildcard in select without from is not supported");
                }
                else
                {
                    throw new InvalidOperationException("Unsupported select item");
                }
            }
            return new RelationData(new VirtualTableReadRelation()
            {
                BaseSchema = new NamedStruct()
                {
                    Names = projectEmitData.GetNames().ToList(),
                    Struct = new Struct()
                    {
                        Types = projectEmitData.GetTypes().ToList()
                    }
                },
                Values = new VirtualTable()
                {
                    Expressions = new List<Expressions.StructExpression>()
                    {
                        new Expressions.StructExpression()
                        {
                            Fields = expressions
                        }
                    }
                }
            }, projectEmitData);
        }

        private RelationData? VisitProjection(SqlParser.Sequence<SelectItem> selects, RelationData parent)
        {
            EmitData projectEmitData = new EmitData();
            List<FlowtideDotNet.Substrait.Expressions.Expression> expressions = new List<FlowtideDotNet.Substrait.Expressions.Expression>();
            List<int> emitList = new List<int>();
            int emitCounter = parent.Relation.OutputLength;
            int outputCounter = 0;
            foreach (var s in selects)
            {
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                if (s is SelectItem.ExpressionWithAlias exprAlias)
                {
                    var condition = exprVisitor.Visit(exprAlias.Expression, parent.EmitData);
                    expressions.Add(condition.Expr);
                    projectEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(exprAlias.Alias) })), outputCounter, exprAlias.Alias, condition.Type);
                    outputCounter++;
                    emitList.Add(emitCounter);
                    emitCounter++;
                }
                else if (s is SelectItem.UnnamedExpression unnamedExpr)
                {
                    var condition = exprVisitor.Visit(unnamedExpr.Expression, parent.EmitData);
                    expressions.Add(condition.Expr);
                    projectEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(condition.Name) })), outputCounter, condition.Name, condition.Type);
                    outputCounter++;
                    emitList.Add(emitCounter);
                    emitCounter++;
                }
                else if (s is SelectItem.Wildcard)
                {
                    var parentExpressions = parent.EmitData.GetExpressions();
                    AddExpressionsFromWildcard(parentExpressions, expressions, projectEmitData, emitList, ref outputCounter, ref emitCounter);
                }
                else if (s is SelectItem.QualifiedWildcard qualifiedWildcard)
                {
                    var parentExpressions = parent.EmitData.GetExpressions(qualifiedWildcard.Name);
                    AddExpressionsFromWildcard(parentExpressions, expressions, projectEmitData, emitList, ref outputCounter, ref emitCounter);
                }
                else
                {
                    throw new InvalidOperationException("Unsupported select item");
                }
            }
            var projectRel = new ProjectRelation()
            {
                Input = parent.Relation,
                Expressions = expressions,
                Emit = emitList
            };
            return new RelationData(projectRel, projectEmitData);
        }

        private static void AddExpressionsFromWildcard(
            IReadOnlyList<EmitData.ExpressionInformation> parentExpressions,
            List<Expressions.Expression> expressions,
            EmitData projectEmitData,
            List<int> emitList,
            ref int outputCounter,
            ref int emitCounter)
        {
            for (int i = 0; i < parentExpressions.Count; i++)
            {
                var expr = new Expressions.DirectFieldReference()
                {
                    ReferenceSegment = new Expressions.StructReferenceSegment()
                    {
                        Field = parentExpressions[i].Index
                    }
                };
                expressions.Add(expr);
                projectEmitData.Add(parentExpressions[i].Expression[0], outputCounter, parentExpressions[i].Name, parentExpressions[i].Type);
                outputCounter++;
                emitList.Add(emitCounter);
                emitCounter++;
            }
        }

        protected override RelationData? VisitTableWithJoins(TableWithJoins tableWithJoins, object? state)
        {
            ArgumentNullException.ThrowIfNull(tableWithJoins.Relation);

            RelationData? parent = null;
            if (IsTableFunction(tableWithJoins.Relation))
            {
                parent = VisitTableFunctionRoot(tableWithJoins.Relation);
            }
            else
            {
                parent = Visit(tableWithJoins.Relation, state);
            }

            Debug.Assert(parent != null);
            if (tableWithJoins.Joins != null)
            {
                foreach (var join in tableWithJoins.Joins)
                {
                    if (IsTableFunction(join.Relation))
                    {
                        parent = VisitTableFunctionJoin(join, parent);
                    }
                    else
                    {
                        parent = VisitJoin(join, parent, state);
                    }
                    Debug.Assert(parent != null);
                }
            }
            return parent;
        }

        private static bool IsTableFunction(TableFactor? tableFactor)
            => tableFactor is TableFactor.Table table && table.Args != null;

        private static void GetTableFunctionNameAndArgs(TableFactor tableFactor, out IReadOnlyList<string> name, out Sequence<FunctionArg> args)
        {
            if (tableFactor is TableFactor.Table table &&
                table.Args != null)
            {
                name = table.Name.Values.Select(x => x.Value).ToList();
                args = table.Args.Arguments;
                return;
            }
            throw new InvalidOperationException("Table factor is not a table function");
        }

        private RelationData MapTableProviderTableFunction(TableProviderTableFunctionResult tableProviderRelationData)
        {
            // Build the dictionary with old reference ids to the new reference ids
            Dictionary<int, int> oldRefIdToNew = new Dictionary<int, int>();
            int startId = this.subRelations.Count;
            for (int i = 0; i < tableProviderRelationData.SubRelations.Count; i++)
            {
                oldRefIdToNew.Add(i, startId + i);
            }
            var referenceRemapVisitor = new ReferenceRemapVisitor(oldRefIdToNew);
            // Handle sub relations, must update any references to their new ids
            for (int i = 0; i < tableProviderRelationData.SubRelations.Count; i++)
            {
                var remapped = referenceRemapVisitor.Visit(tableProviderRelationData.SubRelations[i], default);
                this.subRelations.Add(remapped);
            }
            var remappedMain = referenceRemapVisitor.Visit(tableProviderRelationData.MainRelation, default);
            return new RelationData(remappedMain, tableProviderRelationData.EmitData);
        }

        private RelationData VisitTableFunctionRoot(TableFactor tableFactor)
        {
            GetTableFunctionNameAndArgs(tableFactor, out var name, out var args);

            var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
            if (tablesMetadata.TryHandleTableFunction(name, new TableProviderTableFunctionArguments(args, tableFactor.Alias?.Name.Value, exprVisitor, new EmitData(), default, default, default), out var tableProviderRelationData))
            {
                return MapTableProviderTableFunction(tableProviderRelationData);
            }

            var tableFunctionMapper = sqlFunctionRegister.GetTableMapper(string.Join(".", name));
            

            var tableFunction = tableFunctionMapper(
                new SqlTableFunctionArgument(args, tableFactor.Alias?.Name.Value, exprVisitor, new EmitData())
                );
            var rel = new TableFunctionRelation()
            {
                TableFunction = tableFunction
            };

            EmitData emitData = new EmitData();
            for (int i = 0; i < tableFunction.TableSchema.Names.Count; i++)
            {
                SubstraitBaseType type = new AnyType();
                if (tableFunction.TableSchema.Struct != null)
                {
                    type = tableFunction.TableSchema.Struct.Types[i];
                }
                emitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(tableFunction.TableSchema.Names[i]) })), i, tableFunction.TableSchema.Names[i], type);
            }

            return new RelationData(rel, emitData);
        }

        private RelationData VisitTableFunctionJoin(Join join, RelationData parent)
        {
            ArgumentNullException.ThrowIfNull(join.Relation);

            GetTableFunctionNameAndArgs(join.Relation, out var name, out var args);


            JoinType? joinType = default;
            Expression? onCondition = default;
            if (join.JoinOperator is JoinOperator.LeftOuter leftOuterJoin)
            {
                joinType = JoinType.Left;
                if (leftOuterJoin.JoinConstraint is JoinConstraint.On on)
                {
                    onCondition = on.Expression;
                }
            }
            else if (join.JoinOperator is JoinOperator.Inner innerJoin)
            {
                joinType = JoinType.Inner;
                if (innerJoin.JoinConstraint is JoinConstraint.On on)
                {
                    onCondition = on.Expression;
                }
            }
            else
            {
                throw new NotImplementedException($"Join type '{join.JoinOperator!.GetType().Name}' is not yet supported for table function with joins in SQL mode.");
            }

            var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
            // try and fetch table function info from providers
            if (tablesMetadata.TryHandleTableFunction(name, new TableProviderTableFunctionArguments(args, join.Relation?.Alias?.Name.Value, exprVisitor, parent.EmitData, parent.Relation, joinType, onCondition), out var tableProviderRelationData))
            {
                return MapTableProviderTableFunction(tableProviderRelationData);
            }

            var tableFunctionMapper = sqlFunctionRegister.GetTableMapper(string.Join(".", name));
            
            var tableFunction = tableFunctionMapper(
                new SqlTableFunctionArgument(args, join.Relation?.Alias?.Name.Value, exprVisitor, parent.EmitData)
                );

            EmitData tableFuncEmitData = new EmitData();
            for (int i = 0; i < tableFunction.TableSchema.Names.Count; i++)
            {
                SubstraitBaseType type = new AnyType();
                if (tableFunction.TableSchema.Struct != null)
                {
                    type = tableFunction.TableSchema.Struct.Types[i];
                }
                tableFuncEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(tableFunction.TableSchema.Names[i]) })), tableFuncEmitData.Count, tableFunction.TableSchema.Names[i], type);
            }

            // Create the emit data for the table function with the parent data
            EmitData joinEmitData = new EmitData();
            joinEmitData.Add(parent.EmitData, 0);
            joinEmitData.Add(tableFuncEmitData, parent.Relation.OutputLength);
            var rel = new TableFunctionRelation()
            {
                TableFunction = tableFunction,
                Input = parent.Relation
            };

            if (join.JoinOperator is JoinOperator.LeftOuter leftOuter)
            {
                rel.Type = JoinType.Left;

                if (leftOuter.JoinConstraint is JoinConstraint.On on)
                {
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    rel.JoinCondition = condition.Expr;
                }
            }
            else if (join.JoinOperator is JoinOperator.Inner inner)
            {
                rel.Type = JoinType.Inner;

                if (inner.JoinConstraint is JoinConstraint.On on)
                {
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    rel.JoinCondition = condition.Expr;
                }
            }
            else
            {
                throw new NotImplementedException($"Join type '{join.JoinOperator!.GetType().Name}' is not yet supported for table function with joins in SQL mode.");
            }
            return new RelationData(rel, joinEmitData);
        }

        private bool TryVisitExchangeRelationAsTable(TableFactor.Table table, [NotNullWhen(true)] out RelationData? relationData)
        {
            var tableName = string.Join('.', table.Name.Values.Select(x => x.Value));

            if (exchangeRelations.TryGetValue(tableName, out var exchangeRelationsContainer))
            {
                EmitData emitData = exchangeRelationsContainer.EmitData;
                if (table.Alias != null)
                {
                    emitData = exchangeRelationsContainer.EmitData.CloneWithAlias(table.Alias.Name.Value, default);
                }
                // Try and find a partition_id hint
                int? partitionId = default;
                if (table.WithHints != null)
                {
                    foreach (var hint in table.WithHints)
                    {
                        if (hint is Expression.BinaryOp binaryOp &&
                            binaryOp.Left is Expression.Identifier hintIdentifier &&
                            hintIdentifier.Ident.Value.Equals("PARTITION_ID", StringComparison.OrdinalIgnoreCase) &&
                            binaryOp.Right is Expression.LiteralValue literalValue &&
                            literalValue.Value is Value.Number number &&
                            int.TryParse(number.Value, out var parsedPartitionId)
                            )
                        {
                            partitionId = parsedPartitionId;
                        }
                        else
                        {
                            throw new InvalidOperationException($"Unknown distributed view select hint: '{hint.ToSql()}'");
                        }
                    }
                }

                var partitionIds = new List<int>();
                if (partitionId != null)
                {
                    if (exchangeRelationsContainer.ExchangeRelation.PartitionCount == null)
                    {
                        throw new InvalidOperationException("Cannot use PARTITION_ID on a distributed view without PARTITION_COUNT hint.");
                    }
                    partitionIds.Add(partitionId.Value);
                }

                if (subStreamName != exchangeRelationsContainer.SubStreamName)
                {
                    if (exchangeRelationsContainer.SubStreamName == null)
                    {
                        throw new InvalidOperationException("Trying to access an exchange relation that is not in a substream from a different stream.");
                    }
                    if (exchangeRelationsContainer.ExchangeRelation.ExchangeKind is BroadcastExchangeKind)
                    {
                        // Broadcast exchanges have no runtime support for substream targets,
                        // the executor would silently drop the data and the producing
                        // substreams checkpoints would wait forever for acknowledgements
                        // that never come. Failing at plan build gives an actionable error.
                        throw new InvalidOperationException($"The distributed view '{tableName}' is consumed from another substream but has no SCATTER_BY hint. Broadcast distribution across substreams is not supported, add SCATTER_BY to the view.");
                    }
                    var exchangeTargetId = exchangeTargetIdCounter++;
                    var exchangeRelReference = new SubstreamExchangeReferenceRelation()
                    {
                        SubStreamName = exchangeRelationsContainer.SubStreamName,
                        ExchangeTargetId = exchangeTargetId,
                        ReferenceOutputLength = exchangeRelationsContainer.OutputLength,
                    };

                    exchangeRelationsContainer.ExchangeRelation.Targets.Add(new SubstreamExchangeTarget()
                    {
                        ExchangeTargetId = exchangeTargetId,
                        PartitionIds = partitionIds,
                        SubstreamName = subStreamName!
                    });
                    relationData = new RelationData(exchangeRelReference, emitData);
                }
                else // In the same substream
                {
                    var targetId = exchangeRelationsContainer.ExchangeRelation.Targets.Count;
                    exchangeRelationsContainer.ExchangeRelation.Targets.Add(new StandardOutputExchangeTarget()
                    {
                        PartitionIds = partitionIds
                    });
                    relationData = new RelationData(new StandardOutputExchangeReferenceRelation()
                    {
                        RelationId = exchangeRelationsContainer.RelationId,
                        TargetId = targetId,
                        ReferenceOutputLength = exchangeRelationsContainer.OutputLength
                    }, emitData);
                }
                return true;
            }
            relationData = default;
            return false;
        }

        protected override RelationData? VisitTable(TableFactor.Table table, object? state)
        {
            if (TryVisitExchangeRelationAsTable(table, out var exchangeRelationData))
            {
                return exchangeRelationData;
            }

            var tableNameParts = table.Name.Values.Select(x => x.Value).ToList();
            var tableName = string.Join('.', table.Name.Values.Select(x => x.Value));

            if (viewRelations.TryGetValue(tableName, out var viewContainer))
            {
                var emitData = viewContainer.EmitData;
                if (table.Alias != null)
                {
                    emitData = emitData.CloneWithAlias(table.Alias.Name.Value, default);
                }
                if (table.WithHints != null)
                {
                    throw new InvalidOperationException("Hints are not supported when selecting from views at this point.");
                }

                if (!viewContainer.RelationId.HasValue)
                {
                    viewContainer.RelationId = subRelations.Count;
                    subRelations.Add(viewContainer.Relation);
                }
                return new RelationData(new ReferenceRelation()
                {
                    ReferenceOutputLength = viewContainer.OutputLength,
                    RelationId = viewContainer.RelationId.Value
                }, emitData);
            }

            if (cteContainers.TryGetValue(tableName, out var cteContainer))
            {
                var emitData = cteContainer.EmitData;
                cteContainer.UsageCounter++;
                if (table.Alias != null)
                {
                    emitData = emitData.CloneWithAlias(table.Alias.Name.Value, default);
                }
                if (table.WithHints != null)
                {
                    throw new InvalidOperationException("Hints are not supported when selecting from CTE views at this point.");
                }
                return new RelationData(new IterationReferenceReadRelation()
                {
                    IterationName = cteContainer.Alias,
                    ReferenceOutputLength = cteContainer.OutputLength
                }, emitData);
            }

            if (tablesMetadata.TryGetTable(tableNameParts, out var t))
            {
                var emitData = new EmitData();

                for (int i = 0; i < t.Schema.Names.Count; i++)
                {
                    SubstraitBaseType type = new AnyType();
                    if (t.Schema.Struct != null)
                    {
                        type = t.Schema.Struct.Types[i];
                    }
                    emitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(t.Schema.Names[i]) })), i, t.Schema.Names[i], type);
                }

                if (table.Alias != null)
                {
                    for (int i = 0; i < t.Schema.Names.Count; i++)
                    {
                        emitData.AddWithAlias(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(table.Alias.Name), new Ident(t.Schema.Names[i]) })), i);
                    }
                }

                if (t.Schema.Struct == null)
                {
                    t.Schema.Struct = new Struct()
                    {
                        Types = t.Schema.Names.Select(x => new AnyType() as SubstraitBaseType).ToList()
                    };
                }
                
                var readRelation = new ReadRelation()
                {
                    NamedTable = new FlowtideDotNet.Substrait.Type.NamedTable()
                    {
                        Names = table.Name.Values.Select(x => x.Value).ToList()
                    },
                    BaseSchema = t.Schema
                };

                if (table.WithHints != null)
                {
                    var options = TableOptionExtractor.ReadOptions(table.WithHints);
                    foreach(var kv in options)
                    {
                        readRelation.Hint.Optimizations.Properties.Add(kv.Key, kv.Value);
                    }
                }

                return new RelationData(readRelation, emitData);
            }
            else
            {
                throw new InvalidOperationException($"Table '{tableName}' does not exist");
            }

        }

        private RelationData? VisitJoin(Join join, RelationData left, object? state)
        {
            Debug.Assert(join.Relation != null);
            var right = Visit(join.Relation, state);
            Debug.Assert(right != null);

            var joinRelation = new JoinRelation()
            {
                Left = left.Relation,
                Right = right.Relation
            };
            EmitData joinEmitData = new EmitData();
            joinEmitData.Add(left.EmitData, 0);
            joinEmitData.Add(right.EmitData, left.Relation.OutputLength);


            if (join.JoinOperator is JoinOperator.LeftOuter leftOuter)
            {
                joinRelation.Type = JoinType.Left;

                if (leftOuter.JoinConstraint is JoinConstraint.On on)
                {
                    var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    joinRelation.Expression = condition.Expr;
                }
                else
                {
                    throw new InvalidOperationException("Left joins must have an 'ON' expression.");
                }
            }
            else if (join.JoinOperator is JoinOperator.Inner inner)
            {
                joinRelation.Type = JoinType.Inner;
                if (inner.JoinConstraint is JoinConstraint.On on)
                {
                    var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    joinRelation.Expression = condition.Expr;
                }
                else
                {
                    throw new InvalidOperationException("Left joins must have an 'ON' expression.");
                }
            }
            else if (join.JoinOperator is JoinOperator.RightOuter rightJoin)
            {
                joinRelation.Type = JoinType.Right;
                if (rightJoin.JoinConstraint is JoinConstraint.On on)
                {
                    var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    joinRelation.Expression = condition.Expr;
                }
                else
                {
                    throw new InvalidOperationException("Right joins must have an 'ON' expression.");
                }
            }
            else if (join.JoinOperator is JoinOperator.FullOuter fullOuterJoin)
            {
                joinRelation.Type = JoinType.Outer;
                if (fullOuterJoin.JoinConstraint is JoinConstraint.On on)
                {
                    var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                    var condition = exprVisitor.Visit(on.Expression, joinEmitData);
                    joinRelation.Expression = condition.Expr;
                }
                else
                {
                    throw new InvalidOperationException("Full outer joins must have an 'ON' expression.");
                }
            }
            else
            {
                throw new NotImplementedException($"Join type '{join.JoinOperator!.GetType().Name}' is not yet supported in SQL mode.");
            }

            return new RelationData(joinRelation, joinEmitData);
        }

        protected override RelationData? VisitDerivedTable(TableFactor.Derived derived, object? state)
        {
            var relationData = VisitQuery(derived.SubQuery, state);
            Debug.Assert(relationData != null);
            if (derived.Alias != null)
            {
                List<string>? columnAliases = default;
                if (derived.Alias.Columns != null)
                {
                    columnAliases = derived.Alias.Columns.Select(x => x.Value).ToList();
                    if (columnAliases.Count != relationData.EmitData.Count)
                    {
                        throw new InvalidOperationException("Column alias count must match the number of columns in the derived table.");
                    }
                    if (relationData.Relation is VirtualTableReadRelation virtualTableReadRelation)
                    {
                        virtualTableReadRelation.BaseSchema.Names = columnAliases;
                    }
                }

                // Append the alias to the emit data so its possible to find columns from the emit data
                var newEmitData = relationData.EmitData.CloneWithAlias(derived.Alias.Name.Value, columnAliases);
                return new RelationData(relationData.Relation, newEmitData);
            }

            return relationData;
        }

        protected override RelationData? VisitSetOperation(SetExpression.SetOperation setOperation, object? state)
        {
            SetOperation operation = SetOperation.Unspecified;
            if (setOperation.Op == SetOperator.Union)
            {
                if (setOperation.SetQuantifier == SetQuantifier.All)
                {
                    operation = SetOperation.UnionAll;
                }
                else if (setOperation.SetQuantifier == SetQuantifier.None)
                {
                    operation = SetOperation.UnionDistinct;
                }
                else if (setOperation.SetQuantifier == SetQuantifier.Distinct)
                {
                    operation = SetOperation.UnionDistinct;
                }
                else
                {
                    throw new NotImplementedException($"Set quantifier {setOperation.SetQuantifier} is not supported at this time on {setOperation.Op}.");
                }
            }
            else if (setOperation.Op == SetOperator.Except)
            {
                if (setOperation.SetQuantifier == SetQuantifier.Distinct)
                {
                    operation = SetOperation.MinusPrimary;
                }
                else if (setOperation.SetQuantifier == SetQuantifier.All)
                {
                    operation = SetOperation.MinusPrimaryAll;
                }
                else
                {
                    throw new NotImplementedException($"Set quantifier {setOperation.SetQuantifier} is not supported at this time on {setOperation.Op}.");
                }
            }
            else if (setOperation.Op == SetOperator.Intersect)
            {
                if (setOperation.SetQuantifier == SetQuantifier.Distinct)
                {
                    operation = SetOperation.IntersectionMultiset;
                }
                else if (setOperation.SetQuantifier == SetQuantifier.All)
                {
                    operation = SetOperation.IntersectionMultisetAll;
                }
                else
                {
                    throw new NotImplementedException($"Set quantifier {setOperation.SetQuantifier} is not supported at this time on {setOperation.Op}.");
                }
            }
            else
            {
                throw new NotImplementedException($"Set operation {setOperation.Op} is not supported at this time.");
            }

            var left = Visit(setOperation.Left, state);
            // Set when the right side is a recursive part of a WITH
            var cte = cteContainers.Values.FirstOrDefault(x => x.IsOwnUnion(setOperation));
            var usesBefore = cte?.UsageCounter;
            var right = Visit(setOperation.Right, state);
            var isRecursive = cte?.UsageCounter > usesBefore;

            Debug.Assert(left != null);
            Debug.Assert(right != null);

            var setRelation = new SetRelation()
            {
                Inputs = new List<Relation>()
                {
                    left.Relation,
                    right.Relation
                },
                Operation = operation
            };

            var cloned = left.EmitData.Clone();
            var leftTypesList = cloned.GetTypes();
            var rightTypesList = right.EmitData.GetTypes();

            if (leftTypesList.Count != rightTypesList.Count)
            {
                throw new SubstraitParseException("Set operation inputs must have the same number of columns.");
            }

            for (int i = 0; i < leftTypesList.Count; i++)
            {
                if (leftTypesList[i] is NullType)
                {
                    // If the type is null, replace it with the corresponding type from the right relation
                    var rightType = rightTypesList[i];
                    if (rightType is not NullType)
                    {
                        cloned.UpdateType(i, rightType);
                    }
                }
                else if (setOperation.Op == SetOperator.Union)
                {
                    cloned.UpdateType(i, CommonType.MergeUnion(leftTypesList[i], rightTypesList[i], isRecursive));
                }
            }

            return new RelationData(setRelation, cloned);
        }

        protected override RelationData? VisitBeginSubStream(BeginSubStream beginSubStream)
        {
            subStreamName = string.Join(".", beginSubStream.Name.Values.Select(x => x.Value));
            return null;
        }

        protected override RelationData VisitValuesExpression(SetExpression.ValuesExpression valuesExpression, object? state)
        {
            valuesExpression.Values.Rows.ForEach(row =>
            {
                if (row.Count != valuesExpression.Values.Rows[0].Count)
                {
                    throw new InvalidOperationException("All rows in a VALUES expression must have the same number of columns.");
                }
            });

            EmitData projectEmitData = new EmitData();
            var emitData = new EmitData();
            var outputRows = new List<Expressions.StructExpression>();
            bool firstRow = true;
            int outputCounter = 0;
            foreach (var row in valuesExpression.Values.Rows)
            {
                List<Expressions.Expression> expressions = new List<Expressions.Expression>();
                var exprVisitor = new SqlExpressionVisitor(sqlFunctionRegister);
                foreach (var expr in row)
                {
                    var condition = exprVisitor.Visit(expr, emitData);
                    expressions.Add(condition.Expr);
                    if (firstRow)
                    {
                        projectEmitData.Add(new Expression.CompoundIdentifier(new SqlParser.Sequence<Ident>(new List<Ident>() { new Ident(condition.Name) })), outputCounter, condition.Name, condition.Type);
                        outputCounter++;
                    }
                }
                outputRows.Add(new Expressions.StructExpression()
                {
                    Fields = expressions
                });
                firstRow = false;
            }
            var relation = new VirtualTableReadRelation()
            {
                BaseSchema = new NamedStruct()
                {
                    Names = projectEmitData.GetNames().ToList(),
                    Struct = new Struct()
                    {
                        Types = projectEmitData.GetTypes().ToList()
                    }
                },
                Values = new VirtualTable()
                {
                    Expressions = outputRows
                }
            };
            return new RelationData(relation, projectEmitData);
        }
    }
}
