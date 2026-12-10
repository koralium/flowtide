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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.IfThen;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Buffers.Binary;
using Protobuf = Substrait.Protobuf;

namespace FlowtideDotNet.Substrait
{
    public class SubstraitDeserializer
    {
        /// <summary>
        /// Reads function options, the consumer uses the first supported preference.
        /// </summary>
        private static SortedList<string, string>? ReadOptions(
            Google.Protobuf.Collections.RepeatedField<Protobuf.FunctionOption> options)
        {
            if (options.Count == 0)
            {
                return null;
            }
            var result = new SortedList<string, string>();
            foreach (var option in options)
            {
                if (option.Preference.Count > 0)
                {
                    // Allow duplicate option names by letting later entries win.
                    result[option.Name] = option.Preference[0];
                }
            }
            return result.Count == 0 ? null : result;
        }

        private sealed class ExpressionDeserializerImpl
        {
            private readonly Dictionary<uint, (string Urn, string Name)> idToFunctionLookup = new();
            private readonly Dictionary<uint, (string Urn, string Name)> idToUserDefinedType = new();
            private readonly Protobuf.Plan plan;

            public ExpressionDeserializerImpl(Protobuf.Plan plan)
            {
                this.plan = plan;
                foreach (var extensionUrn in plan.ExtensionUrns)
                {
                    ExtensionUrn.Validate(extensionUrn.Urn);
                }
                if (plan.Extensions.Count > 0 && plan.ExtensionUrns.Count == 0)
                {
                    throw new NotSupportedException("Extension declarations require extension_urns. URI-based plans are not supported.");
                }
                foreach (var extension in plan.Extensions)
                {
                    if (extension.MappingTypeCase == Protobuf.SimpleExtensionDeclaration.MappingTypeOneofCase.ExtensionType)
                    {
                        var declaration = extension.ExtensionType;
                        var urn = plan.ExtensionUrns.Single(item => item.ExtensionUrnAnchor == declaration.ExtensionUrnReference).Urn;
                        idToUserDefinedType.Add(declaration.TypeAnchor, (urn, declaration.Name));
                    }
                    else if (extension.MappingTypeCase == Protobuf.SimpleExtensionDeclaration.MappingTypeOneofCase.ExtensionFunction)
                    {
                        var id = extension.ExtensionFunction.FunctionAnchor;
                        var urn = plan.ExtensionUrns.Single(x => x.ExtensionUrnAnchor == extension.ExtensionFunction.ExtensionUrnReference).Urn;
                        var colonLocation = extension.ExtensionFunction.Name.IndexOf(':');

                        string? extensionName = default;
                        if (colonLocation == -1)
                        {
                            extensionName = extension.ExtensionFunction.Name;
                        }
                        else
                        {
                            extensionName = extension.ExtensionFunction.Name.Substring(0, colonLocation);
                        }
                        idToFunctionLookup.Add(id, (urn, extensionName));
                    }
                    else
                    {
                        throw new NotImplementedException(extension.MappingTypeCase.ToString());
                    }
                       
                }
            }

            internal SubstraitBaseType GetType(Protobuf.Type type, ref Span<string> names)
            {
                switch (type.KindCase)
                {
                    case Protobuf.Type.KindOneofCase.String:

                        return new StringType()
                        {
                            Nullable = type.String.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.I32:
                        return new Int32Type()
                        {
                            Nullable = type.I32.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Date:
                        return new DateType()
                        {
                            Nullable = type.Date.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Fp64:
                        return new Fp64Type()
                        {
                            Nullable = type.Fp64.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.I64:
                        return new Int64Type()
                        {
                            Nullable = type.I64.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Bool:
                        return new BoolType()
                        {
                            Nullable = type.Bool.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Fp32:
                        return new Fp32Type()
                        {
                            Nullable = type.Fp32.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.UserDefined:
                        if (idToUserDefinedType.TryGetValue(type.UserDefined.TypeReference, out var typeName))
                        {
                            if (typeName.Urn == FunctionsTypes.Urn && typeName.Name == FunctionsTypes.Dynamic)
                            {
                                var parameters = type.UserDefined.TypeParameters;
                                bool nullable = type.UserDefined.Nullability != Protobuf.Type.Types.Nullability.Required;
                                if (parameters.Count == 1 && parameters[0].String == SubstraitSerializer.NullTypeMarker)
                                {
                                    return new NullType() { Nullable = nullable };
                                }
                                return new AnyType() { Nullable = nullable };
                            }
                            else if (typeName.Urn == FunctionsTypes.Urn && typeName.Name == FunctionsTypes.NamedStruct)
                            {
                                return ParseNamedStructType(type.UserDefined);
                            }
                            else
                            {
                                throw new NotImplementedException($"User defined type not implemented {typeName}");
                            }
                        }
                        else
                        {
                            throw new InvalidOperationException($"User defined type not found {type.UserDefined.TypeReference}");
                        }
                    case Protobuf.Type.KindOneofCase.Struct:
                        List<string> structNames = new List<string>();
                        List<SubstraitBaseType> structTypes = new List<SubstraitBaseType>();
                        for (int i = 0; i < type.Struct.Types_.Count; i++)
                        {
                            string? name = default;
                            if (names.Length > 0)
                            {
                                name = names[0];
                                names = names.Slice(1);
                            }
                            else
                            {
                                throw new InvalidOperationException("Not enough names for struct fields");
                            }
                            var structType = GetType(type.Struct.Types_[i], ref names);
                            structNames.Add(name);
                            structTypes.Add(structType);
                        }
                        return new NamedStruct()
                        {
                            Names = structNames,
                            Struct = new Struct()
                            {
                                Types = structTypes
                            },
                            Nullable = type.Struct.Nullability == Protobuf.Type.Types.Nullability.Nullable
                        };
                    case Protobuf.Type.KindOneofCase.List:
                        var elementType = GetType(type.List.Type, ref names);
                        return new ListType(elementType)
                        {
                            Nullable = type.List.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Map:
                        var keyType = GetType(type.Map.Key, ref names);
                        var valueType = GetType(type.Map.Value, ref names);
                        return new MapType(keyType, valueType)
                        {
                            Nullable = type.Map.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.TimestampTz:
                        return new TimestampType()
                        {
                            Nullable = type.TimestampTz.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Binary:
                        return new BinaryType()
                        {
                            Nullable = type.Binary.Nullability != Protobuf.Type.Types.Nullability.Required
                        };
                    case Protobuf.Type.KindOneofCase.Decimal:
                        // A precision of zero means none was given
                        bool sized = type.Decimal.Precision > 0;
                        return new DecimalType()
                        {
                            Nullable = type.Decimal.Nullability != Protobuf.Type.Types.Nullability.Required,
                            Precision = sized ? type.Decimal.Precision : null,
                            Scale = sized ? type.Decimal.Scale : null
                        };
                    default:
                        throw new NotImplementedException($"Type is not yet implemented {type.KindCase}");
                }
            }

            internal Struct ParseStruct(Protobuf.Type.Types.Struct str)
            {
                var st = new Type.Struct()
                {
                    Types = new List<SubstraitBaseType>()
                };
                foreach (var type in str.Types_)
                {
                    var emptySpan = Span<string>.Empty;
                    st.Types.Add(GetType(type, ref emptySpan));
                }

                return st;
            }

            private NamedStruct ParseNamedStructType(Protobuf.Type.Types.UserDefined userDefined)
            {
                var names = new List<string>();
                Struct? structType = default;
                foreach (var parameter in userDefined.TypeParameters)
                {
                    switch (parameter.ParameterCase)
                    {
                        case Protobuf.Type.Types.Parameter.ParameterOneofCase.String:
                            names.Add(parameter.String);
                            break;
                        case Protobuf.Type.Types.Parameter.ParameterOneofCase.DataType:
                            if (parameter.DataType.KindCase != Protobuf.Type.KindOneofCase.Struct)
                            {
                                throw new InvalidOperationException($"Named struct field types must be a struct, got {parameter.DataType.KindCase}");
                            }
                            structType = ParseStruct(parameter.DataType.Struct);
                            break;
                        default:
                            throw new NotImplementedException($"Named struct type parameter not implemented {parameter.ParameterCase}");
                    }
                }
                if (structType != null && structType.Types.Count != names.Count)
                {
                    throw new InvalidOperationException("Named struct must have one name per field type");
                }
                return new NamedStruct()
                {
                    Names = names,
                    Struct = structType,
                    Nullable = userDefined.Nullability != Protobuf.Type.Types.Nullability.Required
                };
            }

            internal NamedStruct ParseNamedStruct(Protobuf.NamedStruct namedStruct)
            {
                var names = new List<string>();
                Struct? structType = default;
                if (namedStruct.Struct != null)
                {
                    List<SubstraitBaseType> types = new List<SubstraitBaseType>();
                    var namesSpan = namedStruct.Names.ToArray().AsSpan();
                    for (int i = 0; i < namedStruct.Struct.Types_.Count; i++)
                    {
                        if (namesSpan.Length == 0)
                        {
                            throw new InvalidOperationException($"The schema has {namedStruct.Names.Count} names, too few for its {namedStruct.Struct.Types_.Count} types and their struct fields");
                        }
                        var name = namesSpan[0];
                        namesSpan = namesSpan.Slice(1);
                        var type = GetType(namedStruct.Struct.Types_[i], ref namesSpan);
                        names.Add(name);
                        types.Add(type);
                    }
                    if (types.Count == 0 && namedStruct.Names.Count > 0)
                    {
                        // Names without types are kept, and written again without types
                        return new NamedStruct()
                        {
                            Names = namedStruct.Names.ToList(),
                            Struct = null
                        };
                    }
                    else if (namesSpan.Length > 0)
                    {
                        throw new InvalidOperationException($"The schema has {namedStruct.Names.Count} names, {namesSpan.Length} more than its {namedStruct.Struct.Types_.Count} types and their struct fields take");
                    }
                    structType = new Struct()
                    {
                        Types = types
                    };
                }
                else
                {
                    // Names without types are kept as they are
                    names.AddRange(namedStruct.Names);
                }
                return new NamedStruct()
                {
                    Names = names,
                    Struct = structType
                };
            }

            public TableFunction VisitTableFunction(CustomProtobuf.TableFunction tableFunction)
            {
                if (!idToFunctionLookup.TryGetValue(tableFunction.FunctionReference, out var functionName))
                {
                    throw new NotImplementedException();
                }

                var urn = functionName.Urn;
                var name = functionName.Name;

                var tableSchema = ParseNamedStruct(tableFunction.TableSchema);
                var result = new TableFunction()
                {
                    ExtensionName = name,
                    ExtensionUrn = urn,
                    TableSchema = tableSchema,
                    Arguments = new List<Expression>()
                };
                if (tableFunction.Arguments != null && tableFunction.Arguments.Count > 0)
                {
                    foreach (var arg in tableFunction.Arguments)
                    {
                        result.Arguments.Add(VisitExpression(arg.Value));
                    }
                }

                return result;
            }

            public Expressions.Expression VisitExpression(Protobuf.Expression expression)
            {
                switch (expression.RexTypeCase)
                {
                    case Protobuf.Expression.RexTypeOneofCase.ScalarFunction:
                        return VisitScalarFunction(expression.ScalarFunction);
                    case Protobuf.Expression.RexTypeOneofCase.Selection:
                        return VisitFieldReference(expression.Selection);
                    case Protobuf.Expression.RexTypeOneofCase.Literal:
                        return VisitLiteral(expression.Literal);
                    case Protobuf.Expression.RexTypeOneofCase.IfThen:
                        return VisitIfThen(expression.IfThen);
                    case Protobuf.Expression.RexTypeOneofCase.Cast:
                        return VisitCast(expression.Cast);
                    case Protobuf.Expression.RexTypeOneofCase.Nested:
                        return VisitNested(expression.Nested);
                    case Protobuf.Expression.RexTypeOneofCase.SingularOrList:
                        return VisitSingularOrList(expression.SingularOrList);
                    case Protobuf.Expression.RexTypeOneofCase.Subquery:
                        return VisitSubquery(expression.Subquery);
                }
                throw new NotImplementedException();
            }

            private Expressions.Expression VisitSubquery(Protobuf.Expression.Types.Subquery subquery)
            {
                switch (subquery.SubqueryTypeCase)
                {
                    case Protobuf.Expression.Types.Subquery.SubqueryTypeOneofCase.SetPredicate:
                        var setPredicate = subquery.SetPredicate;
                        if (setPredicate.PredicateOp != Protobuf.Expression.Types.Subquery.Types.SetPredicate.Types.PredicateOp.Exists)
                        {
                            throw new NotSupportedException($"Only EXISTS set predicates are supported. Got: {setPredicate.PredicateOp}");
                        }
                        var relDeserializer = new SubstraitDeserializerImpl(plan);
                        var rel = relDeserializer.VisitRel(setPredicate.Tuples);
                        return new SetPredicateExpression()
                        {
                            Relation = rel
                        };
                    default:
                        throw new NotImplementedException($"Subquery type {subquery.SubqueryTypeCase} is not supported.");
                }
            }

            public StructExpression VisitStruct(Protobuf.Expression.Types.Nested.Types.Struct structExpr)
            {
                var fields = new List<Expression>();
                foreach(var field in structExpr.Fields)
                {
                    fields.Add(VisitExpression(field));
                }
                return new StructExpression()
                {
                    Fields = fields
                };
            }

            public Expression VisitSingularOrList(Protobuf.Expression.Types.SingularOrList singularOrList)
            {
                var valueExpr = VisitExpression(singularOrList.Value);
                List<Expression> options = new List<Expression>();

                for (int i = 0; i < singularOrList.Options.Count; i++)
                {
                    options.Add(VisitExpression(singularOrList.Options[i]));
                }

                return new SingularOrListExpression()
                {
                    Options = options,
                    Value = valueExpr
                };
            }

            public Expression VisitNested(Protobuf.Expression.Types.Nested nested)
            {
                switch (nested.NestedTypeCase)
                {
                    case Protobuf.Expression.Types.Nested.NestedTypeOneofCase.List:
                        return VisitListNestedExpression(nested.List);
                    case Protobuf.Expression.Types.Nested.NestedTypeOneofCase.Map:
                        return VisitMapNestedExpression(nested.Map);
                    case Protobuf.Expression.Types.Nested.NestedTypeOneofCase.Struct:
                        return VisitStruct(nested.Struct);
                    default:
                        throw new NotImplementedException();
                }
            }

            public MapNestedExpression VisitMapNestedExpression(Protobuf.Expression.Types.Nested.Types.Map map)
            {
                var output = new MapNestedExpression()
                {
                    KeyValues = new List<KeyValuePair<Expression, Expression>>()
                };

                foreach(var val in map.KeyValues)
                {
                    var key = VisitExpression(val.Key);
                    var value = VisitExpression(val.Value);

                    output.KeyValues.Add(new KeyValuePair<Expression, Expression>(key, value));
                }

                return output;
            }

            public Expressions.ListNestedExpression VisitListNestedExpression(Protobuf.Expression.Types.Nested.Types.List list)
            {
                var values = new List<Expression>();

                foreach (var val in list.Values)
                {
                    var expr = VisitExpression(val);
                    if (expr == null)
                    {
                        throw new InvalidOperationException("Expression in list cannot be null");
                    }
                    else
                    {
                        values.Add(expr);
                    }
                }

                var o = new ListNestedExpression()
                {
                    Values = values
                };

                return o;
            }

            public Expressions.AggregateFunction VisitAggregateFunction(Protobuf.AggregateFunction aggregateFunction)
            {
                if (!idToFunctionLookup.TryGetValue(aggregateFunction.FunctionReference, out var functionName))
                {
                    throw new NotImplementedException();
                }

                var urn = functionName.Urn;
                var name = functionName.Name;

                var result = new AggregateFunction()
                {
                    ExtensionName = name,
                    ExtensionUrn = urn,
                    Arguments = new List<Expression>(),
                    Options = ReadOptions(aggregateFunction.Options)
                };
#pragma warning disable CS0612 // Type or member is obsolete
                if (aggregateFunction.Args.Count > 0)
                {
                    foreach (var arg in aggregateFunction.Args)
                    {
                        result.Arguments.Add(VisitExpression(arg));
                    }
                }
                else if (aggregateFunction.Arguments.Count > 0)
                {
                    foreach (var arg in aggregateFunction.Arguments)
                    {
                        result.Arguments.Add(VisitExpression(arg.Value));
                    }
                }
#pragma warning restore CS0612 // Type or member is obsolete
                if (aggregateFunction.OutputType != null)
                {
                    var emptySpan = Span<string>.Empty;
                    result.OutputType = GetType(aggregateFunction.OutputType, ref emptySpan);
                }
                return result;
            }

            private Expressions.Expression VisitCast(Protobuf.Expression.Types.Cast cast)
            {
                var emptySpan = Span<string>.Empty;
                return new CastExpression()
                {
                    Expression = VisitExpression(cast.Input),
                    Type = GetType(cast.Type, ref emptySpan)
                };
            }

            private SortDirection GetSortDirection(Protobuf.SortField.Types.SortDirection sortDirection)
            {
                switch (sortDirection)
                {
                    case Protobuf.SortField.Types.SortDirection.AscNullsFirst:
                        return SortDirection.SortDirectionAscNullsFirst;
                    case Protobuf.SortField.Types.SortDirection.DescNullsFirst:
                        return SortDirection.SortDirectionDescNullsFirst;
                    case Protobuf.SortField.Types.SortDirection.AscNullsLast:
                        return SortDirection.SortDirectionAscNullsLast;
                    case Protobuf.SortField.Types.SortDirection.DescNullsLast:
                        return SortDirection.SortDirectionDescNullsLast;
                    case Protobuf.SortField.Types.SortDirection.Clustered:
                        return SortDirection.SortDirectionClustered;
                    case Protobuf.SortField.Types.SortDirection.Unspecified:
                        return SortDirection.SortDirectionUnspecified;
                    default:
                        throw new NotImplementedException(sortDirection.ToString());
                }
            }

            public SortField VisitSortField(Protobuf.SortField sortField)
            {
                return new SortField()
                {
                    Expression = VisitExpression(sortField.Expr),
                    SortDirection = GetSortDirection(sortField.Direction),
                };
            }

            public WindowBound? GetWindowBound(Protobuf.Expression.Types.WindowFunction.Types.Bound? bound)
            {
                if (bound == null)
                {
                    return null;
                }
                switch (bound.KindCase)
                {
                    case Protobuf.Expression.Types.WindowFunction.Types.Bound.KindOneofCase.CurrentRow:
                        return new CurrentRowWindowBound();
                    case Protobuf.Expression.Types.WindowFunction.Types.Bound.KindOneofCase.Unbounded:
                        return new UnboundedWindowBound();
                    case Protobuf.Expression.Types.WindowFunction.Types.Bound.KindOneofCase.Preceding:
                        return new PreceedingRowWindowBound()
                        {
                            Offset = bound.Preceding.Offset
                        };
                    case Protobuf.Expression.Types.WindowFunction.Types.Bound.KindOneofCase.Following:
                        return new FollowingRowWindowBound()
                        {
                            Offset = bound.Following.Offset
                        };
                    case Protobuf.Expression.Types.WindowFunction.Types.Bound.KindOneofCase.None:
                        return null;
                    default:
                        throw new NotImplementedException(bound.KindCase.ToString());
                }
            }

            public WindowFunction VisitWindowFunction(Protobuf.ConsistentPartitionWindowRel.Types.WindowRelFunction windowRelFunction)
            {
                
                if (!idToFunctionLookup.TryGetValue(windowRelFunction.FunctionReference, out var functionName))
                {
                    throw new NotImplementedException();
                }
                var urn = functionName.Urn;
                var name = functionName.Name;
                var result = new WindowFunction()
                {
                    ExtensionName = name,
                    ExtensionUrn = urn,
                    Arguments = new List<Expression>(),
                    LowerBound = GetWindowBound(windowRelFunction.LowerBound),
                    UpperBound = GetWindowBound(windowRelFunction.UpperBound)
                };
                foreach(var arg in windowRelFunction.Arguments)
                {
                    result.Arguments.Add(VisitExpression(arg.Value));
                }
                result.Options = ReadOptions(windowRelFunction.Options);
                return result;
            }

            private Expressions.Expression VisitIfThen(Protobuf.Expression.Types.IfThen ifThen)
            {
                List<IfClause> ifClauses = new List<IfClause>();

                foreach (var clause in ifThen.Ifs)
                {
                    ifClauses.Add(new IfClause()
                    {
                        If = VisitExpression(clause.If),
                        Then = VisitExpression(clause.Then)
                    });
                }
                return new IfThenExpression()
                {
                    Ifs = ifClauses,
                    Else = ifThen.Else != null ? VisitExpression(ifThen.Else) : null
                };
            }

            private static Literal VisitLiteral(Protobuf.Expression.Types.Literal literal)
            {
                switch (literal.LiteralTypeCase)
                {
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Boolean:
                        return new BoolLiteral()
                        {
                            Value = literal.Boolean
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Null:
                        return new NullLiteral();
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Fp64:
                        RequireDecimalRange(literal.Fp64);
                        return new NumericLiteral()
                        {
                            Value = (decimal)literal.Fp64
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Fp32:
                        RequireDecimalRange(literal.Fp32);
                        return new NumericLiteral()
                        {
                            Value = (decimal)literal.Fp32
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Decimal:
                        return new NumericLiteral()
                        {
                            Value = DecimalOf(literal.Decimal)
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.List:
                        var items = new List<Expressions.Expression>();
                        foreach (var item in literal.List.Values)
                        {
                            items.Add(VisitLiteral(item));
                        }
                        return new ArrayLiteral()
                        {
                            Expressions = items
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I32:
                        return new NumericLiteral()
                        {
                            Value = literal.I32
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I64:
                        return new NumericLiteral()
                        {
                            Value = literal.I64
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.String:
                        return new StringLiteral()
                        {
                            Value = literal.String
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.FixedChar:
                        return new StringLiteral()
                        {
                            Value = literal.FixedChar
                        };
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.Binary:
                        return new BinaryLiteral()
                        {
                            Value = literal.Binary.ToByteArray()
                        };
                    default:
                        throw new NotImplementedException();
                }
            }

            private static void RequireDecimalRange(double value)
            {
                if (double.IsNaN(value) || Math.Abs(value) >= (double)decimal.MaxValue)
                {
                    throw new SubstraitParseException($"The literal {value} is outside the range of a numeric literal.");
                }
            }

            private static decimal DecimalOf(Protobuf.Expression.Types.Literal.Types.Decimal literal)
            {
                if (literal.Value.Length != 16)
                {
                    throw new SubstraitParseException("A decimal literal must hold 16 bytes.");
                }
                Int128 signed = BinaryPrimitives.ReadInt128LittleEndian(literal.Value.Span);
                bool negative = signed < 0;
                UInt128 unscaled = negative ? (UInt128)(-signed) : (UInt128)signed;
                // A numeric literal holds 96 bits and 28 decimals
                if ((unscaled >> 96) != 0 || literal.Scale < 0 || literal.Scale > 28)
                {
                    throw new SubstraitParseException("The decimal literal is outside the range of a numeric literal.");
                }
                return new decimal((int)(uint)unscaled, (int)(uint)(unscaled >> 32), (int)(uint)(unscaled >> 64), negative, (byte)literal.Scale);
            }

            public static FieldReference VisitFieldReference(Protobuf.Expression.Types.FieldReference fieldReference)
            {
                FieldReference result;
                switch (fieldReference.ReferenceTypeCase)
                {
                    case Protobuf.Expression.Types.FieldReference.ReferenceTypeOneofCase.DirectReference:
                        result = VisitDirectReference(fieldReference.DirectReference);
                        break;
                    default:
                        throw new NotImplementedException();
                }

                if (fieldReference.RootTypeCase == Protobuf.Expression.Types.FieldReference.RootTypeOneofCase.OuterReference)
                {
                    result.Root = new OuterReference()
                    {
                        StepsOut = fieldReference.OuterReference.StepsOut
                    };
                }
                else if (fieldReference.RootTypeCase == Protobuf.Expression.Types.FieldReference.RootTypeOneofCase.RootReference)
                {
                    result.Root = new RootReference();
                }

                return result;
            }

            private static DirectFieldReference VisitDirectReference(Protobuf.Expression.Types.ReferenceSegment referenceSegment)
            {
                return new DirectFieldReference()
                {
                    ReferenceSegment = VisitReferenceSegment(referenceSegment)
                };
            }

            /// <summary>
            /// Reads a segment with the segments nested under it.
            /// </summary>
            private static ReferenceSegment VisitReferenceSegment(Protobuf.Expression.Types.ReferenceSegment referenceSegment)
            {
                switch (referenceSegment.ReferenceTypeCase)
                {
                    case Protobuf.Expression.Types.ReferenceSegment.ReferenceTypeOneofCase.StructField:
                        var structField = referenceSegment.StructField;
                        return new StructReferenceSegment()
                        {
                            Field = structField.Field,
                            Child = structField.Child != null ? VisitReferenceSegment(structField.Child) : null
                        };
                    case Protobuf.Expression.Types.ReferenceSegment.ReferenceTypeOneofCase.MapKey:
                        var mapKey = referenceSegment.MapKey;
                        return new MapKeyReferenceSegment()
                        {
                            Key = MapKeyOf(mapKey.MapKey_),
                            Child = mapKey.Child != null ? VisitReferenceSegment(mapKey.Child) : null
                        };
                    default:
                        throw new NotSupportedException($"A reference segment of type {referenceSegment.ReferenceTypeCase} is not supported.");
                }
            }

            private static string MapKeyOf(Protobuf.Expression.Types.Literal? key)
            {
                switch (key?.LiteralTypeCase)
                {
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.String:
                        return key.String;
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.FixedChar:
                        return key.FixedChar;
                    case Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.VarChar:
                        return key.VarChar.Value;
                    default:
                        throw new NotSupportedException("A map key reference must have a string key.");
                }
            }

            private Expressions.Expression VisitScalarFunction(Protobuf.Expression.Types.ScalarFunction scalarFunction)
            {
                if (!idToFunctionLookup.TryGetValue(scalarFunction.FunctionReference, out var functionName))
                {
                    throw new NotImplementedException();
                }

                var urn = functionName.Urn;
                var name = functionName.Name;

                List<Expression> args = new List<Expression>();

#pragma warning disable CS0612 // Type or member is obsolete
                if (scalarFunction.Args != null && scalarFunction.Args.Count > 0)
                {
                    foreach (var arg in scalarFunction.Args)
                    {
                        args.Add(VisitExpression(arg));
                    }
                }
                else if (scalarFunction.Arguments != null && scalarFunction.Arguments.Count > 0)
                {
                    foreach (var arg in scalarFunction.Arguments)
                    {
                        args.Add(VisitExpression(arg.Value));
                    }
                }
#pragma warning restore CS0612 // Type or member is obsolete

                return new ScalarFunction()
                {
                    ExtensionUrn = urn,
                    ExtensionName = name,
                    Arguments = args,
                    Options = ReadOptions(scalarFunction.Options)
                };



                throw new NotImplementedException($"Function '{functionName.Name}' in '{functionName.Urn}' is not implemented.");
            }

            public bool TryGetFunctionName(uint functionReference, out (string Urn, string Name) functionName)
            {
                return idToFunctionLookup.TryGetValue(functionReference, out functionName);
            }
        }

        private sealed class SubstraitDeserializerImpl
        {
            private readonly Protobuf.Plan plan;
            private readonly ExpressionDeserializerImpl expressionDeserializer;
            private List<Relation> _relations;

            public SubstraitDeserializerImpl(Protobuf.Plan plan)
            {
                this.plan = plan;
                expressionDeserializer = new ExpressionDeserializerImpl(plan);
                _relations = new List<Relation>();
            }

            // Reference output lengths that could not be resolved while deserializing because
            // the referenced relation appears later in the plan, see SetReferenceOutputLength.
            private readonly List<(int RelationId, Action<int> Apply)> _pendingReferenceOutputLengths = new List<(int, Action<int>)>();
            private readonly List<(int RelationId, Action<int> Apply)> _referenceOutputLengths = new List<(int, Action<int>)>();

            public Plan Convert()
            {
                return VisitPlan(plan);
            }

            private Plan VisitPlan(Protobuf.Plan plan)
            {
                var output = new Plan
                {
                    Relations = _relations
                };
                foreach (var relation in plan.Relations)
                {
                    output.Relations.Add(VisitPlanRel(relation));
                }
                // Applied in reverse registration order so a chain of forward references
                // resolves the deepest reference first, its consumer then reads an output
                // length that is already patched.
                for (int i = _pendingReferenceOutputLengths.Count - 1; i >= 0; i--)
                {
                    var (relationId, apply) = _pendingReferenceOutputLengths[i];
                    if (relationId < 0 || relationId >= _relations.Count)
                    {
                        throw new InvalidOperationException($"A reference relation points at relation {relationId} which does not exist in the plan.");
                    }
                    apply(_relations[relationId].OutputLength);
                }
                ResolveReferenceChains();
                return output;
            }

            private void ResolveReferenceChains()
            {
                var lengths = new int[_referenceOutputLengths.Count];
                Array.Fill(lengths, -1);
                // A chain is never longer than the plan
                for (int pass = 0; pass <= _relations.Count; pass++)
                {
                    bool changed = false;
                    for (int i = 0; i < lengths.Length; i++)
                    {
                        var (relationId, apply) = _referenceOutputLengths[i];
                        int length = _relations[relationId].OutputLength;
                        if (length != lengths[i])
                        {
                            lengths[i] = length;
                            apply(length);
                            changed = true;
                        }
                    }
                    if (!changed)
                    {
                        return;
                    }
                }
                throw new InvalidOperationException("The reference relations of the plan point at each other in a cycle.");
            }

            /// <summary>
            /// Resolves the output length of a referenced top level relation. A reference can
            /// point at a relation that appears later in the plan - the distributed plan
            /// modifier appends hoisted exchange and lane relations after the sinks that
            /// consume them - so when the referenced relation has not been deserialized yet
            /// the assignment is deferred until every relation exists.
            /// </summary>
            private void SetReferenceOutputLength(int relationId, Action<int> apply)
            {
                _referenceOutputLengths.Add((relationId, apply));
                if (relationId >= 0 && relationId < _relations.Count)
                {
                    apply(_relations[relationId].OutputLength);
                    return;
                }
                _pendingReferenceOutputLengths.Add((relationId, apply));
            }

            private Relation VisitPlanRel(Protobuf.PlanRel planRel)
            {
                switch (planRel.RelTypeCase)
                {
                    case Protobuf.PlanRel.RelTypeOneofCase.Rel:
                        return VisitRel(planRel.Rel);
                    case Protobuf.PlanRel.RelTypeOneofCase.None:
                        throw new NotImplementedException();
                    case Protobuf.PlanRel.RelTypeOneofCase.Root:
                        return VisitRelRoot(planRel.Root);
                }
                throw new NotImplementedException();
            }

            private Relation VisitRelRoot(Protobuf.RelRoot relRoot)
            {
                var input = VisitRel(relRoot.Input);
                var rootRelation = new RootRelation()
                {
                    Input = input,
                    Names = relRoot.Names.ToList()
                };
                return rootRelation;
            }

            public Relation VisitRel(Protobuf.Rel rel)
            {
                var relation = VisitRelCore(rel);
                ReadCommon(relation, RelCommonAccess.Get(rel));
                return relation;
            }

            /// <summary>
            /// Reads the emit and hints of any relation.
            /// </summary>
            private static void ReadCommon(Relation relation, Protobuf.RelCommon? common)
            {
                if (common == null)
                {
                    return;
                }
                if (!relation.EmitSet)
                {
                    relation.Emit = GetEmit(common);
                }
                var hint = common.Hint;
                if (hint == null)
                {
                    return;
                }
                if (hint.Alias.Length > 0)
                {
                    relation.Hint.Alias = hint.Alias;
                }
                var optimization = hint.AdvancedExtension?.Optimization;
                if (optimization != null && Google.Protobuf.WellKnownTypes.Any.GetTypeName(optimization.TypeUrl) == CustomProtobuf.HintOptimizations.Descriptor.FullName)
                {
                    foreach (var property in optimization.Unpack<CustomProtobuf.HintOptimizations>().Properties)
                    {
                        relation.Hint.Optimizations.Properties[property.Key] = property.Value;
                    }
                }
            }

            private Relation VisitRelCore(Protobuf.Rel rel)
            {
                switch (rel.RelTypeCase)
                {
                    case Protobuf.Rel.RelTypeOneofCase.Project:
                        return VisitProject(rel.Project);
                    case Protobuf.Rel.RelTypeOneofCase.Read:
                        return VisitRead(rel.Read);
                    case Protobuf.Rel.RelTypeOneofCase.Filter:
                        return VisitFilter(rel.Filter);
                    case Protobuf.Rel.RelTypeOneofCase.Join:
                        return VisitJoin(rel.Join);
                    case Protobuf.Rel.RelTypeOneofCase.Set:
                        return VisitSet(rel.Set);
                    case Protobuf.Rel.RelTypeOneofCase.Aggregate:
                        return VisitAggregate(rel.Aggregate);
                    case Protobuf.Rel.RelTypeOneofCase.ExtensionSingle:
                        return VisitExtensionSingle(rel.ExtensionSingle);
                    case Protobuf.Rel.RelTypeOneofCase.Write:
                        return VisitWrite(rel.Write);
                    case Protobuf.Rel.RelTypeOneofCase.ExtensionLeaf:
                        return VisitExtensionLeaf(rel.ExtensionLeaf);
                    case Protobuf.Rel.RelTypeOneofCase.ExtensionMulti:
                        return VisitExtensionMulti(rel.ExtensionMulti);
                    case Protobuf.Rel.RelTypeOneofCase.Reference:
                        return VisitReference(rel.Reference);
                    case Protobuf.Rel.RelTypeOneofCase.Window:
                        return VisitWindow(rel.Window);
                    case Protobuf.Rel.RelTypeOneofCase.MergeJoin:
                        return VisitMergeJoin(rel.MergeJoin);
                    case Protobuf.Rel.RelTypeOneofCase.Exchange:
                        return VisitExchange(rel.Exchange);
                    case Protobuf.Rel.RelTypeOneofCase.Fetch:
                        return VisitFetch(rel.Fetch);
                    default:
                        throw new NotImplementedException(rel.RelTypeCase.ToString());
                }
            }

            private Relation VisitFetch(Protobuf.FetchRel fetchRel)
            {
                long offset = 0;

                if (fetchRel.OffsetModeCase == Protobuf.FetchRel.OffsetModeOneofCase.Offset)
                {
#pragma warning disable CS0612 // Type or member is obsolete
                    offset = fetchRel.Offset;
#pragma warning restore CS0612 // Type or member is obsolete
                }
                else if (fetchRel.OffsetModeCase == Protobuf.FetchRel.OffsetModeOneofCase.OffsetExpr)
                {
                    if (fetchRel.OffsetExpr.RexTypeCase != Protobuf.Expression.RexTypeOneofCase.Literal)
                    {
                        throw new SubstraitParseException("Only literal expressions are supported for fetch offset in Flowtide");
                    }
                    if (fetchRel.OffsetExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I8)
                    {
                        offset = fetchRel.OffsetExpr.Literal.I8;
                    }
                    else if (fetchRel.OffsetExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I16)
                    {
                        offset = fetchRel.OffsetExpr.Literal.I16;
                    }
                    else if (fetchRel.OffsetExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I32)
                    {
                        offset = fetchRel.OffsetExpr.Literal.I32;
                    }
                    else if (fetchRel.OffsetExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I64)
                    {
                        offset = fetchRel.OffsetExpr.Literal.I64;
                    }
                    else
                    {
                        throw new SubstraitParseException("Only integer literals are supported for fetch offset in Flowtide");
                    }
                }

                long count = 0;

                if (fetchRel.CountModeCase == Protobuf.FetchRel.CountModeOneofCase.Count)
                {
#pragma warning disable CS0612 // Type or member is obsolete
                    count = fetchRel.Count;
#pragma warning restore CS0612 // Type or member is obsolete
                }
                else if (fetchRel.CountModeCase == Protobuf.FetchRel.CountModeOneofCase.CountExpr)
                {
                    if (fetchRel.CountExpr.RexTypeCase != Protobuf.Expression.RexTypeOneofCase.Literal)
                    {
                        throw new SubstraitParseException("Only literal expressions are supported for fetch count in Flowtide");
                    }
                    if (fetchRel.CountExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I8)
                    {
                        count = fetchRel.CountExpr.Literal.I8;
                    }
                    else if (fetchRel.CountExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I16)
                    {
                        count = fetchRel.CountExpr.Literal.I16;
                    }
                    else if (fetchRel.CountExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I32)
                    {
                        count = fetchRel.CountExpr.Literal.I32;
                    }
                    else if (fetchRel.CountExpr.Literal.LiteralTypeCase == Protobuf.Expression.Types.Literal.LiteralTypeOneofCase.I64)
                    {
                        count = fetchRel.CountExpr.Literal.I64;
                    }
                    else
                    {
                        throw new SubstraitParseException("Only integer literals are supported for fetch count in Flowtide");
                    }

                }

                if (offset < int.MinValue || count < int.MinValue)
                {
                    throw new InvalidOperationException("Offset and count in fetch relation must be greater than int min value");
                }
                if (count > int.MaxValue)
                {
                    throw new InvalidOperationException("Count in fetch relation cannot be greater than int max value");
                }
                if (offset > int.MaxValue)
                {
                    throw new InvalidOperationException("Offset in fetch relation cannot be greater than int max value");
                }
                var output = new FetchRelation()
                {
                    Input = VisitRel(fetchRel.Input),
                    Emit = GetEmit(fetchRel.Common),
                    Offset = (int)offset,
                    Count = (int)count
                };
                return output;
            }

            private Relation VisitExchange(Protobuf.ExchangeRel exchange)
            {
                ExchangeKind? exchangeKind = default;

                if (exchange.ExchangeKindCase == Protobuf.ExchangeRel.ExchangeKindOneofCase.ScatterByFields)
                {
                    var scatterExchangeKind = new ScatterExchangeKind()
                    {
                        Fields = new List<FieldReference>()
                    };
                    foreach(var field in exchange.ScatterByFields.Fields)
                    {
                        scatterExchangeKind.Fields.Add(ExpressionDeserializerImpl.VisitFieldReference(field));
                    }
                    exchangeKind = scatterExchangeKind;
                }
                else if (exchange.ExchangeKindCase == Protobuf.ExchangeRel.ExchangeKindOneofCase.Broadcast)
                {
                    exchangeKind = new BroadcastExchangeKind();
                    
                }
                else
                {
                    throw new NotImplementedException();
                }
                List<ExchangeTarget> targets = new List<ExchangeTarget>();
                foreach(var target in exchange.Targets)
                {
                    if (target.TargetTypeCase == Protobuf.ExchangeRel.Types.ExchangeTarget.TargetTypeOneofCase.Uri &&
                        target.Uri == "standard_output")
                    {
                        targets.Add(new StandardOutputExchangeTarget()
                        {
                            PartitionIds = target.PartitionId.ToList()
                        });
                    }
                    else if (target.TargetTypeCase == Protobuf.ExchangeRel.Types.ExchangeTarget.TargetTypeOneofCase.Extended)
                    {
                        var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(target.Extended.TypeUrl);
                        if (typeName == CustomProtobuf.SubstreamExchangeTarget.Descriptor.FullName)
                        {
                            var substreamTarget = target.Extended.Unpack<CustomProtobuf.SubstreamExchangeTarget>();
                            targets.Add(new SubstreamExchangeTarget()
                            {
                                PartitionIds = target.PartitionId.ToList(),
                                SubstreamName = substreamTarget.SubstreamName,
                                ExchangeTargetId = substreamTarget.ExchangeTargetId
                            });
                        }
                        else if (typeName == CustomProtobuf.PullBucketExchangeTarget.Descriptor.FullName)
                        {
                            var pullBucketTarget = target.Extended.Unpack<CustomProtobuf.PullBucketExchangeTarget>();
                            targets.Add(new PullBucketExchangeTarget()
                            {
                                PartitionIds = target.PartitionId.ToList(),
                                ExchangeTargetId = pullBucketTarget.ExchangeTargetId
                            });
                        }
                        else
                        {
                            throw new NotImplementedException($"Exchange target extension '{typeName}' is not supported by deserialization");
                        }
                    }
                    else
                    {
                        throw new NotImplementedException($"{target.Uri}");
                    }
                }

                return new ExchangeRelation()
                {
                    Input = VisitRel(exchange.Input),
                    ExchangeKind = exchangeKind,
                    Targets = targets,
                    Emit = GetEmit(exchange.Common),
                    PartitionCount = exchange.PartitionCount == 0 ? null : exchange.PartitionCount
                };
            }

            private JoinType GetJoinType(Protobuf.MergeJoinRel.Types.JoinType joinType)
            {
                switch (joinType)
                {
                    case Protobuf.MergeJoinRel.Types.JoinType.Right:
                        return JoinType.Right;
                    case Protobuf.MergeJoinRel.Types.JoinType.Outer:
                        return JoinType.Outer;
                    case Protobuf.MergeJoinRel.Types.JoinType.Inner:
                        return JoinType.Inner;
                    case Protobuf.MergeJoinRel.Types.JoinType.Left:
                        return JoinType.Left;
                    case Protobuf.MergeJoinRel.Types.JoinType.LeftMark:
                        return JoinType.LeftMark;
                    case Protobuf.MergeJoinRel.Types.JoinType.Unspecified:
                        return JoinType.Unspecified;
                    default:
                        throw new NotSupportedException(joinType.ToString());
                }
            }

            private Relation VisitMergeJoin(Protobuf.MergeJoinRel mergeJoin)
            {
                List<FieldReference> leftKeys = new List<FieldReference>();
                List<FieldReference> rightKeys = new List<FieldReference>();
                List<JoinComparisonType> comparisonTypes = new List<JoinComparisonType>();
                foreach (var key in mergeJoin.Keys)
                {
                    leftKeys.Add(ExpressionDeserializerImpl.VisitFieldReference(key.Left));
                    rightKeys.Add(ExpressionDeserializerImpl.VisitFieldReference(key.Right));

                    if (key.Comparison != null)
                    {
                        if (key.Comparison.Simple == Protobuf.ComparisonJoinKey.Types.SimpleComparisonType.Eq)
                        {
                            comparisonTypes.Add(JoinComparisonType.Equal);
                        }
                        else if (key.Comparison.InnerTypeCase == Protobuf.ComparisonJoinKey.Types.ComparisonType.InnerTypeOneofCase.CustomFunctionReference)
                        {
                            if (expressionDeserializer.TryGetFunctionName(key.Comparison.CustomFunctionReference, out var functionName))
                            {
                                if (functionName.Urn != FunctionsComparison.Urn)
                                {
                                    throw new NotSupportedException($"Merge join comparison extension '{functionName.Urn}' is not supported.");
                                }
                                var name = functionName.Name;
                                if (name == "lt")
                                {
                                    comparisonTypes.Add(JoinComparisonType.LessThan);
                                }
                                else if (name == "lte")
                                {
                                    comparisonTypes.Add(JoinComparisonType.LessThanOrEqual);
                                }
                                else if (name == "gt")
                                {
                                    comparisonTypes.Add(JoinComparisonType.GreaterThan);
                                }
                                else if (name == "gte")
                                {
                                    comparisonTypes.Add(JoinComparisonType.GreaterThanOrEqual);
                                }
                                else
                                {
                                    comparisonTypes.Add(JoinComparisonType.Equal);
                                }
                            }
                            else
                            {
                                comparisonTypes.Add(JoinComparisonType.Equal);
                            }
                        }
                        else
                        {
                            comparisonTypes.Add(JoinComparisonType.Equal);
                        }
                    }
                    else
                    {
                        comparisonTypes.Add(JoinComparisonType.Equal);
                    }
                }
                Expression? postJoinFilter = default;
                if (mergeJoin.PostJoinFilter != null)
                {
                    postJoinFilter = expressionDeserializer.VisitExpression(mergeJoin.PostJoinFilter);
                }
                int? multiJoinGroup = null;
                var optimization = mergeJoin.AdvancedExtension?.Optimization;
                if (optimization != null && Google.Protobuf.WellKnownTypes.Any.GetTypeName(optimization.TypeUrl) == CustomProtobuf.MultiJoinHint.Descriptor.FullName)
                {
                    multiJoinGroup = optimization.Unpack<CustomProtobuf.MultiJoinHint>().Group;
                }
                var output = new MergeJoinRelation()
                {
                    Emit = GetEmit(mergeJoin.Common),
                    Left = VisitRel(mergeJoin.Left),
                    Right = VisitRel(mergeJoin.Right),
                    LeftKeys = leftKeys,
                    RightKeys = rightKeys,
                    ComparisonTypes = comparisonTypes,
                    Type = GetJoinType(mergeJoin.Type),
                    PostJoinFilter = postJoinFilter,
                    MultiJoinGroup = multiJoinGroup
                };
                return output;
            }

            private Relation VisitWindow(Protobuf.ConsistentPartitionWindowRel windowRel)
            {
                List<SortField> orderBy = new List<SortField>();

                foreach(var sort in windowRel.Sorts)
                {
                    orderBy.Add(expressionDeserializer.VisitSortField(sort));
                }

                List<Expression> partitionBy = new List<Expression>();

                foreach (var partition in windowRel.PartitionExpressions) 
                {
                    partitionBy.Add(expressionDeserializer.VisitExpression(partition));
                }

                List<WindowFunction> windowFunctions = new List<WindowFunction>();

                foreach(var windowFunction in windowRel.WindowFunctions)
                {
                    windowFunctions.Add(expressionDeserializer.VisitWindowFunction(windowFunction)); 
                }

                var output = new ConsistentPartitionWindowRelation()
                {
                    Input = VisitRel(windowRel.Input),
                    Emit = GetEmit(windowRel.Common),
                    OrderBy = orderBy,
                    PartitionBy = partitionBy,
                    WindowFunctions = windowFunctions
                };

                return output;
            }

            private Relation VisitReference(Protobuf.ReferenceRel referenceRel)
            {
                var reference = new ReferenceRelation()
                {
                    RelationId = referenceRel.SubtreeOrdinal
                };
                SetReferenceOutputLength(reference.RelationId, length => reference.ReferenceOutputLength = length);
                return reference;
            }

            private Relation VisitExtensionMulti(Protobuf.ExtensionMultiRel extensionMulti)
            {
                var inputs = new List<Relation>();
                foreach (var input in extensionMulti.Inputs)
                {
                    inputs.Add(VisitRel(input));
                }
                var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(extensionMulti.Detail.TypeUrl);
                if (typeName == CustomProtobuf.IterationRelation.Descriptor.FullName)
                {
                    var loopPlan = inputs[0];
                    Relation? inputRel = default;
                    if (inputs.Count > 1)
                    {
                        inputRel = inputs[1];
                    }
                    var iterationRel = extensionMulti.Detail.Unpack<CustomProtobuf.IterationRelation>();
                    var rel = new IterationRelation()
                    {
                        Input = inputRel,
                        LoopPlan = loopPlan,
                        IterationName = iterationRel.IterationName,
                        SkipIterateCondition = iterationRel.SkipIterateCondition != null ? expressionDeserializer.VisitExpression(iterationRel.SkipIterateCondition) : null,
                        MaxIterations = iterationRel.HasMaxIterations ? iterationRel.MaxIterations : null,
                        Emit = GetEmit(extensionMulti.Common)
                    };
                    return rel;
                }
                throw new NotImplementedException();
            }

            private Relation VisitWrite(Protobuf.WriteRel writeRel)
            {
                var input = VisitRel(writeRel.Input);

                var namedStruct = expressionDeserializer.ParseNamedStruct(writeRel.TableSchema);

                List<string> namedTable = new List<string>();
                if (writeRel.NamedTable != null)
                {
                    namedTable.AddRange(writeRel.NamedTable.Names);
                }

                var namedTableObj = new NamedTable()
                {
                    Names = namedTable
                };

                var emitData = GetEmit(writeRel.Common);

                bool overwrite = false;
                if (writeRel.CreateMode == Protobuf.WriteRel.Types.CreateMode.ReplaceIfExists)
                {
                    overwrite = true;
                }

                List<string>? primaryKeyNames = null;
                if (writeRel.AdvancedExtension?.Enhancement != null)
                {
                    var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(writeRel.AdvancedExtension.Enhancement.TypeUrl);
                    if (typeName == CustomProtobuf.WriteRelationPrimaryKeys.Descriptor.FullName)
                    {
                        var primaryKeys = writeRel.AdvancedExtension.Enhancement.Unpack<CustomProtobuf.WriteRelationPrimaryKeys>();
                        primaryKeyNames = primaryKeys.Names.ToList();
                    }
                    else
                    {
                        throw new NotImplementedException($"Write relation enhancement '{typeName}' is not supported by deserialization");
                    }
                }

                var writeRelation = new WriteRelation()
                {
                    Input = input,
                    NamedObject = namedTableObj,
                    TableSchema = namedStruct,
                    Emit = emitData,
                    Overwrite = overwrite,
                    PrimaryKeyNames = primaryKeyNames
                };

                return writeRelation;
            }

            private Relation VisitExtensionLeaf(Protobuf.ExtensionLeafRel extensionLeaf)
            {
                var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(extensionLeaf.Detail.TypeUrl);
                if (typeName == CustomProtobuf.TableFunctionRelation.Descriptor.FullName)
                {
                    var tableFuncRel = extensionLeaf.Detail.Unpack<CustomProtobuf.TableFunctionRelation>();

                    Expression? joinExpr = null;
                    if (tableFuncRel.JoinCondition != null)
                    {
                        joinExpr = expressionDeserializer.VisitExpression(tableFuncRel.JoinCondition);
                    }
                    JoinType joinType = JoinType.Unspecified;
                    switch (tableFuncRel.Type)
                    {
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Inner:
                            joinType = JoinType.Inner;
                            break;
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Left:
                            joinType = JoinType.Left;
                            break;
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Unspecified:
                            joinType = JoinType.Unspecified;
                            break;
                        default:
                            throw new NotImplementedException();
                    }
                    var rel = new TableFunctionRelation()
                    {
                        TableFunction = expressionDeserializer.VisitTableFunction(tableFuncRel.TableFunction),
                        Input = null,
                        JoinCondition = joinExpr,
                        Type = joinType,
                        Emit = GetEmit(extensionLeaf.Common)
                    };
                    return rel;
                }
                else if (typeName == CustomProtobuf.IterationReferenceReadRelation.Descriptor.FullName)
                {
                    var iterationRefRead = extensionLeaf.Detail.Unpack<CustomProtobuf.IterationReferenceReadRelation>();
                    var rel = new IterationReferenceReadRelation()
                    {
                        IterationName = iterationRefRead.IterationName,
                        ReferenceOutputLength = iterationRefRead.OutputLength,
                        Emit = GetEmit(extensionLeaf.Common)
                    };
                    return rel;
                }
                else if (typeName == CustomProtobuf.ReferenceRelation.Descriptor.FullName)
                {
                    var reference = new ReferenceRelation()
                    {
                        RelationId = extensionLeaf.Detail.Unpack<CustomProtobuf.ReferenceRelation>().RelationId
                    };
                    SetReferenceOutputLength(reference.RelationId, length => reference.ReferenceOutputLength = length);
                    return reference;
                }
                else if (typeName == CustomProtobuf.StandardOutputTargetReferenceRelation.Descriptor.FullName)
                {
                    var standardOutputRef = extensionLeaf.Detail.Unpack<CustomProtobuf.StandardOutputTargetReferenceRelation>();
                    var rel = new StandardOutputExchangeReferenceRelation()
                    {
                        RelationId = standardOutputRef.RelationId,
                        TargetId = standardOutputRef.TargetId
                    };
                    SetReferenceOutputLength(rel.RelationId, length => rel.ReferenceOutputLength = length);
                    return rel;
                }
                else if (typeName == CustomProtobuf.SubstreamExchangeReferenceRelation.Descriptor.FullName)
                {
                    var substreamRef = extensionLeaf.Detail.Unpack<CustomProtobuf.SubstreamExchangeReferenceRelation>();
                    return new SubstreamExchangeReferenceRelation()
                    {
                        SubStreamName = substreamRef.SubstreamName,
                        ExchangeTargetId = substreamRef.ExchangeTargetId,
                        ReferenceOutputLength = substreamRef.OutputLength,
                        Emit = GetEmit(extensionLeaf.Common)
                    };
                }
                else if (typeName == CustomProtobuf.PullExchangeReferenceRelation.Descriptor.FullName)
                {
                    var pullRef = extensionLeaf.Detail.Unpack<CustomProtobuf.PullExchangeReferenceRelation>();
                    return new PullExchangeReferenceRelation()
                    {
                        SubStreamName = pullRef.SubstreamName,
                        ExchangeTargetId = pullRef.ExchangeTargetId,
                        ReferenceOutputLength = pullRef.OutputLength,
                        Emit = GetEmit(extensionLeaf.Common)
                    };
                }

                throw new NotImplementedException();
            }

            private Relation VisitExtensionSingle(Protobuf.ExtensionSingleRel extensionSingle)
            {
                var input = VisitRel(extensionSingle.Input);

                var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(extensionSingle.Detail.TypeUrl);
                if (typeName == CustomProtobuf.SubStreamRootRelation.Descriptor.FullName)
                {
                    var substreamRoot = extensionSingle.Detail.Unpack<CustomProtobuf.SubStreamRootRelation>();
                    var rel = new SubStreamRootRelation()
                    {
                        Input = input,
                        Name = substreamRoot.SubstreamName,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                    return rel;
                }
                else if (typeName == CustomProtobuf.TableFunctionRelation.Descriptor.FullName)
                {
                    var tableFuncRel = extensionSingle.Detail.Unpack<CustomProtobuf.TableFunctionRelation>();
                    var expr = tableFuncRel.JoinCondition != null ? expressionDeserializer.VisitExpression(tableFuncRel.JoinCondition) : null;

                    JoinType joinType = JoinType.Unspecified;

                    switch (tableFuncRel.Type)
                    {
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Inner:
                            joinType = JoinType.Inner;
                            break;
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Left:
                            joinType = JoinType.Left;
                            break;
                        case CustomProtobuf.TableFunctionRelation.Types.JoinType.Unspecified:
                            joinType = JoinType.Unspecified;
                            break;
                        default:
                            throw new NotImplementedException();
                    }

                    var rel = new TableFunctionRelation()
                    {
                        TableFunction = expressionDeserializer.VisitTableFunction(tableFuncRel.TableFunction),
                        Input = input,
                        JoinCondition = expr,
                        Type = joinType,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                    return rel;
                }
                else if (typeName == CustomProtobuf.TopNRelation.Descriptor.FullName)
                {
                    
                    var topRel = extensionSingle.Detail.Unpack<CustomProtobuf.TopNRelation>();
                    List<SortField> sortFields = new List<SortField>();
                    foreach(var field in topRel.Sorts)
                    {
                        sortFields.Add(expressionDeserializer.VisitSortField(field));
                    }
                    var rel = new TopNRelation()
                    {
                        Input = input,
                        Count = topRel.Count,
                        Offset = topRel.Offset,
                        Emit = GetEmit(extensionSingle.Common),
                        Sorts = sortFields
                    };
                    return rel;

                }
                else if (typeName == CustomProtobuf.BufferRelation.Descriptor.FullName)
                {
                    return new BufferRelation()
                    {
                        Input = input,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                }
                else if (typeName == CustomProtobuf.NormalizationRelation.Descriptor.FullName)
                {
                    var normalization = extensionSingle.Detail.Unpack<CustomProtobuf.NormalizationRelation>();
                    return new NormalizationRelation()
                    {
                        Input = input,
                        KeyIndex = normalization.KeyIndex.ToList(),
                        Filter = normalization.Filter != null ? expressionDeserializer.VisitExpression(normalization.Filter) : null,
                        RowStore = normalization.RowStore != null ? ReadRowStore(normalization.RowStore) : null,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                }
                else if (typeName == CustomProtobuf.FetchRequiredColumnsRelation.Descriptor.FullName)
                {
                    var fetchRel = extensionSingle.Detail.Unpack<CustomProtobuf.FetchRequiredColumnsRelation>();
                    var fetches = new List<RowStoreFetch>(fetchRel.Fetches.Count);
                    foreach (var fetch in fetchRel.Fetches)
                    {
                        fetches.Add(new RowStoreFetch()
                        {
                            ReferenceColumn = fetch.ReferenceColumn,
                            StoreName = fetch.StoreName,
                            Columns = fetch.Columns.ToList()
                        });
                    }
                    return new FetchRequiredColumnsRelation()
                    {
                        Input = input,
                        Fetches = fetches,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                }
                else if (typeName == CustomProtobuf.StoreDataColumnsRelation.Descriptor.FullName)
                {
                    var storeRel = extensionSingle.Detail.Unpack<CustomProtobuf.StoreDataColumnsRelation>();
                    if (storeRel.RowStore == null)
                    {
                        // A place for a store, the planner chooses its columns
                        return new StoreDataColumnsRelation()
                        {
                            Input = input,
                            Emit = GetEmit(extensionSingle.Common)
                        };
                    }
                    if (GetEmit(extensionSingle.Common) != null)
                    {
                        throw new InvalidOperationException($"Row store '{storeRel.RowStore.Name}' has an emit, a store data columns relation sends its kept columns and the reference.");
                    }
                    return new StoreDataColumnsRelation()
                    {
                        Input = input,
                        RowStore = ReadRowStore(storeRel.RowStore)
                    };
                }
                else if (typeName == CustomProtobuf.CheckRelation.Descriptor.FullName)
                {
                    var checkRel = extensionSingle.Detail.Unpack<CustomProtobuf.CheckRelation>();
                    var checks = new List<CheckDefinition>(checkRel.Checks.Count);
                    foreach (var check in checkRel.Checks)
                    {
                        checks.Add(VisitCheckDefinition(check));
                    }
                    return new CheckRelation()
                    {
                        Input = input,
                        Checks = checks,
                        Emit = GetEmit(extensionSingle.Common)
                    };
                }
                throw new NotImplementedException();
            }

            private CheckDefinition VisitCheckDefinition(CustomProtobuf.CheckRelation.Types.Check check)
            {
                if (check.Condition == null)
                {
                    throw new InvalidOperationException("Check must have a condition");
                }
                var tags = new List<CheckTag>(check.Tags.Count);
                foreach (var tag in check.Tags)
                {
                    if (tag.Value == null)
                    {
                        throw new InvalidOperationException($"Check tag '{tag.Key}' must have a value");
                    }
                    tags.Add(new CheckTag()
                    {
                        Key = tag.Key,
                        Value = expressionDeserializer.VisitExpression(tag.Value)
                    });
                }
                var guards = new List<CheckGuard>(check.Guards.Count);
                foreach (var guard in check.Guards)
                {
                    if (guard.Expression == null)
                    {
                        throw new InvalidOperationException("Check guard must have an expression");
                    }
                    guards.Add(new CheckGuard()
                    {
                        Expression = expressionDeserializer.VisitExpression(guard.Expression),
                        Kind = GetCheckGuardKind(guard.Kind)
                    });
                }
                return new CheckDefinition()
                {
                    Condition = expressionDeserializer.VisitExpression(check.Condition),
                    Message = check.Message,
                    Tags = tags,
                    Guards = guards
                };
            }

            private static CheckGuardKind GetCheckGuardKind(CustomProtobuf.CheckRelation.Types.Guard.Types.Kind kind)
            {
                switch (kind)
                {
                    case CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsTrue:
                        return CheckGuardKind.IsTrue;
                    case CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsNotTrue:
                        return CheckGuardKind.IsNotTrue;
                    case CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsNull:
                        return CheckGuardKind.IsNull;
                    default:
                        throw new NotSupportedException($"Check guard kind {kind} is not supported.");
                }
            }

            private Relation VisitAggregate(Protobuf.AggregateRel aggregateRel)
            {
                var relation = new AggregateRelation()
                {
                    Input = VisitRel(aggregateRel.Input),
                    Groupings = new List<AggregateGrouping>(),
                    Measures = new List<AggregateMeasure>()
                };

                if (aggregateRel.Groupings.Count > 0)
                {
                    foreach (var grouping in aggregateRel.Groupings)
                    {
                        var aggGroup = new AggregateGrouping()
                        {
                            GroupingExpressions = new List<Expression>()
                        };
                        if (grouping.ExpressionReferences.Count > 0)
                        {
                            foreach(var index in grouping.ExpressionReferences)
                            {
                                aggGroup.GroupingExpressions.Add(expressionDeserializer.VisitExpression(aggregateRel.GroupingExpressions[(int)index]));
                            }
                        }
                        else
                        {
#pragma warning disable CS0612 // Type or member is obsolete
                            foreach (var expr in grouping.GroupingExpressions)
                            {
                                aggGroup.GroupingExpressions.Add(expressionDeserializer.VisitExpression(expr));
                            }
#pragma warning restore CS0612 // Type or member is obsolete
                        }
                            
                        relation.Groupings.Add(aggGroup);
                    }
                }
                if (aggregateRel.Measures.Count > 0)
                {
                    foreach (var measure in aggregateRel.Measures)
                    {
                        Expression? filter = default;
                        if (measure.Filter != null)
                        {
                            filter = expressionDeserializer.VisitExpression(measure.Filter);
                        }
                        var func = expressionDeserializer.VisitAggregateFunction(measure.Measure_);
                        relation.Measures.Add(new AggregateMeasure()
                        {
                            Filter = filter,
                            Measure = func
                        });
                    }
                }

                return relation;
            }

            private static List<int>? GetEmit(Protobuf.RelCommon relCommon)
            {
                if (relCommon == null)
                {
                    return null;
                }
                switch (relCommon.EmitKindCase)
                {
                    case Protobuf.RelCommon.EmitKindOneofCase.Direct:
                        return null;
                    case Protobuf.RelCommon.EmitKindOneofCase.Emit:
                        return relCommon.Emit.OutputMapping.ToList();
                    default:
                        // A common part that only carries hints
                        return null;
                }
            }

            private Relation VisitSet(Protobuf.SetRel setRel)
            {
                var set = new SetRelation()
                {
                    Inputs = new List<Relation>()
                };

                for (int i = 0; i < setRel.Inputs.Count; i++)
                {
                    set.Inputs.Add(VisitRel(setRel.Inputs[i]));
                }
                // Both enums use the numbers of the Substrait specification
                set.Operation = (SetOperation)(int)setRel.Op;
                if (!Enum.IsDefined(set.Operation))
                {
                    throw new SubstraitParseException($"The set operation {(int)setRel.Op} is not known.");
                }
                set.Emit = GetEmit(setRel.Common);
                return set;
            }

            private Relation VisitProject(Protobuf.ProjectRel projectRel)
            {
                var input = VisitRel(projectRel.Input);
                var project = new Relations.ProjectRelation()
                {
                    Input = input,
                    Expressions = new List<Expressions.Expression>(),
                    Emit = GetEmit(projectRel.Common)
                };

                if (projectRel.Expressions.Count > 0)
                {
                    foreach (var expr in projectRel.Expressions)
                    {
                        project.Expressions.Add(expressionDeserializer.VisitExpression(expr));
                    }
                }
                return project;
            }

            
            private static RowStoreDefinition ReadRowStore(CustomProtobuf.RowStoreDefinition rowStore)
            {
                return new RowStoreDefinition()
                {
                    Name = rowStore.Name,
                    StoredColumns = rowStore.StoredColumns.ToList()
                };
            }

            // A read's row store and content store, either may miss
            private static (RowStoreDefinition? RowStore, RowStoreDefinition? ContentStore) ReadRowStoreEnhancement(Protobuf.ReadRel readRel)
            {
                if (readRel.AdvancedExtension?.Enhancement == null)
                {
                    return (null, null);
                }
                var typeName = Google.Protobuf.WellKnownTypes.Any.GetTypeName(readRel.AdvancedExtension.Enhancement.TypeUrl);
                if (typeName == CustomProtobuf.ReadRowStores.Descriptor.FullName)
                {
                    var stores = readRel.AdvancedExtension.Enhancement.Unpack<CustomProtobuf.ReadRowStores>();
                    if (stores.ContentStore == null)
                    {
                        throw new InvalidOperationException("The row stores of a read name no content store, a row store alone is written as a row store definition.");
                    }
                    return (stores.RowStore != null ? ReadRowStore(stores.RowStore) : null, ReadRowStore(stores.ContentStore));
                }
                if (typeName != CustomProtobuf.RowStoreDefinition.Descriptor.FullName)
                {
                    // Another engine's enhancement, ignored as before
                    return (null, null);
                }
                return (ReadRowStore(readRel.AdvancedExtension.Enhancement.Unpack<CustomProtobuf.RowStoreDefinition>()), null);
            }

            private Relation VisitRead(Protobuf.ReadRel readRel)
            {
                // A struct column's field names follow its own name
                var namedStruct = expressionDeserializer.ParseNamedStruct(readRel.BaseSchema);

                
                if (readRel.ReadTypeCase == Protobuf.ReadRel.ReadTypeOneofCase.NamedTable)
                {
                    List<string> namedTable = new List<string>();
                    namedTable.AddRange(readRel.NamedTable.Names);
                    var (rowStore, contentStore) = ReadRowStoreEnhancement(readRel);

                    return new ReadRelation()
                    {
                        BaseSchema = namedStruct,
                        NamedTable = new Type.NamedTable()
                        {
                            Names = namedTable
                        },
                        Filter = readRel.Filter != null ? expressionDeserializer.VisitExpression(readRel.Filter) : null,
                        RowStore = rowStore,
                        ContentStore = contentStore,
                        Emit = GetEmit(readRel.Common)
                    };
                }
                else if (readRel.ReadTypeCase == Protobuf.ReadRel.ReadTypeOneofCase.VirtualTable)
                {
                    List<StructExpression> virtualTableExprs = new List<StructExpression>();
                    foreach (var expr in readRel.VirtualTable.Expressions)
                    {
                        virtualTableExprs.Add(expressionDeserializer.VisitStruct(expr));
                    }
                    VirtualTable virtualTable = new VirtualTable()
                    {
                        Expressions = virtualTableExprs
                    };
                    return new VirtualTableReadRelation()
                    {
                        BaseSchema = namedStruct,
                        Emit = GetEmit(readRel.Common),
                        Values = virtualTable
                    };
                }
                else
                {
                    throw new NotImplementedException("Read relation must have either named table or virtual table expressions");
                }
            }

            private Relation VisitFilter(Protobuf.FilterRel filterRel)
            {
                var input = VisitRel(filterRel.Input);

                if (filterRel.Condition == null)
                {
                    throw new InvalidOperationException("Filter must have a condition");
                }

                var filter = new FilterRelation()
                {
                    Input = input,
                    Condition = expressionDeserializer.VisitExpression(filterRel.Condition),
                    Emit = GetEmit(filterRel.Common)
                };

                return filter;
            }

            private Relation VisitJoin(Protobuf.JoinRel joinRel)
            {
                var inputLeft = VisitRel(joinRel.Left);
                var inputRight = VisitRel(joinRel.Right);
                var joinType = JoinType.Unspecified;
                switch (joinRel.Type)
                {
                    case Protobuf.JoinRel.Types.JoinType.Right:
                        joinType = JoinType.Right;
                        break;
                    case Protobuf.JoinRel.Types.JoinType.Inner:
                        joinType = JoinType.Inner;
                        break;
                    case Protobuf.JoinRel.Types.JoinType.Left:
                        joinType = JoinType.Left;
                        break;
                    case Protobuf.JoinRel.Types.JoinType.LeftMark:
                        joinType = JoinType.LeftMark;
                        break;
                    case Protobuf.JoinRel.Types.JoinType.Outer:
                        joinType = JoinType.Outer;
                        break;
                    case Protobuf.JoinRel.Types.JoinType.Unspecified:
                        joinType = JoinType.Unspecified;
                        break;
                    default:
                        throw new NotSupportedException("Join type not supported: " + joinRel.Type);
                }
                var joinRelation = new JoinRelation()
                {
                    Left = inputLeft,
                    Right = inputRight,
                    Emit = GetEmit(joinRel.Common),
                    Type = joinType
                };
                if (joinRel.Expression != null)
                {
                    joinRelation.Expression = expressionDeserializer.VisitExpression(joinRel.Expression);
                }
                if (joinRel.PostJoinFilter != null)
                {
                    joinRelation.PostJoinFilter = expressionDeserializer.VisitExpression(joinRel.PostJoinFilter);
                }
                return joinRelation;
            }
        }

        public Plan Deserialize(string json)
        {
            var parser = new Google.Protobuf.JsonParser(new Google.Protobuf.JsonParser.Settings(300, CustomProtoTypeRegistry.Instance));
            var plan = parser.Parse<Protobuf.Plan>(json);
            return Deserialize(plan);
        }

        public static Plan DeserializeFromJson(string json)
        {
            var deserializer = new SubstraitDeserializer();
            return deserializer.Deserialize(json);
        }

        public Plan Deserialize(Protobuf.Plan plan)
        {
            var impl = new SubstraitDeserializerImpl(plan);
            return impl.Convert();
        }
    }
}
