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

using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.IfThen;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using FlowtideDotNet.Substrait.FunctionExtensions;
using Google.Protobuf;
using System.Buffers.Binary;
using Substrait.Protobuf;
using Protobuf = Substrait.Protobuf;

namespace FlowtideDotNet.Substrait
{
    /// <summary>
    /// Serializes a <see cref="Plan"/> into the Substrait protobuf format or its JSON
    /// representation, the counterpart of <see cref="SubstraitDeserializer"/>. A serialized
    /// plan is how plans travel between processes, for example to Orleans grains, and a
    /// deserialization always produces a fresh plan instance, which matters because building
    /// a stream mutates the plan in place.
    /// </summary>
    public class SubstraitSerializer
    {
        /// <summary>
        /// Writes function options, each option keeps a single preference value.
        /// </summary>
        private static void AddOptions(
            Google.Protobuf.Collections.RepeatedField<Protobuf.FunctionOption> target,
            SortedList<string, string>? options)
        {
            if (options == null)
            {
                return;
            }
            foreach (var option in options)
            {
                var functionOption = new Protobuf.FunctionOption()
                {
                    Name = option.Key
                };
                functionOption.Preference.Add(option.Value);
                target.Add(functionOption);
            }
        }

        internal const string NullTypeMarker = "null";

        private sealed class SerializerVisitorState
        {
            private uint urnCounter = 1;
            private uint extensionCounter = 1;
            private readonly Dictionary<string, uint> _urns = new(StringComparer.Ordinal);
            private readonly Dictionary<(string Urn, string Name), uint> _typeExtensions = new();
            private readonly Dictionary<(string Urn, string Name), uint> _functionsExtensions = new();

            public SerializerVisitorState(Protobuf.Plan root, bool includeHints)
            {
                Root = root;
                IncludeHints = includeHints;
            }

            public bool IncludeHints { get; }

            private uint GetUrnAnchor(string urn)
            {
                ExtensionUrn.Validate(urn);
                if (_urns.TryGetValue(urn, out var existing)) return existing;
                var anchor = urnCounter++;
                _urns.Add(urn, anchor);
                Root.ExtensionUrns.Add(new Protobuf.SimpleExtensionURN { Urn = urn, ExtensionUrnAnchor = anchor });
                return anchor;
            }

            public uint GetFunctionExtensionAnchor(string urn, string name)
            {
                var key = (urn, name);
                if (_functionsExtensions.TryGetValue(key, out var id))
                {
                    return id;
                }
                var anchor = GetUrnAnchor(urn);
                var functionAnchor = extensionCounter++;
                Root.Extensions.Add(new Protobuf.SimpleExtensionDeclaration()
                {
                    ExtensionFunction = new Protobuf.SimpleExtensionDeclaration.Types.ExtensionFunction()
                    {
                        ExtensionUrnReference = (uint)anchor,
                        FunctionAnchor = functionAnchor,
                        Name = name
                    }
                });
                _functionsExtensions.Add(key, functionAnchor);
                return functionAnchor;
            }

            private uint GetUserDefinedTypeId(string urn, string name)
            {
                var key = (urn, name);
                if (!_typeExtensions.TryGetValue(key, out var id))
                {
                    var anchor = GetUrnAnchor(urn);
                    var typeAnchor = extensionCounter++;
                    Root.Extensions.Add(new Protobuf.SimpleExtensionDeclaration()
                    {
                        ExtensionType = new Protobuf.SimpleExtensionDeclaration.Types.ExtensionType()
                        {
                            ExtensionUrnReference = (uint)anchor,
                            Name = name,
                            TypeAnchor = typeAnchor
                        }
                    });
                    id = typeAnchor;
                    _typeExtensions.Add(key, id);
                }
                return id;
            }

            private uint GetAnyTypeId()
            {
                return GetUserDefinedTypeId(FunctionsTypes.Urn, FunctionsTypes.Dynamic);
            }

            private Protobuf.Type GetNamedStructAsUserDefinedType(Type.NamedStruct namedStruct, Protobuf.Type.Types.Nullability nullability)
            {
                var userDefined = new Protobuf.Type.Types.UserDefined()
                {
                    Nullability = nullability,
                    TypeReference = GetUserDefinedTypeId(FunctionsTypes.Urn, FunctionsTypes.NamedStruct)
                };
                foreach (var name in namedStruct.Names)
                {
                    userDefined.TypeParameters.Add(new Protobuf.Type.Types.Parameter()
                    {
                        String = name
                    });
                }
                if (namedStruct.Struct != null)
                {
                    var structType = new Protobuf.Type.Types.Struct();
                    foreach (var fieldType in namedStruct.Struct.Types)
                    {
                        structType.Types_.Add(GetType(fieldType));
                    }
                    userDefined.TypeParameters.Add(new Protobuf.Type.Types.Parameter()
                    {
                        DataType = new Protobuf.Type()
                        {
                            Struct = structType
                        }
                    });
                }
                return new Protobuf.Type()
                {
                    UserDefined = userDefined
                };
            }

            public Protobuf.Type GetType(SubstraitBaseType type, List<string>? names = default)
            {
                Protobuf.Type.Types.Nullability nullable = type.Nullable ? Protobuf.Type.Types.Nullability.Nullable : Protobuf.Type.Types.Nullability.Required;
                switch (type.Type)
                {
                    case Type.SubstraitType.Int64:
                        return new Protobuf.Type()
                        {
                            I64 = new Protobuf.Type.Types.I64()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Int32:
                        return new Protobuf.Type()
                        {
                            I32 = new Protobuf.Type.Types.I32()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Any:
                        var anyTypeId = GetAnyTypeId();
                        return new Protobuf.Type()
                        {
                            UserDefined = new Protobuf.Type.Types.UserDefined()
                            {
                                Nullability = nullable,
                                TypeReference = anyTypeId
                            }
                        };
                    case SubstraitType.Bool:
                        return new Protobuf.Type()
                        {
                            Bool = new Protobuf.Type.Types.Boolean()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Binary:
                        return new Protobuf.Type()
                        {
                            Binary = new Protobuf.Type.Types.Binary()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Date:
                        return new Protobuf.Type()
                        {
                            Date = new Protobuf.Type.Types.Date()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Decimal:
                        var decimalType = (DecimalType)type;
                        return new Protobuf.Type()
                        {
                            Decimal = new Protobuf.Type.Types.Decimal()
                            {
                                Nullability = nullable,
                                Precision = decimalType.Precision ?? 0,
                                Scale = decimalType.Scale ?? 0
                            }
                        };
                    case SubstraitType.Fp32:
                        return new Protobuf.Type()
                        {
                            Fp32 = new Protobuf.Type.Types.FP32()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Fp64:
                        return new Protobuf.Type()
                        {
                            Fp64 = new Protobuf.Type.Types.FP64()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.String:
                        return new Protobuf.Type()
                        {
                            String = new Protobuf.Type.Types.String()
                            {
                                Nullability = nullable
                            }
                        };
                    case SubstraitType.Struct:
                        if (type is not Type.NamedStruct namedStruct)
                        {
                            throw new InvalidOperationException("Struct must be NamedStruct");
                        }
                        if (names == null)
                        {
                            // No names list means the type is stored on its own, substrait keeps struct field
                            // names in a named struct only, so the names travel along in a user defined type.
                            return GetNamedStructAsUserDefinedType(namedStruct, nullable);
                        }
                        if (namedStruct.Struct == null)
                        {
                            throw new NotSupportedException("Inner structs must have data types");
                        }
                        var structType = new Protobuf.Type.Types.Struct();
                        for (int i = 0; i < namedStruct.Names.Count; i++)
                        {
                            names.Add(namedStruct.Names[i]);
                            structType.Types_.Add(GetType(namedStruct.Struct.Types[i], names));
                        }
                        if (namedStruct.Nullable)
                        {
                            // Written only when set, other plans keep their text
                            structType.Nullability = Protobuf.Type.Types.Nullability.Nullable;
                        }
                        return new Protobuf.Type()
                        {
                            Struct = structType
                        };
                    case SubstraitType.List:
                        if (type is ListType listType)
                        {
                            return new Protobuf.Type()
                            {
                                List = new Protobuf.Type.Types.List()
                                {
                                    Type = GetType(listType.ValueType, names),
                                    Nullability = nullable
                                }
                            };
                        }
                        else
                        {
                            throw new InvalidOperationException("List type must be ListType");
                        }
                    case SubstraitType.Map:
                        if (type is MapType mapType)
                        {
                            var keyType = GetType(mapType.KeyType, names);
                            var valueType = GetType(mapType.ValueType, names);
                            return new Protobuf.Type()
                            {
                                Map = new Protobuf.Type.Types.Map()
                                {
                                    Key = keyType,
                                    Value = valueType,
                                    Nullability = nullable
                                }
                            };
                        }
                        else
                        {
                            throw new InvalidOperationException("Map type must be MapType");
                        }
                    case SubstraitType.Null:
                        // The dynamic type with a marker, read back as null
                        var nullType = new Protobuf.Type.Types.UserDefined()
                        {
                            Nullability = nullable,
                            TypeReference = GetAnyTypeId()
                        };
                        nullType.TypeParameters.Add(new Protobuf.Type.Types.Parameter() { String = NullTypeMarker });
                        return new Protobuf.Type()
                        {
                            UserDefined = nullType
                        };
                    case SubstraitType.TimestampTz:
                        return new Protobuf.Type()
                        {
                            TimestampTz = new Protobuf.Type.Types.TimestampTZ()
                            {
                                Nullability = nullable
                            }
                        };
                    default:
                        throw new NotImplementedException(type.Type.ToString());
                }
            }

            public Protobuf.Plan Root { get; }
        }

        private sealed class SerializerExpressionVisitor : Substrait.Expressions.ExpressionVisitor<Protobuf.Expression, SerializerVisitorState>
        {
            public override Protobuf.Expression? VisitScalarFunction(ScalarFunction scalarFunction, SerializerVisitorState state)
            {
                var anchor = state.GetFunctionExtensionAnchor(scalarFunction.ExtensionUrn, scalarFunction.ExtensionName);

                var scalar = new Protobuf.Expression.Types.ScalarFunction()
                {
                    FunctionReference = anchor,
                };
                foreach (var arg in scalarFunction.Arguments)
                {
                    scalar.Arguments.Add(new Protobuf.FunctionArgument()
                    {
                        Value = Visit(arg, state)
                    });
                }
                AddOptions(scalar.Options, scalarFunction.Options);

                return new Protobuf.Expression()
                {
                    ScalarFunction = scalar
                };
            }

            public override Protobuf.Expression? VisitBoolLiteral(BoolLiteral boolLiteral, SerializerVisitorState state)
            {
                return new Protobuf.Expression()
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        Boolean = boolLiteral.Value
                    }
                };
            }

            public override Protobuf.Expression? VisitStringLiteral(StringLiteral stringLiteral, SerializerVisitorState state)
            {
                return new Protobuf.Expression()
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        String = stringLiteral.Value
                    }
                };
            }

            public override Protobuf.Expression? VisitNumericLiteral(NumericLiteral numericLiteral, SerializerVisitorState state)
            {
                decimal value = numericLiteral.Value;
                var literal = new Protobuf.Expression.Types.Literal();
                if (value % 1 == 0)
                {
                    if (value >= long.MinValue && value <= long.MaxValue)
                    {
                        literal.I64 = (long)value;
                    }
                    else
                    {
                        literal.Decimal = DecimalLiteral(value);
                    }
                }
                else
                {
                    double asDouble = (double)value;
                    decimal back = (decimal)asDouble;
                    // A double keeps about fifteen digits
                    if (back == value && (double)back == asDouble)
                    {
                        literal.Fp64 = asDouble;
                    }
                    else
                    {
                        literal.Decimal = DecimalLiteral(value);
                    }
                }
                return new Protobuf.Expression()
                {
                    Literal = literal
                };
            }

            private static Protobuf.Expression.Types.Literal.Types.Decimal DecimalLiteral(decimal value)
            {
                Span<int> parts = stackalloc int[4];
                decimal.GetBits(value, parts);
                var unscaled = new UInt128((uint)parts[2], ((ulong)(uint)parts[1] << 32) | (uint)parts[0]);
                Int128 signed = value < 0 ? -(Int128)unscaled : (Int128)unscaled;
                // Sixteen bytes with the lowest byte first
                Span<byte> bytes = stackalloc byte[16];
                BinaryPrimitives.WriteInt128LittleEndian(bytes, signed);
                return new Protobuf.Expression.Types.Literal.Types.Decimal()
                {
                    Value = ByteString.CopyFrom(bytes),
                    Precision = 38,
                    Scale = (parts[3] >> 16) & 0xFF
                };
            }

            public override Protobuf.Expression? VisitNullLiteral(NullLiteral nullLiteral, SerializerVisitorState state)
            {
                return new Protobuf.Expression
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        Null = new Protobuf.Type()
                    }
                };
            }

            public override Protobuf.Expression? VisitIfThen(IfThenExpression ifThenExpression, SerializerVisitorState state)
            {
                var ifThen = new Protobuf.Expression.Types.IfThen();
                foreach (var ifStatement in ifThenExpression.Ifs)
                {
                    ifThen.Ifs.Add(new Protobuf.Expression.Types.IfThen.Types.IfClause()
                    {
                        If = Visit(ifStatement.If, state),
                        Then = Visit(ifStatement.Then, state)
                    });
                }
                if (ifThenExpression.Else != null)
                {
                    ifThen.Else = Visit(ifThenExpression.Else, state);
                }
                return new Protobuf.Expression()
                {
                    IfThen = ifThen
                };
            }

            public override Protobuf.Expression? VisitListNestedExpression(ListNestedExpression listNestedExpression, SerializerVisitorState state)
            {
                var list = new Protobuf.Expression.Types.Nested.Types.List();

                foreach(var item in listNestedExpression.Values)
                {
                    var itemExpr = Visit(item, state);
                    if (itemExpr == null)
                    {
                        throw new InvalidOperationException("Array literal contained expression that could not be parsed.");
                    }
                    list.Values.Add(itemExpr);
                }
                
                return new Protobuf.Expression()
                {
                    Nested = new Protobuf.Expression.Types.Nested()
                    {
                        List = list
                    }
                };
            }

            public override Protobuf.Expression? VisitArrayLiteral(ArrayLiteral arrayLiteral, SerializerVisitorState state)
            {
                var list = new Protobuf.Expression.Types.Literal.Types.List();

                foreach (var item in arrayLiteral.Expressions)
                {
                    var itemExpr = Visit(item, state);
                    if (itemExpr == null)
                    {
                        throw new InvalidOperationException("Array literal contained expression that could not be parsed.");
                    }
                    if (itemExpr.Literal != null)
                    {
                        list.Values.Add(itemExpr.Literal);
                    }
                    else
                    {
                        throw new InvalidOperationException("Array literal can only contain literals");
                    }
                }

                var expr = new Protobuf.Expression()
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        List = list
                    }
                };
                return expr;
            }

            public override Protobuf.Expression? VisitDirectFieldReference(DirectFieldReference directFieldReference, SerializerVisitorState state)
            {
                var fieldRef = new Protobuf.Expression.Types.FieldReference()
                {
                    DirectReference = SerializeSegment(directFieldReference.ReferenceSegment)
                };

                if (directFieldReference.Root is OuterReference outerReference)
                {
                    fieldRef.OuterReference = new Protobuf.Expression.Types.FieldReference.Types.OuterReference()
                    {
                        StepsOut = outerReference.StepsOut
                    };
                }
                else if (directFieldReference.Root is RootReference)
                {
                    fieldRef.RootReference = new Protobuf.Expression.Types.FieldReference.Types.RootReference();
                }

                return new Protobuf.Expression()
                {
                    Selection = fieldRef
                };
            }

            /// <summary>
            /// Writes a segment with the segments nested under it.
            /// </summary>
            internal static Protobuf.Expression.Types.ReferenceSegment SerializeSegment(ReferenceSegment segment)
            {
                var result = new Protobuf.Expression.Types.ReferenceSegment();
                if (segment is StructReferenceSegment structSegment)
                {
                    result.StructField = new Protobuf.Expression.Types.ReferenceSegment.Types.StructField()
                    {
                        Field = structSegment.Field
                    };
                    if (segment.Child != null)
                    {
                        result.StructField.Child = SerializeSegment(segment.Child);
                    }
                    return result;
                }
                if (segment is MapKeyReferenceSegment mapSegment)
                {
                    result.MapKey = new Protobuf.Expression.Types.ReferenceSegment.Types.MapKey()
                    {
                        MapKey_ = new Protobuf.Expression.Types.Literal()
                        {
                            String = mapSegment.Key
                        }
                    };
                    if (segment.Child != null)
                    {
                        result.MapKey.Child = SerializeSegment(segment.Child);
                    }
                    return result;
                }
                throw new NotSupportedException($"A reference segment of type {segment.GetType().Name} cannot be serialized.");
            }

            public override Protobuf.Expression? VisitSingularOrList(SingularOrListExpression singularOrList, SerializerVisitorState state)
            {
                var list = new Protobuf.Expression.Types.SingularOrList()
                {
                    Value = Visit(singularOrList.Value, state)
                };

                foreach (var opt in singularOrList.Options)
                {
                    list.Options.Add(Visit(opt, state));
                }
                return new Protobuf.Expression()
                {
                    SingularOrList = list
                };
            }

            public override Protobuf.Expression? VisitMultiOrList(MultiOrListExpression multiOrList, SerializerVisitorState state)
            {
                var list = new Protobuf.Expression.Types.MultiOrList();

                foreach (var val in multiOrList.Value)
                {
                    list.Value.Add(Visit(val, state));
                }
                foreach (var opt in multiOrList.Options)
                {
                    var record = new Protobuf.Expression.Types.MultiOrList.Types.Record();
                    foreach (var optVal in opt.Fields)
                    {
                        record.Fields.Add(Visit(optVal, state));
                    }
                    list.Options.Add(record);
                }
                return new Protobuf.Expression()
                {
                    MultiOrList = list
                };
            }

            public override Protobuf.Expression? VisitCastExpression(CastExpression castExpression, SerializerVisitorState state)
            {
                return new Protobuf.Expression()
                {
                    Cast = new Protobuf.Expression.Types.Cast()
                    {
                        Input = Visit(castExpression.Expression, state),
                        FailureBehavior = Protobuf.Expression.Types.Cast.Types.FailureBehavior.ReturnNull,
                        Type = state.GetType(castExpression.Type)
                    }
                };
            }

            public override Protobuf.Expression? VisitStructExpression(StructExpression structExpression, SerializerVisitorState state)
            {
                var s = new Protobuf.Expression.Types.Nested.Types.Struct();
                foreach (var field in structExpression.Fields)
                {
                    s.Fields.Add(Visit(field, state));
                }
                return new Protobuf.Expression()
                {
                    Nested = new Protobuf.Expression.Types.Nested()
                    {
                        Struct = s
                    }
                };
            }

            public override Protobuf.Expression? VisitBinaryLiteral(BinaryLiteral binaryLiteral, SerializerVisitorState state)
            {
                var literal = new Protobuf.Expression.Types.Literal();
                literal.Binary = ByteString.CopyFrom(binaryLiteral.Value);
                return new Protobuf.Expression()
                {
                    Literal = literal
                };
            }

            public override Protobuf.Expression? VisitMapNestedExpression(MapNestedExpression mapNestedExpression, SerializerVisitorState state)
            {
                var output = new Protobuf.Expression()
                {
                    Nested = new Protobuf.Expression.Types.Nested()
                    {
                        Map = new Protobuf.Expression.Types.Nested.Types.Map()
                    }
                };
                for (int i = 0; i < mapNestedExpression.KeyValues.Count; i++)
                {
                    var key = Visit(mapNestedExpression.KeyValues[i].Key, state);
                    var value = Visit(mapNestedExpression.KeyValues[i].Value, state);

                    output.Nested.Map.KeyValues.Add(new Protobuf.Expression.Types.Nested.Types.Map.Types.KeyValue()
                    {
                        Key = key,
                        Value = value
                    });
                }

                return output;
            }

            public override Protobuf.Expression? VisitSetPredicateExpression(SetPredicateExpression setPredicateExpression, SerializerVisitorState state)
            {
                var relVisitor = new SerializerVisitor();
                var relProto = relVisitor.Visit(setPredicateExpression.Relation, state);

                var subquery = new Protobuf.Expression.Types.Subquery()
                {
                    SetPredicate = new Protobuf.Expression.Types.Subquery.Types.SetPredicate()
                    {
                        PredicateOp = Protobuf.Expression.Types.Subquery.Types.SetPredicate.Types.PredicateOp.Exists,
                        Tuples = relProto
                    }
                };

                return new Protobuf.Expression()
                {
                    Subquery = subquery
                };
            }
        }

        private sealed class SerializerVisitor : RelationVisitor<Protobuf.Rel, SerializerVisitorState>
        {
            public SerializerVisitor()
            {
            }

            public override Protobuf.Rel Visit(Relation relation, SerializerVisitorState state)
            {
                var rel = base.Visit(relation, state);
                WriteCommon(relation, rel, state);
                return rel;
            }

            /// <summary>
            /// Writes the emit and hints of any relation.
            /// </summary>
            private static void WriteCommon(Relation relation, Protobuf.Rel rel, SerializerVisitorState state)
            {
                bool hints = state.IncludeHints && relation.Hint.HasHints;
                if (!relation.EmitSet && !hints)
                {
                    return;
                }
                var common = RelCommonAccess.GetOrCreate(rel);
                if (common == null)
                {
                    if (relation.EmitSet)
                    {
                        throw new NotSupportedException($"A {relation.GetType().Name} with an emit cannot be serialized.");
                    }
                    // Hints may be left out, they change no result
                    return;
                }
                if (relation.EmitSet && common.EmitKindCase != Protobuf.RelCommon.EmitKindOneofCase.Emit)
                {
                    common.Emit = new Protobuf.RelCommon.Types.Emit();
                    common.Emit.OutputMapping.AddRange(relation.Emit);
                }
                if (hints)
                {
                    common.Hint = new Protobuf.RelCommon.Types.Hint();
                    if (relation.Hint.Alias != null)
                    {
                        common.Hint.Alias = relation.Hint.Alias;
                    }
                    if (relation.Hint.Optimizations.Properties.Count > 0)
                    {
                        var optimizations = new CustomProtobuf.HintOptimizations();
                        // Sorted, so one plan always gives one text
                        foreach (var property in relation.Hint.Optimizations.Properties.OrderBy(x => x.Key, StringComparer.Ordinal))
                        {
                            optimizations.Properties.Add(property.Key, property.Value);
                        }
                        common.Hint.AdvancedExtension = new Protobuf.AdvancedExtension()
                        {
                            Optimization = Google.Protobuf.WellKnownTypes.Any.Pack(optimizations)
                        };
                    }
                }
            }

            public override Protobuf.Rel VisitReadRelation(ReadRelation readRelation, SerializerVisitorState state)
            {
                var readRel = new Protobuf.ReadRel();

                if (readRelation.NamedTable != null)
                {
                    readRel.NamedTable = new Protobuf.ReadRel.Types.NamedTable();
                    readRel.NamedTable.Names.AddRange(readRelation.NamedTable.Names);
                }
                if (readRelation.BaseSchema != null)
                {
                    readRel.BaseSchema = SerializeNamedStruct(readRelation.BaseSchema, state);
                }
                if (readRelation.Filter != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    readRel.Filter = exprVisitor.Visit(readRelation.Filter, state);
                }
                if (readRelation.EmitSet)
                {
                    readRel.Common = new Protobuf.RelCommon();
                    readRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    readRel.Common.Emit.OutputMapping.AddRange(readRelation.Emit);
                }
                if (readRelation.ContentStore != null)
                {
                    var stores = new CustomProtobuf.ReadRowStores() { ContentStore = SerializeRowStore(readRelation.ContentStore) };
                    if (readRelation.RowStore != null)
                    {
                        stores.RowStore = SerializeRowStore(readRelation.RowStore);
                    }
                    readRel.AdvancedExtension = new Protobuf.AdvancedExtension()
                    {
                        Enhancement = Google.Protobuf.WellKnownTypes.Any.Pack(stores)
                    };
                }
                else if (readRelation.RowStore != null)
                {
                    readRel.AdvancedExtension = new Protobuf.AdvancedExtension()
                    {
                        Enhancement = Google.Protobuf.WellKnownTypes.Any.Pack(SerializeRowStore(readRelation.RowStore))
                    };
                }

                return new Protobuf.Rel()
                {
                    Read = readRel
                };
            }

            public override Protobuf.Rel VisitProjectRelation(ProjectRelation projectRelation, SerializerVisitorState state)
            {
                var projectRel = new Protobuf.ProjectRel();

                if (projectRelation.Expressions != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    foreach (var expr in projectRelation.Expressions)
                    {
                        projectRel.Expressions.Add(exprVisitor.Visit(expr, state));
                    }
                }
                if (projectRelation.EmitSet)
                {
                    projectRel.Common = new Protobuf.RelCommon();
                    projectRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    projectRel.Common.Emit.OutputMapping.AddRange(projectRelation.Emit);
                }
                projectRel.Input = Visit(projectRelation.Input, state);

                return new Protobuf.Rel()
                {
                    Project = projectRel
                };
            }

            public override Protobuf.Rel VisitFilterRelation(FilterRelation filterRelation, SerializerVisitorState state)
            {
                var filterRel = new Protobuf.FilterRel();

                if (filterRelation.Condition != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    filterRel.Condition = exprVisitor.Visit(filterRelation.Condition, state);
                }
                if (filterRelation.EmitSet)
                {
                    filterRel.Common = new Protobuf.RelCommon();
                    filterRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    filterRel.Common.Emit.OutputMapping.AddRange(filterRelation.Emit);
                }

                filterRel.Input = Visit(filterRelation.Input, state);

                return new Protobuf.Rel()
                {
                    Filter = filterRel
                };
            }

            public override Protobuf.Rel VisitAggregateRelation(AggregateRelation aggregateRelation, SerializerVisitorState state)
            {
                var aggRel = new Protobuf.AggregateRel();

                if (aggregateRelation.Groupings != null)
                {
                    List<Expressions.Expression> uniqueExpresions = new List<Expressions.Expression>();

                    var exprVisitor = new SerializerExpressionVisitor();

                    foreach (var grouping in aggregateRelation.Groupings)
                    {
                        var grp = new Protobuf.AggregateRel.Types.Grouping();
                        foreach (var groupExpr in grouping.GroupingExpressions)
                        {
                            var index = uniqueExpresions.IndexOf(groupExpr);

                            if (index >= 0)
                            {
                                grp.ExpressionReferences.Add((uint)index);
                                continue;
                            }

                            uniqueExpresions.Add(groupExpr);
                            grp.ExpressionReferences.Add((uint)uniqueExpresions.Count - 1);
                        }
                        aggRel.Groupings.Add(grp);
                    }
                    aggRel.GroupingExpressions.AddRange(uniqueExpresions.Select(e => exprVisitor.Visit(e, state)));
                }

                if (aggregateRelation.Measures != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    foreach (var measure in aggregateRelation.Measures)
                    {
                        var m = new Protobuf.AggregateRel.Types.Measure();
                        if (measure.Filter != null)
                        {
                            m.Filter = exprVisitor.Visit(measure.Filter, state);
                        }
                        if (measure.Measure != null)
                        {
                            m.Measure_ = new Protobuf.AggregateFunction()
                            {
                                FunctionReference = state.GetFunctionExtensionAnchor(measure.Measure.ExtensionUrn, measure.Measure.ExtensionName)
                            };
                            if (measure.Measure.Arguments != null)
                            {
                                foreach (var arg in measure.Measure.Arguments)
                                {
                                    m.Measure_.Arguments.Add(new Protobuf.FunctionArgument()
                                    {
                                        Value = exprVisitor.Visit(arg, state)
                                    });
                                }
                            }
                            AddOptions(m.Measure_.Options, measure.Measure.Options);
                            if (measure.Measure.OutputType != null)
                            {
                                m.Measure_.OutputType = state.GetType(measure.Measure.OutputType);
                            }
                        }
                        aggRel.Measures.Add(m);
                    }
                }

                if (aggregateRelation.EmitSet)
                {
                    aggRel.Common = new Protobuf.RelCommon();
                    aggRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    aggRel.Common.Emit.OutputMapping.AddRange(aggregateRelation.Emit);
                }

                aggRel.Input = Visit(aggregateRelation.Input, state);

                return new Protobuf.Rel()
                {
                    Aggregate = aggRel
                };
            }

            public override Protobuf.Rel VisitIterationRelation(IterationRelation iterationRelation, SerializerVisitorState state)
            {
                FlowtideDotNet.Substrait.CustomProtobuf.IterationRelation iterRel = new FlowtideDotNet.Substrait.CustomProtobuf.IterationRelation();
                iterRel.IterationName = iterationRelation.IterationName;
                if (iterationRelation.SkipIterateCondition != null)
                {
                    iterRel.SkipIterateCondition = new SerializerExpressionVisitor().Visit(iterationRelation.SkipIterateCondition, state);
                }
                if (iterationRelation.MaxIterations.HasValue)
                {
                    iterRel.MaxIterations = iterationRelation.MaxIterations.Value;
                }

                var rel = new Protobuf.ExtensionMultiRel()
                {
                    Detail = Google.Protobuf.WellKnownTypes.Any.Pack(iterRel)
                };

                rel.Inputs.Add(Visit(iterationRelation.LoopPlan, state));
                if (iterationRelation.Input != null)
                {
                    rel.Inputs.Add(Visit(iterationRelation.Input, state));
                }

                if (iterationRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(iterationRelation.Emit);
                }

                return new Protobuf.Rel()
                {
                    ExtensionMulti = rel
                };
            }

            public override Protobuf.Rel VisitIterationReferenceReadRelation(IterationReferenceReadRelation iterationReferenceReadRelation, SerializerVisitorState state)
            {
                CustomProtobuf.IterationReferenceReadRelation iterRel = new CustomProtobuf.IterationReferenceReadRelation();
                iterRel.IterationName = iterationReferenceReadRelation.IterationName;
                iterRel.OutputLength = iterationReferenceReadRelation.ReferenceOutputLength;

                var rel = new Protobuf.ExtensionLeafRel();
                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(iterRel);

                if (iterationReferenceReadRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(iterationReferenceReadRelation.Emit);
                }

                return new Protobuf.Rel()
                {
                    ExtensionLeaf = rel
                };
            }

            public override Protobuf.Rel VisitJoinRelation(JoinRelation joinRelation, SerializerVisitorState state)
            {
                var joinRel = new Protobuf.JoinRel();

                var exprVisitor = new SerializerExpressionVisitor();
                if (joinRelation.Expression != null)
                {
                    joinRel.Expression = exprVisitor.Visit(joinRelation.Expression, state);
                }

                if (joinRelation.PostJoinFilter != null)
                {
                    joinRel.PostJoinFilter = exprVisitor.Visit(joinRelation.PostJoinFilter, state);
                }

                if (joinRelation.EmitSet)
                {
                    joinRel.Common = new Protobuf.RelCommon();
                    joinRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    joinRel.Common.Emit.OutputMapping.AddRange(joinRelation.Emit);
                }

                switch (joinRelation.Type)
                {
                    case JoinType.Inner:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.Inner;
                        break;
                    case JoinType.Unspecified:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.Unspecified;
                        break;
                    case JoinType.Left:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.Left;
                        break;
                    case JoinType.Outer:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.Outer;
                        break;
                    case JoinType.Right:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.Right;
                        break;
                    case JoinType.LeftMark:
                        joinRel.Type = Protobuf.JoinRel.Types.JoinType.LeftMark;
                        break;
                }

                joinRel.Left = Visit(joinRelation.Left, state);
                joinRel.Right = Visit(joinRelation.Right, state);

                return new Protobuf.Rel()
                {
                    Join = joinRel
                };
            }

            private Protobuf.Expression.Types.WindowFunction.Types.Bound GetWindowBound(WindowBound windowBound)
            {
                switch (windowBound.Type)
                {
                    case WindowBoundType.CurrentRow:
                        return new Protobuf.Expression.Types.WindowFunction.Types.Bound()
                        {
                            CurrentRow = new Protobuf.Expression.Types.WindowFunction.Types.Bound.Types.CurrentRow()
                        };
                    case WindowBoundType.Unbounded:
                        return new Protobuf.Expression.Types.WindowFunction.Types.Bound()
                        {
                            Unbounded = new Protobuf.Expression.Types.WindowFunction.Types.Bound.Types.Unbounded()
                        };
                    case WindowBoundType.PreceedingRow:
                        if (windowBound is PreceedingRowWindowBound rangeWindowBound)
                        {
                            return new Protobuf.Expression.Types.WindowFunction.Types.Bound()
                            {
                                Preceding = new Protobuf.Expression.Types.WindowFunction.Types.Bound.Types.Preceding()
                                {
                                    Offset = rangeWindowBound.Offset
                                }
                            };
                        }
                        throw new InvalidOperationException("PreceedingRange must be PreceedingRowWindowBound");
                    case WindowBoundType.FollowingRow:
                        if (windowBound is FollowingRowWindowBound followingRowWindowBound)
                        {
                            return new Protobuf.Expression.Types.WindowFunction.Types.Bound()
                            {
                                Following = new Protobuf.Expression.Types.WindowFunction.Types.Bound.Types.Following()
                                {
                                    Offset = followingRowWindowBound.Offset
                                }
                            };
                        }
                        throw new InvalidOperationException("FollowingRange must be FollowingRowWindowBound");
                    default:
                        throw new InvalidOperationException("Window bound type not implemented");
                }
            }

            private Protobuf.ConsistentPartitionWindowRel.Types.WindowRelFunction GetWindowRelFunction(WindowFunction windowFunction, SerializerVisitorState state)
            {
                var exprVisitor = new SerializerExpressionVisitor();

                var output = new ConsistentPartitionWindowRel.Types.WindowRelFunction()
                {
                };

                foreach(var arg in windowFunction.Arguments)
                {
                    output.Arguments.Add(new FunctionArgument()
                    {
                        Value = exprVisitor.Visit(arg, state)
                    });
                }

                output.FunctionReference = state.GetFunctionExtensionAnchor(windowFunction.ExtensionUrn, windowFunction.ExtensionName);
                output.Invocation = Protobuf.AggregateFunction.Types.AggregationInvocation.Unspecified;
                
                AddOptions(output.Options, windowFunction.Options);

                if (windowFunction.LowerBound != null)
                {
                    output.LowerBound = GetWindowBound(windowFunction.LowerBound);
                }
                if (windowFunction.UpperBound != null)
                {
                    output.UpperBound = GetWindowBound(windowFunction.UpperBound);
                }
                output.Phase = AggregationPhase.Unspecified;

                return output;
            }

            public override Rel VisitConsistentPartitionWindowRelation(ConsistentPartitionWindowRelation consistentPartitionWindowRelation, SerializerVisitorState state)
            {
                var rel = new ConsistentPartitionWindowRel();

                var exprVisitor = new SerializerExpressionVisitor();

                if (consistentPartitionWindowRelation.PartitionBy != null)
                {
                    foreach (var expr in consistentPartitionWindowRelation.PartitionBy)
                    {
                        rel.PartitionExpressions.Add(exprVisitor.Visit(expr, state));
                    }
                }

                if (consistentPartitionWindowRelation.OrderBy != null)
                {
                    foreach (var order in consistentPartitionWindowRelation.OrderBy)
                    {
                        rel.Sorts.Add(GetSortField(order, state));
                    }
                }

                foreach(var func in consistentPartitionWindowRelation.WindowFunctions)
                {
                    rel.WindowFunctions.Add(GetWindowRelFunction(func, state));
                }

                rel.Input = Visit(consistentPartitionWindowRelation.Input, state);

                if (consistentPartitionWindowRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(consistentPartitionWindowRelation.Emit);
                }

                return new Rel()
                {
                    Window = rel
                };
            }

            public override Rel VisitMergeJoinRelation(MergeJoinRelation mergeJoinRelation, SerializerVisitorState state)
            {
                var rel = new MergeJoinRel();

                var exprVisitor = new SerializerExpressionVisitor();

                for (int i = 0; i < mergeJoinRelation.LeftKeys.Count; i++)
                {
                    var leftKey = mergeJoinRelation.LeftKeys[i];
                    var rightKey = mergeJoinRelation.RightKeys[i];
                    var comparisonType = mergeJoinRelation.ComparisonTypes != null && i < mergeJoinRelation.ComparisonTypes.Count 
                        ? mergeJoinRelation.ComparisonTypes[i] 
                        : JoinComparisonType.Equal;

                    ComparisonJoinKey.Types.ComparisonType comparison;
                    if (comparisonType == JoinComparisonType.Equal)
                    {
                        comparison = new ComparisonJoinKey.Types.ComparisonType()
                        {
                            Simple = ComparisonJoinKey.Types.SimpleComparisonType.Eq
                        };
                    }
                    else
                    {
                        string extensionName;
                        if (comparisonType == JoinComparisonType.LessThan)
                        {
                            extensionName = "lt";
                        }
                        else if (comparisonType == JoinComparisonType.LessThanOrEqual)
                        {
                            extensionName = "lte";
                        }
                        else if (comparisonType == JoinComparisonType.GreaterThan)
                        {
                            extensionName = "gt";
                        }
                        else // GreaterThanOrEqual
                        {
                            extensionName = "gte";
                        }
                        var anchor = state.GetFunctionExtensionAnchor(FunctionsComparison.Urn, extensionName);
                        comparison = new ComparisonJoinKey.Types.ComparisonType()
                        {
                            CustomFunctionReference = anchor
                        };
                    }

                    if (leftKey is DirectFieldReference directFieldReferenceLeft &&
                        directFieldReferenceLeft.ReferenceSegment is StructReferenceSegment structReferenceSegmentLeft &&
                        rightKey is DirectFieldReference directFieldReferenceRight &&
                        directFieldReferenceRight.ReferenceSegment is StructReferenceSegment structReferenceSegmentRight)
                    {
                        rel.Keys.Add(new ComparisonJoinKey()
                        {
                            Comparison = comparison,
                            Left = new Protobuf.Expression.Types.FieldReference()
                            {
                                DirectReference = SerializerExpressionVisitor.SerializeSegment(structReferenceSegmentLeft)
                            },
                            Right = new Protobuf.Expression.Types.FieldReference()
                            {
                                DirectReference = SerializerExpressionVisitor.SerializeSegment(structReferenceSegmentRight)
                            }
                        });
                    }
                    else
                    {
                        throw new NotImplementedException("Only direct field reference is implemented");
                    }
                }

                if (mergeJoinRelation.PostJoinFilter != null)
                {
                    rel.PostJoinFilter = exprVisitor.Visit(mergeJoinRelation.PostJoinFilter, state);
                }

                switch (mergeJoinRelation.Type)
                {
                    case JoinType.Inner:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.Inner;
                        break;
                    case JoinType.Unspecified:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.Unspecified;
                        break;
                    case JoinType.Left:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.Left;
                        break;
                    case JoinType.Outer:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.Outer;
                        break;
                    case JoinType.Right:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.Right;
                        break;
                    case JoinType.LeftMark:
                        rel.Type = Protobuf.MergeJoinRel.Types.JoinType.LeftMark;
                        break;
                }

                if (mergeJoinRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(mergeJoinRelation.Emit);
                }

                if (mergeJoinRelation.MultiJoinGroup != null)
                {
                    // Nothing is written for a join that is not marked
                    rel.AdvancedExtension = new Protobuf.AdvancedExtension()
                    {
                        Optimization = Google.Protobuf.WellKnownTypes.Any.Pack(new CustomProtobuf.MultiJoinHint() { Group = mergeJoinRelation.MultiJoinGroup.Value })
                    };
                }

                rel.Left = Visit(mergeJoinRelation.Left, state);
                rel.Right = Visit(mergeJoinRelation.Right, state);

                return new Rel()
                {
                    MergeJoin = rel
                };
            }

            public override Rel VisitNormalizationRelation(NormalizationRelation normalizationRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var customRel = new CustomProtobuf.NormalizationRelation();

                var exprVisitor = new SerializerExpressionVisitor();

                if (normalizationRelation.Filter != null)
                {
                    customRel.Filter = exprVisitor.Visit(normalizationRelation.Filter, state);
                }
                foreach (var k in normalizationRelation.KeyIndex)
                {
                    customRel.KeyIndex.Add(k);
                }
                if (normalizationRelation.RowStore != null)
                {
                    customRel.RowStore = SerializeRowStore(normalizationRelation.RowStore);
                }
                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(customRel);

                if (normalizationRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(normalizationRelation.Emit);
                }

                rel.Input = Visit(normalizationRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            public override Rel VisitReferenceRelation(ReferenceRelation referenceRelation, SerializerVisitorState state)
            {
                if (referenceRelation.EmitSet || (state.IncludeHints && referenceRelation.Hint.HasHints))
                {
                    // The plain reference has no common part to carry them
                    return new Rel()
                    {
                        ExtensionLeaf = new Protobuf.ExtensionLeafRel()
                        {
                            Detail = Google.Protobuf.WellKnownTypes.Any.Pack(new CustomProtobuf.ReferenceRelation()
                            {
                                RelationId = referenceRelation.RelationId
                            })
                        }
                    };
                }
                var refRel = new ReferenceRel()
                {
                    SubtreeOrdinal = referenceRelation.RelationId
                };

                return new Rel()
                {
                    Reference = refRel
                };
            }

            private static CustomProtobuf.RowStoreDefinition SerializeRowStore(RowStoreDefinition rowStore)
            {
                var definition = new CustomProtobuf.RowStoreDefinition()
                {
                    Name = rowStore.Name
                };
                definition.StoredColumns.AddRange(rowStore.StoredColumns);
                return definition;
            }

            public override Rel VisitFetchRequiredColumnsRelation(FetchRequiredColumnsRelation fetchRequiredColumnsRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var fetchRel = new CustomProtobuf.FetchRequiredColumnsRelation();
                foreach (var fetch in fetchRequiredColumnsRelation.Fetches)
                {
                    var fetchMessage = new CustomProtobuf.FetchRequiredColumnsRelation.Types.Fetch()
                    {
                        ReferenceColumn = fetch.ReferenceColumn,
                        StoreName = fetch.StoreName
                    };
                    fetchMessage.Columns.AddRange(fetch.Columns);
                    fetchRel.Fetches.Add(fetchMessage);
                }
                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(fetchRel);

                if (fetchRequiredColumnsRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(fetchRequiredColumnsRelation.Emit);
                }
                rel.Input = Visit(fetchRequiredColumnsRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            public override Rel VisitStoreDataColumnsRelation(StoreDataColumnsRelation storeDataColumnsRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var storeRel = new CustomProtobuf.StoreDataColumnsRelation();
                if (storeDataColumnsRelation.RowStore != null)
                {
                    storeRel.RowStore = SerializeRowStore(storeDataColumnsRelation.RowStore);
                }
                else if (storeDataColumnsRelation.EmitSet)
                {
                    // Only a place for a store has an emit
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(storeDataColumnsRelation.Emit);
                }
                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(storeRel);
                rel.Input = Visit(storeDataColumnsRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            public override Rel VisitBufferRelation(BufferRelation bufferRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var bufRel = new CustomProtobuf.BufferRelation();
                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(bufRel);

                if (bufferRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(bufferRelation.Emit);
                }
                rel.Input = Visit(bufferRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            public override Rel VisitCheckRelation(CheckRelation checkRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var checkRel = new CustomProtobuf.CheckRelation();
                var exprVisitor = new SerializerExpressionVisitor();

                foreach (var check in checkRelation.Checks)
                {
                    var protoCheck = new CustomProtobuf.CheckRelation.Types.Check()
                    {
                        Condition = exprVisitor.Visit(check.Condition, state),
                        Message = check.Message
                    };
                    foreach (var tag in check.Tags)
                    {
                        protoCheck.Tags.Add(new CustomProtobuf.CheckRelation.Types.Tag()
                        {
                            Key = tag.Key,
                            Value = exprVisitor.Visit(tag.Value, state)
                        });
                    }
                    foreach (var guard in check.Guards)
                    {
                        protoCheck.Guards.Add(new CustomProtobuf.CheckRelation.Types.Guard()
                        {
                            Expression = exprVisitor.Visit(guard.Expression, state),
                            Kind = GetCheckGuardKind(guard.Kind)
                        });
                    }
                    checkRel.Checks.Add(protoCheck);
                }

                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(checkRel);

                if (checkRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(checkRelation.Emit);
                }
                rel.Input = Visit(checkRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            private static CustomProtobuf.CheckRelation.Types.Guard.Types.Kind GetCheckGuardKind(CheckGuardKind kind)
            {
                switch (kind)
                {
                    case CheckGuardKind.IsTrue:
                        return CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsTrue;
                    case CheckGuardKind.IsNotTrue:
                        return CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsNotTrue;
                    case CheckGuardKind.IsNull:
                        return CustomProtobuf.CheckRelation.Types.Guard.Types.Kind.IsNull;
                    default:
                        throw new NotSupportedException($"Check guard kind {kind} is not supported.");
                }
            }

            public override Rel VisitSetRelation(SetRelation setRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.SetRel();
                // Both enums use the numbers of the Substrait specification
                rel.Op = (Protobuf.SetRel.Types.SetOp)(int)setRelation.Operation;

                if (setRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(setRelation.Emit);
                }

                foreach (var input in setRelation.Inputs)
                {
                    rel.Inputs.Add(Visit(input, state));
                }

                return new Rel()
                {
                    Set = rel
                };
            }

            public override Rel VisitVirtualTableReadRelation(VirtualTableReadRelation virtualTableReadRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ReadRel();
                rel.VirtualTable = new ReadRel.Types.VirtualTable();

                var exprVisitor = new SerializerExpressionVisitor();
                foreach (var val in virtualTableReadRelation.Values.Expressions)
                {
                    var expr = exprVisitor.Visit(val, state);
                    if (expr?.Nested?.Struct != null)
                    {
                        rel.VirtualTable.Expressions.Add(expr.Nested.Struct);
                    }
                }
                rel.BaseSchema = SerializeNamedStruct(virtualTableReadRelation.BaseSchema, state);
                if (virtualTableReadRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(virtualTableReadRelation.Emit);
                }
                return new Rel()
                {
                    Read = rel
                };
            }

            public override Protobuf.Rel VisitWriteRelation(WriteRelation writeRelation, SerializerVisitorState state)
            {
                var writeRel = new Protobuf.WriteRel();

                if (writeRelation.TableSchema != null)
                {
                    writeRel.TableSchema = SerializeNamedStruct(writeRelation.TableSchema, state);
                }
                if (writeRelation.NamedObject != null)
                {
                    writeRel.NamedTable = new Protobuf.NamedObjectWrite();
                    writeRel.NamedTable.Names.AddRange(writeRelation.NamedObject.Names);
                }
                writeRel.CreateMode = WriteRel.Types.CreateMode.Unspecified;

                if (writeRelation.Overwrite)
                {
                    writeRel.CreateMode = WriteRel.Types.CreateMode.ReplaceIfExists;
                }

                if (writeRelation.PrimaryKeyNames != null)
                {
                    var primaryKeys = new CustomProtobuf.WriteRelationPrimaryKeys();
                    primaryKeys.Names.AddRange(writeRelation.PrimaryKeyNames);
                    writeRel.AdvancedExtension = new Protobuf.AdvancedExtension()
                    {
                        Enhancement = Google.Protobuf.WellKnownTypes.Any.Pack(primaryKeys)
                    };
                }

                writeRel.Input = Visit(writeRelation.Input, state);

                return new Protobuf.Rel()
                {
                    Write = writeRel
                };
            }

            public override Rel VisitExchangeRelation(ExchangeRelation exchangeRelation, SerializerVisitorState state)
            {
                var output = new ExchangeRel()
                {
                    PartitionCount = exchangeRelation.PartitionCount.HasValue ? exchangeRelation.PartitionCount.Value : 0,
                };
                if (exchangeRelation.ExchangeKind.Type == ExchangeKindType.Scatter)
                {
                    output.ScatterByFields = new ExchangeRel.Types.ScatterFields();

                    if (exchangeRelation.ExchangeKind is ScatterExchangeKind scatterExchangeKind)
                    {
                        var exprVisitor = new SerializerExpressionVisitor();
                        foreach (var field in scatterExchangeKind.Fields)
                        {
                            var fieldExpr = exprVisitor.Visit(field, state);

                            if (fieldExpr == null)
                            {
                                throw new InvalidOperationException("Scatter field could not be serialized");
                            }

                            output.ScatterByFields.Fields.Add(fieldExpr.Selection);
                        }
                    }
                }
                else if (exchangeRelation.ExchangeKind.Type == ExchangeKindType.Broadcast)
                {
                    output.Broadcast = new ExchangeRel.Types.Broadcast();
                }
                else
                {
                    throw new NotImplementedException("Unsupported exchange kind type");
                }

                output.Input = Visit(exchangeRelation.Input, state);

                foreach(var target in exchangeRelation.Targets)
                {
                    var protoTarget = new ExchangeRel.Types.ExchangeTarget();
                    foreach(var partitionId in target.PartitionIds)
                    {
                        protoTarget.PartitionId.Add(partitionId);
                    }
                    switch (target)
                    {
                        case StandardOutputExchangeTarget:
                            protoTarget.Uri = "standard_output";
                            break;
                        case SubstreamExchangeTarget substreamTarget:
                            protoTarget.Extended = Google.Protobuf.WellKnownTypes.Any.Pack(new CustomProtobuf.SubstreamExchangeTarget()
                            {
                                SubstreamName = substreamTarget.SubstreamName,
                                ExchangeTargetId = substreamTarget.ExchangeTargetId
                            });
                            break;
                        case PullBucketExchangeTarget pullBucketTarget:
                            protoTarget.Extended = Google.Protobuf.WellKnownTypes.Any.Pack(new CustomProtobuf.PullBucketExchangeTarget()
                            {
                                ExchangeTargetId = pullBucketTarget.ExchangeTargetId
                            });
                            break;
                        default:
                            throw new NotImplementedException($"Exchange target type '{target.Type}' is not supported by serialization");
                    }
                    output.Targets.Add(protoTarget);
                }
                
                if (exchangeRelation.EmitSet)
                {
                    output.Common = new Protobuf.RelCommon();
                    output.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    output.Common.Emit.OutputMapping.AddRange(exchangeRelation.Emit);
                }

                return new Rel()
                {
                    Exchange = output
                };
            }

            public override Rel VisitStandardOutputExchangeReferenceRelation(StandardOutputExchangeReferenceRelation standardOutputExchangeReferenceRelation, SerializerVisitorState state)
            {

                FlowtideDotNet.Substrait.CustomProtobuf.StandardOutputTargetReferenceRelation target = new FlowtideDotNet.Substrait.CustomProtobuf.StandardOutputTargetReferenceRelation();
                target.RelationId = standardOutputExchangeReferenceRelation.RelationId;
                target.TargetId = standardOutputExchangeReferenceRelation.TargetId;
                

                var rel = new Protobuf.ExtensionLeafRel()
                {
                    Detail = Google.Protobuf.WellKnownTypes.Any.Pack(target)
                };


                return new Rel()
                {
                    ExtensionLeaf = rel
                };
            }

            public override Rel VisitSubstreamExchangeReferenceRelation(SubstreamExchangeReferenceRelation substreamExchangeReferenceRelation, SerializerVisitorState state)
            {
                var reference = new CustomProtobuf.SubstreamExchangeReferenceRelation()
                {
                    SubstreamName = substreamExchangeReferenceRelation.SubStreamName,
                    ExchangeTargetId = substreamExchangeReferenceRelation.ExchangeTargetId,
                    OutputLength = substreamExchangeReferenceRelation.ReferenceOutputLength
                };

                var rel = new Protobuf.ExtensionLeafRel()
                {
                    Detail = Google.Protobuf.WellKnownTypes.Any.Pack(reference)
                };

                if (substreamExchangeReferenceRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(substreamExchangeReferenceRelation.Emit);
                }

                return new Rel()
                {
                    ExtensionLeaf = rel
                };
            }

            public override Rel VisitPullExchangeReferenceRelation(PullExchangeReferenceRelation pullExchangeReferenceRelation, SerializerVisitorState state)
            {
                var reference = new CustomProtobuf.PullExchangeReferenceRelation()
                {
                    SubstreamName = pullExchangeReferenceRelation.SubStreamName,
                    ExchangeTargetId = pullExchangeReferenceRelation.ExchangeTargetId,
                    OutputLength = pullExchangeReferenceRelation.ReferenceOutputLength
                };

                var rel = new Protobuf.ExtensionLeafRel()
                {
                    Detail = Google.Protobuf.WellKnownTypes.Any.Pack(reference)
                };

                if (pullExchangeReferenceRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(pullExchangeReferenceRelation.Emit);
                }

                return new Rel()
                {
                    ExtensionLeaf = rel
                };
            }

            private Protobuf.SortField.Types.SortDirection GetSortDirection(SortDirection sortDirection)
            {
                switch (sortDirection)
                {
                    case SortDirection.SortDirectionUnspecified:
                        return Protobuf.SortField.Types.SortDirection.Unspecified;
                    case SortDirection.SortDirectionAscNullsFirst:
                        return Protobuf.SortField.Types.SortDirection.AscNullsFirst;
                    case SortDirection.SortDirectionAscNullsLast:
                        return Protobuf.SortField.Types.SortDirection.AscNullsLast;
                    case SortDirection.SortDirectionDescNullsFirst:
                        return Protobuf.SortField.Types.SortDirection.DescNullsFirst;
                    case SortDirection.SortDirectionDescNullsLast:
                        return Protobuf.SortField.Types.SortDirection.DescNullsLast;
                    case SortDirection.SortDirectionClustered:
                        return Protobuf.SortField.Types.SortDirection.Clustered;
                    default:
                        throw new NotImplementedException();
                }
            }

            private Protobuf.SortField GetSortField(Expressions.SortField sortField, SerializerVisitorState state)
            {
                var exprVisitor = new SerializerExpressionVisitor();
                return new Protobuf.SortField()
                {
                    Direction = GetSortDirection(sortField.SortDirection),
                    Expr = exprVisitor.Visit(sortField.Expression, state)
                };
            }

            public override Rel VisitTopNRelation(TopNRelation topNRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();
                var topRel = new CustomProtobuf.TopNRelation();
                topRel.Offset = topNRelation.Offset;
                topRel.Count = topNRelation.Count;

                foreach (var sortField in topNRelation.Sorts)
                {
                    topRel.Sorts.Add(GetSortField(sortField, state));
                }

                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(topRel);

                if (topNRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(topNRelation.Emit);
                }
                rel.Input = Visit(topNRelation.Input, state);

                return new Protobuf.Rel()
                {
                    ExtensionSingle = rel
                };
            }

            

            private static Protobuf.NamedStruct SerializeNamedStruct(Type.NamedStruct namedStruct, SerializerVisitorState state)
            {
                var protoNamedStruct = new Protobuf.NamedStruct();
                List<string> names = new List<string>();
                List<Protobuf.Type> types = new List<Protobuf.Type>();
                if (namedStruct.Struct != null)
                {
                    for (int i = 0; i < namedStruct.Names.Count; i++)
                    {
                        var name = namedStruct.Names[i];
                        names.Add(name);
                        types.Add(state.GetType(namedStruct.Struct.Types[i], names));
                    }
                    protoNamedStruct.Struct = new Protobuf.Type.Types.Struct();
                    protoNamedStruct.Struct.Types_.AddRange(types);
                }
                else
                {
                    names.AddRange(namedStruct.Names);
                }
                protoNamedStruct.Names.AddRange(names); 
                return protoNamedStruct;
            }

            private static Protobuf.Type.Types.Struct SerializeStruct(Type.Struct structType, SerializerVisitorState state)
            {
                var protoStruct = new Protobuf.Type.Types.Struct();
                foreach (var t in structType.Types)
                {
                    protoStruct.Types_.Add(state.GetType(t));
                }
                return protoStruct;
            }

            private static CustomProtobuf.TableFunction CreateTableFunctionProtoDefintion(TableFunction tableFunction, SerializerVisitorState state)
            {
                var protoDef = new CustomProtobuf.TableFunction();

                // Serialize the table function
                protoDef.FunctionReference = state.GetFunctionExtensionAnchor(tableFunction.ExtensionUrn, tableFunction.ExtensionName);

                // Serialize the table schema if it exists
                if (tableFunction.TableSchema != null)
                {
                    protoDef.TableSchema = SerializeNamedStruct(tableFunction.TableSchema, state);
                }

                // Serialize function arguments
                if (tableFunction.Arguments != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    foreach (var arg in tableFunction.Arguments)
                    {
                        protoDef.Arguments.Add(new Protobuf.FunctionArgument()
                        {
                            Value = exprVisitor.Visit(arg, state)
                        });
                    }
                }

                return protoDef;
            }

            private static CustomProtobuf.TableFunctionRelation CreateTableFunctionRelationProtoDefintion(TableFunctionRelation tableFunctionRelation, SerializerVisitorState state)
            {
                var protoDef = new CustomProtobuf.TableFunctionRelation
                {
                    // Serialize the table function
                    TableFunction = CreateTableFunctionProtoDefintion(tableFunctionRelation.TableFunction, state)
                };

                // Set join type
                switch (tableFunctionRelation.Type)
                {
                    case JoinType.Left:
                        protoDef.Type = CustomProtobuf.TableFunctionRelation.Types.JoinType.Left;
                        break;
                    case JoinType.Inner:
                        protoDef.Type = CustomProtobuf.TableFunctionRelation.Types.JoinType.Inner;
                        break;
                    default:
                        protoDef.Type = CustomProtobuf.TableFunctionRelation.Types.JoinType.Unspecified;
                        break;
                }

                if (tableFunctionRelation.JoinCondition != null)
                {
                    var exprVisitor = new SerializerExpressionVisitor();
                    protoDef.JoinCondition = exprVisitor.Visit(tableFunctionRelation.JoinCondition, state);
                }
                return protoDef;
            }

            public override Rel VisitTableFunctionRelation(TableFunctionRelation tableFunctionRelation, SerializerVisitorState state)
            {
                var protoDef = CreateTableFunctionRelationProtoDefintion(tableFunctionRelation, state);

                // Check if it has an input, then we will use extension single rel, otherwise leaf.
                if (tableFunctionRelation.Input != null)
                {
                    var rel = new Protobuf.ExtensionSingleRel();
                    rel.Input = Visit(tableFunctionRelation.Input, state);
                    rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(protoDef);

                    // Emit info
                    if (tableFunctionRelation.EmitSet)
                    {
                        rel.Common = new Protobuf.RelCommon();
                        rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                        rel.Common.Emit.OutputMapping.AddRange(tableFunctionRelation.Emit);
                    }

                    return new Rel()
                    {
                        ExtensionSingle = rel
                    };
                }
                else
                {
                    var rel = new Protobuf.ExtensionLeafRel();
                    rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(protoDef);
                    // Emit info
                    if (tableFunctionRelation.EmitSet)
                    {
                        rel.Common = new Protobuf.RelCommon();
                        rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                        rel.Common.Emit.OutputMapping.AddRange(tableFunctionRelation.Emit);
                    }

                    return new Rel()
                    {
                        ExtensionLeaf = rel
                    };
                }
            }

            public override Rel VisitSubStreamRootRelation(SubStreamRootRelation subStreamRootRelation, SerializerVisitorState state)
            {
                var rel = new Protobuf.ExtensionSingleRel();

                var subStreamRel = new CustomProtobuf.SubStreamRootRelation();
                subStreamRel.SubstreamName = subStreamRootRelation.Name;

                rel.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(subStreamRel);
                if (subStreamRootRelation.EmitSet)
                {
                    rel.Common = new Protobuf.RelCommon();
                    rel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    rel.Common.Emit.OutputMapping.AddRange(subStreamRootRelation.Emit);
                }

                rel.Input = Visit(subStreamRootRelation.Input, state);

                return new Rel()
                {
                    ExtensionSingle = rel
                };
            }

            public override Rel VisitFetchRelation(FetchRelation fetchRelation, SerializerVisitorState state)
            {
                var fetchRel = new Protobuf.FetchRel();

                fetchRel.OffsetExpr = new Protobuf.Expression()
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        I64 = fetchRelation.Offset
                    }
                };
                fetchRel.CountExpr = new Protobuf.Expression()
                {
                    Literal = new Protobuf.Expression.Types.Literal()
                    {
                        I64 = fetchRelation.Count
                    }
                };
                if (fetchRelation.EmitSet)
                {
                    fetchRel.Common = new Protobuf.RelCommon();
                    fetchRel.Common.Emit = new Protobuf.RelCommon.Types.Emit();
                    fetchRel.Common.Emit.OutputMapping.AddRange(fetchRelation.Emit);
                }

                fetchRel.Input = Visit(fetchRelation.Input, state);
                return new Rel()
                {
                    Fetch = fetchRel
                };
            }
        }

        /// <summary>
        /// The plan hash is taken without hints.
        /// </summary>
        public static Protobuf.Plan Serialize(Plan plan, bool includeHints = true)
        {
            var rootPlan = new Protobuf.Plan();

            var state = new SerializerVisitorState(rootPlan, includeHints);
            var visitor = new SerializerVisitor();
            foreach (var relation in plan.Relations)
            {
                if (relation is RootRelation rootRelation)
                {
                    rootPlan.Relations.Add(new Protobuf.PlanRel()
                    {
                        Root = SerializeRoot(rootRelation, visitor, state)
                    });
                    continue;
                }
                rootPlan.Relations.Add(new Protobuf.PlanRel()
                {
                    Rel = visitor.Visit(relation, state)
                });
            }
            return rootPlan;
        }

        private static Protobuf.RelRoot SerializeRoot(RootRelation rootRelation, SerializerVisitor visitor, SerializerVisitorState state)
        {
            if (rootRelation.EmitSet)
            {
                // The root message has no place for an emit
                throw new NotSupportedException("A root relation with an emit cannot be serialized.");
            }
            var root = new Protobuf.RelRoot()
            {
                Input = visitor.Visit(rootRelation.Input, state)
            };
            root.Names.AddRange(rootRelation.Names);
            return root;
        }

        public static string SerializeToJson(Plan plan, bool includeHints = true)
        {
            var protoPlan = Serialize(plan, includeHints);
            var settings = new Google.Protobuf.JsonFormatter.Settings(true, CustomProtoTypeRegistry.Instance)
                .WithIndentation();
            var formatter = new Google.Protobuf.JsonFormatter(settings);
            return formatter.Format(protoPlan);
        }
    }
}
