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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.ColumnStore.Utils;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Pooled synchronous K-way loser-tree merger over sorted temp FileCache buffer pages and/or
    /// zero-copy in-memory batch slices (<see cref="BEpsilonMemSlice"/>).
    /// Uses direct-pointer Int64 Key0 comparisons, vectorized <see cref="Column.AppendGatheredFromBatches"/>,
    /// full weight folding / tombstone preservation, and optional key-order chunk alignment.
    /// </summary>
    internal sealed class BEpsilonPageMerger : IDisposable, IAsyncDisposable
    {
        private struct PageCursor
        {
            public EventBatchData Batch;
            public int BatchSlot;
            public MultiJoinWeightContainer? DiskWeights;
            public PrimitiveList<int>? PermIdx;
            public PrimitiveList<int>? PermWeights;
            public int Pos;
            public int EndPos;
            public int RowIndex;
            public bool Exhausted;
            public int LastPickChunkEpoch;
            public bool Key0IsInt64;
            public long Key0Int64;
            public nint Key0IntPtr;
            public nint Key0OffsetsPtr;
            public byte Key0IntWidth;
            public DataValueContainer Key0;
            public bool Key1IsInt64;
            public long Key1Int64;
            public nint Key1IntPtr;
            public nint Key1OffsetsPtr;
            public byte Key1IntWidth;
        }

        private const int MaxRetiredStreamingPages = 8;

        internal sealed class StructFieldLayout
        {
            public readonly StructHeader Header;
            public readonly int[] ChildWidths;
            public readonly ArrowTypeId[] ChildTypes;
            public readonly StructFieldLayout?[]? ChildStructs;
            public readonly int FixedSum;
            public readonly int ValiditySum;
            public readonly bool HasVarChild;

            private StructFieldLayout(
                StructHeader header,
                int[] childWidths,
                ArrowTypeId[] childTypes,
                StructFieldLayout?[]? childStructs,
                int fixedSum,
                int validitySum,
                bool hasVarChild)
            {
                Header = header;
                ChildWidths = childWidths;
                ChildTypes = childTypes;
                ChildStructs = childStructs;
                FixedSum = fixedSum;
                ValiditySum = validitySum;
                HasVarChild = hasVarChild;
            }

            public static StructFieldLayout Build(StructHeader header, Column[] children, int rootValidity)
            {
                int count = children.Length;
                var childWidths = new int[count];
                var childTypes = new ArrowTypeId[count];
                StructFieldLayout?[]? childStructs = null;
                int fixedSum = 0;
                int validitySum = rootValidity;
                bool hasVarChild = false;
                for (int i = 0; i < count; i++)
                {
                    var child = children[i];
                    if (child.TryGetFixedRowByteSize(out int fixedBytes, out int childValidity))
                    {
                        validitySum += childValidity;
                        childWidths[i] = fixedBytes;
                        childTypes[i] = child.Type;
                        fixedSum += fixedBytes;
                    }
                    else if (child.TryGetStructInfo(out var nestedHeader, out var nestedChildren, out int nestedValidity))
                    {
                        var nested = Build(nestedHeader, nestedChildren, nestedValidity);
                        childWidths[i] = nested.FixedSum;
                        childTypes[i] = ArrowTypeId.Struct;
                        (childStructs ??= new StructFieldLayout?[count])[i] = nested;
                        fixedSum += nested.FixedSum;
                        validitySum += nested.ValiditySum;
                        if (nested.HasVarChild)
                        {
                            hasVarChild = true;
                        }
                    }
                    else if (child.TryGetUnionInfo(out var unionMembers, out int unionValidity))
                    {
                        ComputeUnionLayout(unionMembers, out int unionFixedWidth, out bool unionHasVar);
                        childWidths[i] = unionFixedWidth;
                        childTypes[i] = ArrowTypeId.Union;
                        fixedSum += unionFixedWidth;
                        validitySum += unionValidity;
                        if (unionHasVar)
                        {
                            hasVarChild = true;
                        }
                    }
                    else
                    {
                        childWidths[i] = sizeof(int);
                        childTypes[i] = child.Type;
                        fixedSum += sizeof(int);
                        hasVarChild = true;
                    }
                }
                return new StructFieldLayout(header, childWidths, childTypes, childStructs, fixedSum, validitySum, hasVarChild);
            }
        }

        private static void ComputeUnionLayout(List<IDataColumn> valueColumns, out int unionFixedWidth, out bool hasVarMember)
        {
            int maxMemberFixed = 0;
            hasVarMember = false;
            for (int i = 0; i < valueColumns.Count; i++)
            {
                var member = valueColumns[i];
                if (Column.TryGetDataColumnFixedRowByteSize(member, out int fixedBytes))
                {
                    if (fixedBytes > maxMemberFixed)
                    {
                        maxMemberFixed = fixedBytes;
                    }
                }
                else if (member is StructColumn sc)
                {
                    var sl = StructFieldLayout.Build(sc._header, sc._columns, 0);
                    if (sl.FixedSum > maxMemberFixed)
                    {
                        maxMemberFixed = sl.FixedSum;
                    }
                    if (sl.HasVarChild)
                    {
                        hasVarMember = true;
                    }
                }
                else
                {
                    if (sizeof(int) > maxMemberFixed)
                    {
                        maxMemberFixed = sizeof(int);
                    }
                    hasVarMember = true;
                }
            }
            unionFixedWidth = PageByteTracker.UnionOverheadBytes + maxMemberFixed;
        }

        private static void DescribeChildColumn(
            Column child,
            out int width,
            out ArrowTypeId type,
            out StructFieldLayout? structLayout,
            out bool hasVar)
        {
            if (child.TryGetFixedRowByteSize(out int fixedBytes, out _))
            {
                width = fixedBytes;
                type = child.Type;
                structLayout = null;
                hasVar = false;
                return;
            }
            if (child.TryGetStructInfo(out var header, out var children, out _))
            {
                var sl = StructFieldLayout.Build(header, children, 0);
                width = sl.FixedSum;
                type = ArrowTypeId.Struct;
                structLayout = sl;
                hasVar = sl.HasVarChild;
                return;
            }
            if (child.TryGetUnionInfo(out var unionMembers, out _))
            {
                ComputeUnionLayout(unionMembers, out width, out hasVar);
                type = ArrowTypeId.Union;
                structLayout = null;
                return;
            }
            width = sizeof(int);
            type = child.Type;
            structLayout = null;
            hasVar = true;
        }

        internal sealed class CollectionColLayout
        {
            public readonly int ColIndex;
            public readonly IColumn SourceCol;
            public readonly ListColumn? ListCol;
            public readonly MapColumn? MapCol;
            public readonly int Child0Width;
            public readonly ArrowTypeId Child0Type;
            public readonly StructFieldLayout? Child0Struct;
            public readonly int Child1Width;
            public readonly ArrowTypeId Child1Type;
            public readonly StructFieldLayout? Child1Struct;
            public readonly int SourceElemFixedSum;
            public readonly bool HasVarChild;

            public CollectionColLayout(int colIndex, IColumn sourceCol, ListColumn listCol)
            {
                ColIndex = colIndex;
                SourceCol = sourceCol;
                ListCol = listCol;
                DescribeChildColumn(listCol.InternalColumn, out Child0Width, out Child0Type, out Child0Struct, out HasVarChild);
                Child1Width = 0;
                Child1Type = ArrowTypeId.Null;
                Child1Struct = null;
                SourceElemFixedSum = Child0Width;
            }

            public CollectionColLayout(int colIndex, IColumn sourceCol, MapColumn mapCol)
            {
                ColIndex = colIndex;
                SourceCol = sourceCol;
                MapCol = mapCol;
                DescribeChildColumn(mapCol.KeyColumn, out Child0Width, out Child0Type, out Child0Struct, out bool keyVar);
                DescribeChildColumn(mapCol.ValueColumn, out Child1Width, out Child1Type, out Child1Struct, out bool valVar);
                HasVarChild = keyVar || valVar;
                SourceElemFixedSum = Child0Width + Child1Width;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public int GetRowElementCount(int row)
            {
                int innerRow = row;
                IColumn cur = SourceCol;
                while (cur is ColumnWithOffset view)
                {
                    innerRow = view.Offsets[innerRow];
                    if (innerRow == ColumnWithOffset.NullValueIndex)
                    {
                        return 0;
                    }
                    cur = view.InnerColumn;
                }
                return ListCol != null ? ListCol.GetElementCount(innerRow) : MapCol!.GetElementCount(innerRow);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void GetRowElementCountAndVarBytes(int row, out int elemCount, out long varBytes)
            {
                elemCount = GetRowElementCount(row);
                if (!HasVarChild || elemCount == 0)
                {
                    varBytes = 0;
                    return;
                }
                int totalRowBytes = SourceCol.GetByteSize(row, row);
                long fixedPart = sizeof(int) + (long)elemCount * SourceElemFixedSum;
                varBytes = totalRowBytes > fixedPart ? totalRowBytes - fixedPart : 0;
            }
        }

        private struct CollectionMergeState
        {
            public long TotalElemCount;
            public int Child0Width;
            public ArrowTypeId Child0Type;
            public StructMergeState Child0Struct;
            public int Child1Width;
            public ArrowTypeId Child1Type;
            public StructMergeState Child1Struct;

            public readonly int MergedElemFixedSum => Child0Width + Child1Width;

            public void Reset()
            {
                TotalElemCount = 0;
                Child0Width = 0;
                Child0Type = ArrowTypeId.Null;
                Child0Struct.Reset();
                Child1Width = 0;
                Child1Type = ArrowTypeId.Null;
                Child1Struct.Reset();
            }
        }

        private struct StructMergeState
        {
            public StructHeader? Header;
            public int[]? ChildWidths;
            public ArrowTypeId[]? ChildTypes;
            public StructMergeState[]? ChildStructs;
            public int ChildCount;

            public void Reset()
            {
                Header = null;
                if (ChildStructs != null)
                {
                    for (int i = 0; i < ChildStructs.Length; i++)
                    {
                        ChildStructs[i].Reset();
                    }
                }
                ChildCount = 0;
            }

            public void CopyFrom(StructFieldLayout layout)
            {
                int count = layout.ChildWidths.Length;
                if (ChildWidths == null || ChildWidths.Length < count)
                {
                    ChildWidths = new int[count];
                    ChildTypes = new ArrowTypeId[count];
                }
                Array.Copy(layout.ChildWidths, ChildWidths, count);
                Array.Copy(layout.ChildTypes, ChildTypes!, count);
                if (layout.ChildStructs != null)
                {
                    if (ChildStructs == null || ChildStructs.Length < count)
                    {
                        ChildStructs = new StructMergeState[count];
                    }
                    for (int i = 0; i < count; i++)
                    {
                        var nested = i < layout.ChildStructs.Length ? layout.ChildStructs[i] : null;
                        if (nested != null)
                        {
                            ChildStructs[i].CopyFrom(nested);
                        }
                        else
                        {
                            ChildStructs[i].Reset();
                        }
                    }
                    for (int i = count; i < ChildStructs.Length; i++)
                    {
                        ChildStructs[i].Reset();
                    }
                }
                else if (ChildStructs != null)
                {
                    for (int i = 0; i < ChildStructs.Length; i++)
                    {
                        ChildStructs[i].Reset();
                    }
                    if (ChildStructs.Length < count)
                    {
                        ChildStructs = null;
                    }
                }
                Header = layout.Header;
                ChildCount = count;
            }
        }

        internal readonly struct BatchRowSizer
        {
            public readonly long BaseRowBytes;
            public readonly int[]? FixedColWidths;
            public readonly ArrowTypeId[]? ColTypes;
            public readonly StructFieldLayout?[]? StructLayouts;
            public readonly CollectionColLayout[]? CollectionCols;
            public readonly nint[]? FastOffsetPtrs;
            public readonly (IColumn Col, int SubtractFixed)[]? VarCols;

            public BatchRowSizer(
                long baseRowBytes,
                int[]? fixedColWidths,
                ArrowTypeId[]? colTypes,
                StructFieldLayout?[]? structLayouts,
                CollectionColLayout[]? collectionCols,
                nint[]? fastOffsetPtrs,
                (IColumn Col, int SubtractFixed)[]? varCols)
            {
                BaseRowBytes = baseRowBytes;
                FixedColWidths = fixedColWidths;
                ColTypes = colTypes;
                StructLayouts = structLayouts;
                CollectionCols = collectionCols;
                FastOffsetPtrs = fastOffsetPtrs;
                VarCols = varCols;
            }

            public static BatchRowSizer Create(EventBatchData batch, int columnCount)
            {
                var cols = batch.GetColumns_Unsafe();
                int colCount = Math.Min(columnCount, cols.Length);
                long baseRowBytes = sizeof(int);
                int[]? fixedColWidths = null;
                ArrowTypeId[]? colTypes = null;
                StructFieldLayout?[]? structLayouts = null;
                List<CollectionColLayout>? collectionCols = null;
                nint[]? fastOffsetBuf = null;
                int fastOffsetCount = 0;
                List<(IColumn Col, int SubtractFixed)>? varCols = null;
                for (int c = 0; c < colCount; c++)
                {
                    var col = cols[c];
                    IColumn target = col;
                    int extraNullBytes = 0;
                    while (target is ColumnWithOffset view)
                    {
                        if (view.HasNullOffsets_ReadOnly())
                        {
                            extraNullBytes = 1;
                        }
                        target = view.InnerColumn;
                    }
                    if (target is AlwaysNullColumn)
                    {
                        continue;
                    }
                    if (target is Column concrete)
                    {
                        if (concrete.TryGetFixedRowByteSize(out int fixedElemBytes, out int validityBytes))
                        {
                            baseRowBytes += validityBytes + extraNullBytes;
                            if (concrete.Type != ArrowTypeId.Null)
                            {
                                (fixedColWidths ??= new int[colCount])[c] = fixedElemBytes;
                                (colTypes ??= new ArrowTypeId[colCount])[c] = concrete.Type;
                            }
                            continue;
                        }
                        if (concrete.TryGetStructInfo(out var header, out var children, out int structValidity))
                        {
                            var layout = StructFieldLayout.Build(header, children, structValidity + extraNullBytes);
                            baseRowBytes += layout.ValiditySum;
                            (fixedColWidths ??= new int[colCount])[c] = layout.FixedSum;
                            (colTypes ??= new ArrowTypeId[colCount])[c] = ArrowTypeId.Struct;
                            (structLayouts ??= new StructFieldLayout?[colCount])[c] = layout;
                            if (layout.HasVarChild)
                            {
                                (varCols ??= new List<(IColumn, int)>(2)).Add((col, layout.FixedSum));
                            }
                            continue;
                        }
                        if (concrete.TryGetUnionInfo(out var unionMembers, out int unionValidity))
                        {
                            ComputeUnionLayout(unionMembers, out int unionFixedWidth, out bool unionHasVar);
                            baseRowBytes += unionValidity + extraNullBytes;
                            (fixedColWidths ??= new int[colCount])[c] = unionFixedWidth;
                            (colTypes ??= new ArrowTypeId[colCount])[c] = ArrowTypeId.Union;
                            if (unionHasVar)
                            {
                                (varCols ??= new List<(IColumn, int)>(2)).Add((col, unionFixedWidth));
                            }
                            continue;
                        }
                        if (concrete.TryGetListInfo(out var listCol, out int listValidity))
                        {
                            baseRowBytes += listValidity + extraNullBytes;
                            (fixedColWidths ??= new int[colCount])[c] = sizeof(int);
                            (colTypes ??= new ArrowTypeId[colCount])[c] = ArrowTypeId.List;
                            (collectionCols ??= new List<CollectionColLayout>(2)).Add(new CollectionColLayout(c, col, listCol));
                            continue;
                        }
                        if (concrete.TryGetMapInfo(out var mapCol, out int mapValidity))
                        {
                            baseRowBytes += mapValidity + extraNullBytes;
                            (fixedColWidths ??= new int[colCount])[c] = sizeof(int);
                            (colTypes ??= new ArrowTypeId[colCount])[c] = ArrowTypeId.Map;
                            (collectionCols ??= new List<CollectionColLayout>(2)).Add(new CollectionColLayout(c, col, mapCol));
                            continue;
                        }
                        // Variable-width offset-backed columns (String, Binary) materialize a 4-byte offset per row.
                        (fixedColWidths ??= new int[colCount])[c] = sizeof(int);
                        (colTypes ??= new ArrowTypeId[colCount])[c] = concrete.Type;
                        if (ReferenceEquals(col, concrete) && concrete.TryGetBinaryOffsetPointer(out nint binOffPtr))
                        {
                            (fastOffsetBuf ??= new nint[colCount - c])[fastOffsetCount++] = binOffPtr;
                        }
                        else
                        {
                            (varCols ??= new List<(IColumn, int)>(2)).Add((col, sizeof(int)));
                        }
                    }
                    else
                    {
                        var colType = target.Type;
                        if (colType != ArrowTypeId.Null)
                        {
                            (fixedColWidths ??= new int[colCount])[c] = sizeof(int);
                            (colTypes ??= new ArrowTypeId[colCount])[c] = colType;
                            (varCols ??= new List<(IColumn, int)>(2)).Add((col, sizeof(int)));
                        }
                    }
                }
                nint[]? fastOffsetPtrs = null;
                if (fastOffsetCount > 0)
                {
                    if (fastOffsetCount == fastOffsetBuf!.Length)
                    {
                        fastOffsetPtrs = fastOffsetBuf;
                    }
                    else
                    {
                        fastOffsetPtrs = new nint[fastOffsetCount];
                        Array.Copy(fastOffsetBuf, fastOffsetPtrs, fastOffsetCount);
                    }
                }
                return new BatchRowSizer(baseRowBytes, fixedColWidths, colTypes, structLayouts, collectionCols?.ToArray(), fastOffsetPtrs, varCols?.ToArray());
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public unsafe long GetVarColBytes(int row)
            {
                long bytes = 0;
                var fastPtrs = FastOffsetPtrs;
                if (fastPtrs != null)
                {
                    for (int i = 0; i < fastPtrs.Length; i++)
                    {
                        int* offs = (int*)fastPtrs[i];
                        int len = offs[row + 1] - offs[row];
                        if (len > 0)
                        {
                            bytes += len;
                        }
                    }
                }
                var varCols = VarCols;
                if (varCols != null)
                {
                    for (int i = 0; i < varCols.Length; i++)
                    {
                        int colBytes = varCols[i].Col.GetByteSize(row, row) - varCols[i].SubtractFixed;
                        if (colBytes > 0)
                        {
                            bytes += colBytes;
                        }
                    }
                }
                return bytes;
            }
        }

        private struct PageByteTracker
        {
            internal const int UnionOverheadBytes = sizeof(int) + 1;
            private readonly int[] _maxFixedWidths;
            private readonly ArrowTypeId[] _colTypes;
            private StructMergeState[]? _structStates;
            private CollectionMergeState[]? _collectionStates;
            private long _maxFixedSum;
            private long _collectionElemBytesSum;
            private long _baseRowSum;
            private long _varBytesSum;
            private ulong _seenBatchesMask0;
            private ulong _seenBatchesMask1;
            private ulong[]? _seenBatchesExtra;

            public PageByteTracker(
                int[] maxFixedWidths,
                ArrowTypeId[] colTypes,
                StructMergeState[]? structStates,
                CollectionMergeState[]? collectionStates,
                ulong[]? seenBatchesExtra = null)
            {
                Array.Clear(maxFixedWidths, 0, maxFixedWidths.Length);
                Array.Clear(colTypes, 0, colTypes.Length);
                if (structStates != null)
                {
                    for (int i = 0; i < structStates.Length; i++)
                    {
                        structStates[i].Reset();
                    }
                }
                if (collectionStates != null)
                {
                    for (int i = 0; i < collectionStates.Length; i++)
                    {
                        collectionStates[i].Reset();
                    }
                }
                if (seenBatchesExtra != null)
                {
                    Array.Clear(seenBatchesExtra, 0, seenBatchesExtra.Length);
                }
                _maxFixedWidths = maxFixedWidths;
                _colTypes = colTypes;
                _structStates = structStates;
                _collectionStates = collectionStates;
                _maxFixedSum = 0;
                _collectionElemBytesSum = 0;
                _baseRowSum = 0;
                _varBytesSum = 0;
                _seenBatchesMask0 = 0;
                _seenBatchesMask1 = 0;
                _seenBatchesExtra = seenBatchesExtra;
            }

            public StructMergeState[]? StructStates => _structStates;

            public CollectionMergeState[]? CollectionStates => _collectionStates;

            public ulong[]? SeenBatchesExtra => _seenBatchesExtra;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public readonly long ProjectedBytes(int count)
            {
                long raw = _baseRowSum + (long)count * _maxFixedSum + _collectionElemBytesSum + _varBytesSum;
                return Math.Max((long)count * 16L, raw);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private static int ComputeScalarMergeDelta(int curWidth, ArrowTypeId curType, int srcWidth, ArrowTypeId srcType, out int newWidth, out ArrowTypeId newType)
            {
                if (srcType == ArrowTypeId.Null)
                {
                    newWidth = curWidth;
                    newType = curType;
                    return 0;
                }
                if (curType == ArrowTypeId.Null)
                {
                    newWidth = srcWidth;
                    newType = srcType;
                    return newWidth - curWidth;
                }
                if (curType == srcType)
                {
                    newWidth = srcWidth > curWidth ? srcWidth : curWidth;
                    newType = curType;
                    return newWidth - curWidth;
                }
                if (curType == ArrowTypeId.Union)
                {
                    int memberWithOverhead = srcWidth + UnionOverheadBytes;
                    newWidth = memberWithOverhead > curWidth ? memberWithOverhead : curWidth;
                    newType = ArrowTypeId.Union;
                    return newWidth - curWidth;
                }
                if (srcType == ArrowTypeId.Union)
                {
                    int curWithOverhead = curWidth + UnionOverheadBytes;
                    newWidth = srcWidth > curWithOverhead ? srcWidth : curWithOverhead;
                    newType = ArrowTypeId.Union;
                    return newWidth - curWidth;
                }
                int maxElem = srcWidth > curWidth ? srcWidth : curWidth;
                newWidth = maxElem + UnionOverheadBytes;
                newType = ArrowTypeId.Union;
                return newWidth - curWidth;
            }

            private static int PreviewMergeColumn(
                int curWidth,
                ArrowTypeId curType,
                in StructMergeState curStruct,
                int srcWidth,
                ArrowTypeId srcType,
                StructFieldLayout? srcStruct,
                out bool changed)
            {
                if (srcType == ArrowTypeId.Null)
                {
                    changed = false;
                    return 0;
                }
                if (srcType == ArrowTypeId.Struct && srcStruct != null)
                {
                    if (curType == ArrowTypeId.Null)
                    {
                        changed = true;
                        return srcWidth - curWidth;
                    }
                    if (curType == ArrowTypeId.Struct &&
                        curStruct.Header.HasValue &&
                        curStruct.Header.Value.Equals(srcStruct.Header) &&
                        curStruct.ChildCount == srcStruct.ChildWidths.Length)
                    {
                        var curChildW = curStruct.ChildWidths!;
                        var curChildT = curStruct.ChildTypes!;
                        var curChildStructs = curStruct.ChildStructs;
                        var srcChildW = srcStruct.ChildWidths;
                        var srcChildT = srcStruct.ChildTypes;
                        var srcChildStructs = srcStruct.ChildStructs;
                        int childDelta = 0;
                        bool anyChanged = false;
                        StructMergeState emptyState = default;
                        for (int i = 0; i < srcChildW.Length; i++)
                        {
                            bool childChanged;
                            var srcNested = srcChildStructs != null && i < srcChildStructs.Length ? srcChildStructs[i] : null;
                            if (curChildStructs != null && i < curChildStructs.Length)
                            {
                                childDelta += PreviewMergeColumn(
                                    curChildW[i],
                                    curChildT[i],
                                    in curChildStructs[i],
                                    srcChildW[i],
                                    srcChildT[i],
                                    srcNested,
                                    out childChanged);
                            }
                            else
                            {
                                childDelta += PreviewMergeColumn(
                                    curChildW[i],
                                    curChildT[i],
                                    in emptyState,
                                    srcChildW[i],
                                    srcChildT[i],
                                    srcNested,
                                    out childChanged);
                            }
                            if (childChanged)
                            {
                                anyChanged = true;
                            }
                        }
                        changed = anyChanged;
                        return childDelta;
                    }
                    if (curType == ArrowTypeId.Union)
                    {
                        int memberWithOverhead = srcWidth + UnionOverheadBytes;
                        int newW = memberWithOverhead > curWidth ? memberWithOverhead : curWidth;
                        changed = newW != curWidth;
                        return newW - curWidth;
                    }
                    int maxElem = srcWidth > curWidth ? srcWidth : curWidth;
                    int unionW = maxElem + UnionOverheadBytes;
                    changed = true;
                    return unionW - curWidth;
                }
                int d = ComputeScalarMergeDelta(curWidth, curType, srcWidth, srcType, out _, out var newT);
                changed = d > 0 || newT != curType;
                return d;
            }

            private static int CommitMergeColumn(
                ref int curWidth,
                ref ArrowTypeId curType,
                ref StructMergeState curStruct,
                int srcWidth,
                ArrowTypeId srcType,
                StructFieldLayout? srcStruct)
            {
                if (srcType == ArrowTypeId.Null)
                {
                    return 0;
                }
                if (srcType == ArrowTypeId.Struct && srcStruct != null)
                {
                    if (curType == ArrowTypeId.Null)
                    {
                        curStruct.CopyFrom(srcStruct);
                        int delta = srcWidth - curWidth;
                        curWidth = srcWidth;
                        curType = ArrowTypeId.Struct;
                        return delta;
                    }
                    if (curType == ArrowTypeId.Struct &&
                        curStruct.Header.HasValue &&
                        curStruct.Header.Value.Equals(srcStruct.Header) &&
                        curStruct.ChildCount == srcStruct.ChildWidths.Length)
                    {
                        var curChildW = curStruct.ChildWidths!;
                        var curChildT = curStruct.ChildTypes!;
                        var srcChildW = srcStruct.ChildWidths;
                        var srcChildT = srcStruct.ChildTypes;
                        var srcChildStructs = srcStruct.ChildStructs;
                        if (srcChildStructs != null && (curStruct.ChildStructs == null || curStruct.ChildStructs.Length < srcChildW.Length))
                        {
                            var next = new StructMergeState[srcChildW.Length];
                            if (curStruct.ChildStructs != null)
                            {
                                Array.Copy(curStruct.ChildStructs, next, curStruct.ChildStructs.Length);
                            }
                            curStruct.ChildStructs = next;
                        }
                        var curChildStructs = curStruct.ChildStructs;
                        int childDelta = 0;
                        StructMergeState scratchState = default;
                        for (int i = 0; i < srcChildW.Length; i++)
                        {
                            var srcNested = srcChildStructs != null && i < srcChildStructs.Length ? srcChildStructs[i] : null;
                            if (curChildStructs != null && i < curChildStructs.Length)
                            {
                                childDelta += CommitMergeColumn(
                                    ref curChildW[i],
                                    ref curChildT[i],
                                    ref curChildStructs[i],
                                    srcChildW[i],
                                    srcChildT[i],
                                    srcNested);
                            }
                            else
                            {
                                childDelta += CommitMergeColumn(
                                    ref curChildW[i],
                                    ref curChildT[i],
                                    ref scratchState,
                                    srcChildW[i],
                                    srcChildT[i],
                                    srcNested);
                            }
                        }
                        curWidth += childDelta;
                        return childDelta;
                    }
                    if (curType == ArrowTypeId.Union)
                    {
                        int memberWithOverhead = srcWidth + UnionOverheadBytes;
                        int newW = memberWithOverhead > curWidth ? memberWithOverhead : curWidth;
                        int delta = newW - curWidth;
                        curWidth = newW;
                        curStruct.Reset();
                        return delta;
                    }
                    int maxElem = srcWidth > curWidth ? srcWidth : curWidth;
                    int unionW = maxElem + UnionOverheadBytes;
                    int unionDelta = unionW - curWidth;
                    curWidth = unionW;
                    curType = ArrowTypeId.Union;
                    curStruct.Reset();
                    return unionDelta;
                }
                int d = ComputeScalarMergeDelta(curWidth, curType, srcWidth, srcType, out curWidth, out curType);
                if (curType != ArrowTypeId.Struct)
                {
                    curStruct.Reset();
                }
                return d;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public readonly long PreviewAdd(
                int nextCount,
                int batchSlot,
                in BatchRowSizer sizer,
                int row,
                out long nextBaseRow,
                out long nextVar,
                out long nextMaxFixedSum,
                out long nextCollectionBytesSum,
                out bool needsMerge,
                out bool collectionNeedsMerge)
            {
                nextBaseRow = sizer.BaseRowBytes;
                nextVar = sizer.GetVarColBytes(row);
                bool batchSeen;
                if ((uint)batchSlot < 64)
                {
                    batchSeen = (_seenBatchesMask0 & (1UL << batchSlot)) != 0;
                }
                else if ((uint)batchSlot < 128)
                {
                    batchSeen = (_seenBatchesMask1 & (1UL << (batchSlot - 64))) != 0;
                }
                else
                {
                    int word = (batchSlot - 128) >> 6;
                    batchSeen = _seenBatchesExtra != null &&
                        (uint)word < (uint)_seenBatchesExtra.Length &&
                        (_seenBatchesExtra[word] & (1UL << (batchSlot & 63))) != 0;
                }
                var widths = sizer.FixedColWidths;
                var types = sizer.ColTypes;
                if (widths == null || types == null || batchSeen)
                {
                    nextMaxFixedSum = _maxFixedSum;
                    needsMerge = false;
                }
                else
                {
                    long delta = 0;
                    bool typeOrStructChange = false;
                    var curWidths = _maxFixedWidths;
                    var curTypes = _colTypes;
                    var structLayouts = sizer.StructLayouts;
                    StructMergeState emptyState = default;
                    for (int c = 0; c < widths.Length; c++)
                    {
                        var srcType = types[c];
                        if (srcType == ArrowTypeId.Null)
                        {
                            continue;
                        }
                        var curType = curTypes[c];
                        int curW = curWidths[c];
                        int srcW = widths[c];
                        if (srcType == ArrowTypeId.Struct && structLayouts != null && structLayouts[c] != null)
                        {
                            bool colChanged;
                            if (_structStates != null)
                            {
                                delta += PreviewMergeColumn(curW, curType, in _structStates[c], srcW, srcType, structLayouts[c], out colChanged);
                            }
                            else
                            {
                                delta += PreviewMergeColumn(curW, curType, in emptyState, srcW, srcType, structLayouts[c], out colChanged);
                            }
                            if (colChanged)
                            {
                                typeOrStructChange = true;
                            }
                        }
                        else
                        {
                            int d = ComputeScalarMergeDelta(curW, curType, srcW, srcType, out _, out var newT);
                            delta += d;
                            if (newT != curType)
                            {
                                typeOrStructChange = true;
                            }
                        }
                    }
                    nextMaxFixedSum = _maxFixedSum + delta;
                    needsMerge = delta > 0 || typeOrStructChange;
                }

                nextCollectionBytesSum = _collectionElemBytesSum;
                collectionNeedsMerge = false;
                var collCols = sizer.CollectionCols;
                if (collCols != null)
                {
                    StructMergeState emptyState = default;
                    for (int i = 0; i < collCols.Length; i++)
                    {
                        var cl = collCols[i];
                        cl.GetRowElementCountAndVarBytes(row, out int elemCount, out long rowVar);
                        nextVar += rowVar;
                        int c = cl.ColIndex;
                        long prevElems = _collectionStates != null ? _collectionStates[c].TotalElemCount : 0;
                        int curSum = _collectionStates != null ? _collectionStates[c].MergedElemFixedSum : 0;
                        int elemDelta = 0;
                        if (!batchSeen)
                        {
                            if (_collectionStates != null)
                            {
                                ref readonly var st = ref _collectionStates[c];
                                elemDelta += PreviewMergeColumn(st.Child0Width, st.Child0Type, in st.Child0Struct, cl.Child0Width, cl.Child0Type, cl.Child0Struct, out bool ch0);
                                if (ch0)
                                {
                                    collectionNeedsMerge = true;
                                }
                                if (cl.MapCol != null)
                                {
                                    elemDelta += PreviewMergeColumn(st.Child1Width, st.Child1Type, in st.Child1Struct, cl.Child1Width, cl.Child1Type, cl.Child1Struct, out bool ch1);
                                    if (ch1)
                                    {
                                        collectionNeedsMerge = true;
                                    }
                                }
                            }
                            else
                            {
                                elemDelta += PreviewMergeColumn(0, ArrowTypeId.Null, in emptyState, cl.Child0Width, cl.Child0Type, cl.Child0Struct, out bool ch0);
                                if (ch0)
                                {
                                    collectionNeedsMerge = true;
                                }
                                if (cl.MapCol != null)
                                {
                                    elemDelta += PreviewMergeColumn(0, ArrowTypeId.Null, in emptyState, cl.Child1Width, cl.Child1Type, cl.Child1Struct, out bool ch1);
                                    if (ch1)
                                    {
                                        collectionNeedsMerge = true;
                                    }
                                }
                            }
                        }
                        int nextSum = curSum + elemDelta;
                        nextCollectionBytesSum += prevElems * elemDelta + (long)elemCount * nextSum;
                        if (elemDelta > 0)
                        {
                            collectionNeedsMerge = true;
                        }
                    }
                }

                long raw = (_baseRowSum + nextBaseRow) + (long)nextCount * nextMaxFixedSum + nextCollectionBytesSum + (_varBytesSum + nextVar);
                return Math.Max((long)nextCount * 16L, raw);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void CommitAdd(
                int batchSlot,
                in BatchRowSizer sizer,
                int row,
                long nextBaseRow,
                long nextVar,
                long nextMaxFixedSum,
                long nextCollectionBytesSum,
                bool needsMerge,
                bool collectionNeedsMerge)
            {
                _baseRowSum += nextBaseRow;
                _varBytesSum += nextVar;
                if (needsMerge)
                {
                    var widths = sizer.FixedColWidths!;
                    var types = sizer.ColTypes!;
                    var curWidths = _maxFixedWidths;
                    var curTypes = _colTypes;
                    var structLayouts = sizer.StructLayouts;
                    for (int c = 0; c < widths.Length; c++)
                    {
                        var srcType = types[c];
                        if (srcType == ArrowTypeId.Null)
                        {
                            continue;
                        }
                        if (srcType == ArrowTypeId.Struct && structLayouts != null && structLayouts[c] != null)
                        {
                            _structStates ??= new StructMergeState[curWidths.Length];
                            CommitMergeColumn(ref curWidths[c], ref curTypes[c], ref _structStates[c], widths[c], srcType, structLayouts[c]);
                        }
                        else
                        {
                            ComputeScalarMergeDelta(curWidths[c], curTypes[c], widths[c], srcType, out curWidths[c], out curTypes[c]);
                            if (_structStates != null && curTypes[c] != ArrowTypeId.Struct)
                            {
                                _structStates[c].Reset();
                            }
                        }
                    }
                    _maxFixedSum = nextMaxFixedSum;
                }
                var collCols = sizer.CollectionCols;
                if (collCols != null)
                {
                    _collectionStates ??= new CollectionMergeState[_maxFixedWidths.Length];
                    for (int i = 0; i < collCols.Length; i++)
                    {
                        var cl = collCols[i];
                        ref var st = ref _collectionStates[cl.ColIndex];
                        if (collectionNeedsMerge)
                        {
                            CommitMergeColumn(ref st.Child0Width, ref st.Child0Type, ref st.Child0Struct, cl.Child0Width, cl.Child0Type, cl.Child0Struct);
                            if (cl.MapCol != null)
                            {
                                CommitMergeColumn(ref st.Child1Width, ref st.Child1Type, ref st.Child1Struct, cl.Child1Width, cl.Child1Type, cl.Child1Struct);
                            }
                        }
                        st.TotalElemCount += cl.GetRowElementCount(row);
                    }
                    _collectionElemBytesSum = nextCollectionBytesSum;
                }
                if ((uint)batchSlot < 64)
                {
                    _seenBatchesMask0 |= 1UL << batchSlot;
                }
                else if ((uint)batchSlot < 128)
                {
                    _seenBatchesMask1 |= 1UL << (batchSlot - 64);
                }
                else
                {
                    int word = (batchSlot - 128) >> 6;
                    if (_seenBatchesExtra == null || word >= _seenBatchesExtra.Length)
                    {
                        Array.Resize(ref _seenBatchesExtra, Math.Max(word + 1, _seenBatchesExtra != null ? _seenBatchesExtra.Length * 2 : 16));
                    }
                    _seenBatchesExtra[word] |= 1UL << (batchSlot & 63);
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void AddRow(int nextCount, int batchSlot, in BatchRowSizer sizer, int row)
            {
                PreviewAdd(
                    nextCount,
                    batchSlot,
                    in sizer,
                    row,
                    out long nextBaseRow,
                    out long nextVar,
                    out long nextMaxFixedSum,
                    out long nextCollectionBytesSum,
                    out bool needsMerge,
                    out bool collectionNeedsMerge);
                CommitAdd(
                    batchSlot,
                    in sizer,
                    row,
                    nextBaseRow,
                    nextVar,
                    nextMaxFixedSum,
                    nextCollectionBytesSum,
                    needsMerge,
                    collectionNeedsMerge);
            }
        }

        private readonly List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? _pages;
        private readonly List<BEpsilonMemSlice>? _memSlices;
        private readonly EventBatchData[] _pageBatches;
        private BatchRowSizer[]? _pageBatchSizers;
        private (EventBatchData? Batch, BatchRowSizer Sizer)[]? _chunkBatchSizers;
        private (EventBatchData? Batch, BatchRowSizer Sizer)[]? _chunkBatchSizersScratch;
        private int[]? _pageMaxFixedWidths;
        private ArrowTypeId[]? _pageColTypes;
        private StructMergeState[]? _pageStructStates;
        private CollectionMergeState[]? _pageCollectionStates;
        private ulong[]? _pageSeenBatchesExtra;
        private readonly List<List<BEpsilonBufferPageRef>>? _runs;
        private readonly MultiJoinTreeWriter[]? _stores;
        private readonly int[]? _runNextPageIdx;
        private readonly BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[]? _runCurrentPages;
        private sealed class RunBatchPrefetch
        {
            public readonly List<BEpsilonBufferPageRef> Refs;
            public readonly BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] ReadyPages;
            public readonly long[] ReadyBytes;
            public readonly long[] ReadyEstBytes;
            public int ReadyIndex;
            public int ReadyCount;

            public readonly BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] InFlightPages;
            public readonly long[] InFlightBytes;
            public readonly long[] InFlightEstBytes;
            public int InFlightCount;
            public Task? InFlightTask;

            public RunBatchPrefetch(int batchCapacity)
            {
                Refs = new List<BEpsilonBufferPageRef>(batchCapacity);
                ReadyPages = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[batchCapacity];
                ReadyBytes = new long[batchCapacity];
                ReadyEstBytes = new long[batchCapacity];
                InFlightPages = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[batchCapacity];
                InFlightBytes = new long[batchCapacity];
                InFlightEstBytes = new long[batchCapacity];
            }
        }

        internal const int MaxBatchLookaheadPagesTotal = 16;
        internal const int WavePrefetchBatchSize = 32;
        internal const int WavePrefetchMaxBufferedPages = 64;

        private sealed class SharedWavePrefetch
        {
            public readonly BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] ReadyPages;
            public readonly long[] ReadyBytes;
            public readonly long[] ReadyEstBytes;
            // 0 = idle, 1 = queued in last-key lookahead heap, 2 = in-flight in current wave, 3 = ready in ReadyPages.
            public readonly byte[] RunState;
            public readonly bool[] LastKey0IsInt64;
            public readonly long[] LastKey0Int64;
            public readonly DataValueContainer?[] LastKey0Fallback;
            public readonly DataValueContainer CompareScratchA = new();
            public readonly DataValueContainer CompareScratchB = new();
            public readonly long MaxBufferedBytes;
            public int ReadyCount;
            public long ReadyEstimatedBytes;

            public readonly int[] HeapItems;
            public readonly int[] HeapPos;
            public int HeapCount;

            public readonly List<BEpsilonBufferPageRef> InFlightRefs = new(WavePrefetchBatchSize);
            public readonly int[] InFlightCursors = new int[WavePrefetchBatchSize];
            public readonly BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] InFlightPages =
                new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[WavePrefetchBatchSize];
            public readonly long[] InFlightBytes = new long[WavePrefetchBatchSize];
            public readonly long[] InFlightEstBytes = new long[WavePrefetchBatchSize];
            public int InFlightCount;
            public Task? InFlightTask;

            public SharedWavePrefetch(int cursorCount, long maxBufferedBytes)
            {
                ReadyPages = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[cursorCount];
                ReadyBytes = new long[cursorCount];
                ReadyEstBytes = new long[cursorCount];
                RunState = new byte[cursorCount];
                LastKey0IsInt64 = new bool[cursorCount];
                LastKey0Int64 = new long[cursorCount];
                LastKey0Fallback = new DataValueContainer?[cursorCount];
                MaxBufferedBytes = maxBufferedBytes;
                HeapItems = new int[Math.Max(1, cursorCount)];
                HeapPos = new int[Math.Max(1, cursorCount)];
                Array.Fill(HeapPos, -1);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            private int CompareLastKey(int a, int b)
            {
                bool aInt = LastKey0IsInt64[a];
                bool bInt = LastKey0IsInt64[b];
                if (aInt && bInt)
                {
                    long ka = LastKey0Int64[a];
                    long kb = LastKey0Int64[b];
                    return ka < kb ? -1 : (ka > kb ? 1 : 0);
                }
                IDataValue va;
                if (aInt)
                {
                    CompareScratchA._type = ArrowTypeId.Int64;
                    CompareScratchA._int64Value = new Int64Value(LastKey0Int64[a]);
                    va = CompareScratchA;
                }
                else
                {
                    va = LastKey0Fallback[a]!;
                }
                IDataValue vb;
                if (bInt)
                {
                    CompareScratchB._type = ArrowTypeId.Int64;
                    CompareScratchB._int64Value = new Int64Value(LastKey0Int64[b]);
                    vb = CompareScratchB;
                }
                else
                {
                    vb = LastKey0Fallback[b]!;
                }
                return DataValueComparer.CompareTo(va, vb);
            }

            private void SiftUp(int idx)
            {
                int cur = HeapItems[idx];
                while (idx > 0)
                {
                    int parent = (idx - 1) >> 1;
                    int pCur = HeapItems[parent];
                    if (CompareLastKey(cur, pCur) >= 0)
                    {
                        break;
                    }
                    HeapItems[idx] = pCur;
                    HeapPos[pCur] = idx;
                    idx = parent;
                }
                HeapItems[idx] = cur;
                HeapPos[cur] = idx;
            }

            private void SiftDown(int idx)
            {
                int cur = HeapItems[idx];
                int half = HeapCount >> 1;
                while (idx < half)
                {
                    int child = (idx << 1) + 1;
                    int right = child + 1;
                    if (right < HeapCount && CompareLastKey(HeapItems[right], HeapItems[child]) < 0)
                    {
                        child = right;
                    }
                    int cCur = HeapItems[child];
                    if (CompareLastKey(cur, cCur) <= 0)
                    {
                        break;
                    }
                    HeapItems[idx] = cCur;
                    HeapPos[cCur] = idx;
                    idx = child;
                }
                HeapItems[idx] = cur;
                HeapPos[cur] = idx;
            }

            public void PushHeap(int cursorIdx)
            {
                if (HeapPos[cursorIdx] >= 0)
                {
                    return;
                }
                int idx = HeapCount++;
                HeapItems[idx] = cursorIdx;
                HeapPos[cursorIdx] = idx;
                SiftUp(idx);
            }

            public int PopHeap()
            {
                int top = HeapItems[0];
                HeapPos[top] = -1;
                int lastIdx = --HeapCount;
                if (lastIdx > 0)
                {
                    int moved = HeapItems[lastIdx];
                    HeapItems[0] = moved;
                    HeapPos[moved] = 0;
                    SiftDown(0);
                }
                return top;
            }

            public void RemoveHeap(int cursorIdx)
            {
                int idx = HeapPos[cursorIdx];
                if (idx < 0)
                {
                    return;
                }
                HeapPos[cursorIdx] = -1;
                int lastIdx = --HeapCount;
                if (idx < lastIdx)
                {
                    int moved = HeapItems[lastIdx];
                    HeapItems[idx] = moved;
                    HeapPos[moved] = idx;
                    SiftUp(idx);
                    SiftDown(HeapPos[moved]);
                }
            }
        }

        private readonly Task<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?>?[]? _runPrefetchTasks;
        private readonly long[]? _runPrefetchedEstBytes;
        private readonly long _maxSingleRunPrefetchBytes = -1;
        private long _singleRunPrefetchBufferedBytes;
        private readonly RunBatchPrefetch?[]? _runBatchPrefetches;
        private readonly long _maxBatchPrefetchBytes = -1;
        private long _batchPrefetchBufferedBytes;
        private readonly SharedWavePrefetch? _wavePrefetch;
        private readonly int _maxRetiredStreamingPages = MaxRetiredStreamingPages;
        private int _chunkEpoch = 1;
        private bool _chunkBatchesDirty;
        private int _activeRunPrefetches;
        private readonly int _maxRunPrefetches;
        private readonly TaskScheduler _prefetchScheduler = TaskScheduler.Default;
        private readonly List<EventBatchData>? _chunkBatches;
        private readonly List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? _retiredPages;
        private readonly PageCursor[] _cursors;
        private readonly int _cursorCount;
        private FlowtideMemory _treeMem;
        private nint _treePtr;
        private readonly int _leafBase;
        private readonly int _columnCount;
        private readonly int _keyCol0;
        private readonly int _keyCol1;
        private readonly int[] _remainingCols;
        private readonly bool _keepZeroWeightTombstones;
        private readonly IMemoryAllocator _allocator;
        private readonly DataValueContainer _valA = new();
        private readonly DataValueContainer _valB = new();
        private readonly DataValueContainer _savedKey0 = new();
        private int _activeCount;

        private FlowtideMemory _pickBatchIdsMem;
        private FlowtideMemory _pickRowIndicesMem;
        private FlowtideMemory _pickWeightsMem;
        private nint _pickBatchIdsPtr;
        private nint _pickRowIndicesPtr;
        private nint _pickWeightsPtr;
        private int _pickCapacity;
        private bool _hasCarriedRow;
        private int _carriedBatchSlot;
        private int _carriedRowIndex;
        private int _carriedWeight;
        private int _carriedRunCursor = -1;
        private BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>? _carriedPage;
        private readonly long[]? _cursorSourceBytes;
        private readonly long[]? _runCurrentPageBytes;
        private readonly long[]? _runPrefetchedPageBytes;
        private readonly List<long>? _retiredPageBytes;
        private readonly long _totalSourceBytes;
        private long _exhaustedSourceBytes;
        private long _carriedPageSourceBytes;
        private bool _disposed;

        public long TotalSourceBytes => _totalSourceBytes;

        public long ConsumedSourceBytes
        {
            get
            {
                if (!_hasCarriedRow)
                {
                    return _exhaustedSourceBytes;
                }
                if (_runs != null)
                {
                    return Math.Max(0, _exhaustedSourceBytes - _carriedPageSourceBytes);
                }
                if (_cursorSourceBytes != null &&
                    (uint)_carriedBatchSlot < (uint)_cursorSourceBytes.Length &&
                    _cursors[_carriedBatchSlot].Exhausted)
                {
                    return Math.Max(0, _exhaustedSourceBytes - _cursorSourceBytes[_carriedBatchSlot]);
                }
                return _exhaustedSourceBytes;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private unsafe int GetTreeRoot() => ((int*)_treePtr)[0];

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private unsafe void SetPick(int idx, int batchId, int rowIndex, int weight)
        {
            ((int*)_pickBatchIdsPtr)[idx] = batchId;
            ((int*)_pickRowIndicesPtr)[idx] = rowIndex;
            ((int*)_pickWeightsPtr)[idx] = weight;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private unsafe (int BatchId, int RowIndex) GetPick(int idx) => (((int*)_pickBatchIdsPtr)[idx], ((int*)_pickRowIndicesPtr)[idx]);

        private unsafe void GatherAndCopyPicked(
            IReadOnlyList<EventBatchData> batches,
            int pickCount,
            IColumn[] cols,
            Span<int> dstWeights)
        {
            var bSpan = new ReadOnlySpan<int>((int*)_pickBatchIdsPtr, pickCount);
            var rSpan = new ReadOnlySpan<int>((int*)_pickRowIndicesPtr, pickCount);
            for (int c = 0; c < _columnCount; c++)
            {
                var col = Column.Create(_allocator);
                cols[c] = col;
                col.AppendGatheredFromBatches(batches, c, bSpan, rSpan, exactCapacity: true);
            }
            new ReadOnlySpan<int>((int*)_pickWeightsPtr, pickCount).CopyTo(dstWeights);
        }

        private unsafe void AllocateTreeBuffer(int intCount)
        {
            _treeMem = _allocator.AllocateMemory(intCount * sizeof(int));
            _treePtr = (nint)_treeMem.Pointer;
            new Span<int>((int*)_treePtr, intCount).Fill(-1);
        }

        public BEpsilonPageMerger(
            List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? pages,
            List<BEpsilonMemSlice>? memSlices,
            int columnCount,
            int keyCol0,
            int[] remainingCols,
            bool keepZeroWeightTombstones,
            IMemoryAllocator allocator,
            IReadOnlyList<BEpsilonBufferPageRef>? sourcePageRefs = null)
        {
            _pages = pages;
            _memSlices = memSlices;
            _columnCount = columnCount;
            _keyCol0 = keyCol0;
            _keyCol1 = remainingCols.Length > 0 ? remainingCols[0] : -1;
            _remainingCols = remainingCols;
            _keepZeroWeightTombstones = keepZeroWeightTombstones;
            _allocator = allocator;

            int pageCount = pages?.Count ?? 0;
            int sliceCount = memSlices?.Count ?? 0;
            int totalCursors = pageCount + sliceCount;
            _cursorCount = totalCursors;

            if (sourcePageRefs != null && pageCount > 0 && sourcePageRefs.Count == pageCount)
            {
                _cursorSourceBytes = new long[pageCount];
                long sumBytes = 0;
                for (int i = 0; i < pageCount; i++)
                {
                    long pb = Math.Max(0, sourcePageRefs[i].ByteSize);
                    _cursorSourceBytes[i] = pb;
                    sumBytes += pb;
                }
                _totalSourceBytes = sumBytes;
            }

            if (totalCursors == 0)
            {
                _pageBatches = Array.Empty<EventBatchData>();
                _cursors = Array.Empty<PageCursor>();
                _leafBase = 1;
                AllocateTreeBuffer(2);
                return;
            }

            _pageBatches = new EventBatchData[totalCursors];
            _cursors = ArrayPool<PageCursor>.Shared.Rent(totalCursors);

            int p = 1;
            while (p < totalCursors) p <<= 1;
            _leafBase = p;
            try
            {
                AllocateTreeBuffer(p * 2);

                int idx = 0;
                for (int i = 0; i < pageCount; i++)
                {
                    var page = pages![i];
                    var batch = page.Keys._data;
                    int count = page.Keys.Count;
                    _pageBatches[idx] = batch;
                    ref var cur = ref _cursors[idx];
                    cur = default;
                    cur.Batch = batch;
                    cur.BatchSlot = idx;
                    cur.DiskWeights = page.Values;
                    cur.Pos = 0;
                    cur.EndPos = count;
                    cur.Key0 = new DataValueContainer();
                    if (count > 0)
                    {
                        cur.RowIndex = 0;
                        cur.Exhausted = false;
                        InitCursorKey0(ref cur);
                        _activeCount++;
                    }
                    else
                    {
                        cur.Exhausted = true;
                        if (_cursorSourceBytes != null && i < _cursorSourceBytes.Length)
                        {
                            _exhaustedSourceBytes += _cursorSourceBytes[i];
                        }
                    }
                    idx++;
                }

                for (int i = 0; i < sliceCount; i++)
                {
                    var slice = memSlices![i];
                    var batch = slice.Entry.Batch.EventBatchData;
                    _pageBatches[idx] = batch;
                    ref var cur = ref _cursors[idx];
                    cur = default;
                    cur.Batch = batch;
                    cur.BatchSlot = idx;
                    cur.PermIdx = slice.Entry.FoldedIdx;
                    cur.PermWeights = slice.Entry.FoldedW;
                    cur.Pos = slice.Offset;
                    cur.EndPos = slice.Offset + slice.Length;
                    cur.Key0 = new DataValueContainer();
                    if (slice.Length > 0)
                    {
                        cur.RowIndex = cur.PermIdx[cur.Pos];
                        cur.Exhausted = false;
                        InitCursorKey0(ref cur);
                        _activeCount++;
                    }
                    else
                    {
                        cur.Exhausted = true;
                    }
                    idx++;
                }

                BuildTree();
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        private BEpsilonPageMerger(
            List<List<BEpsilonBufferPageRef>> runs,
            MultiJoinTreeWriter[] stores,
            BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] initialPages,
            long[] initialPageBytes,
            long totalRunSourceBytes,
            long skippedEmptyRunBytes,
            int[] nextPageIdx,
            int columnCount,
            int keyCol0,
            int[] remainingCols,
            bool keepZeroWeightTombstones,
            IMemoryAllocator allocator,
            TaskScheduler prefetchScheduler,
            long maxPrefetchBytes = -1)
        {
            _runs = runs;
            _stores = stores;
            _runCurrentPages = initialPages;
            _runCurrentPageBytes = initialPageBytes;
            _totalSourceBytes = totalRunSourceBytes;
            _exhaustedSourceBytes = skippedEmptyRunBytes;
            _runNextPageIdx = nextPageIdx;
            _prefetchScheduler = prefetchScheduler;
            _columnCount = columnCount;
            _keyCol0 = keyCol0;
            _keyCol1 = remainingCols.Length > 0 ? remainingCols[0] : -1;
            _remainingCols = remainingCols;
            _keepZeroWeightTombstones = keepZeroWeightTombstones;
            _allocator = allocator;

            int totalCursors = runs.Count;
            _cursorCount = totalCursors;
            _pageBatches = Array.Empty<EventBatchData>();

            if (totalCursors == 0)
            {
                _cursors = Array.Empty<PageCursor>();
                _leafBase = 1;
                AllocateTreeBuffer(2);
                return;
            }

            _chunkBatches = new List<EventBatchData>(totalCursors + 4);
            _retiredPages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(4);
            _retiredPageBytes = new List<long>(4);
            long initBytesSum = 0;
            int initNonEmptyCount = 0;
            int multiPageRuns = 0;
            for (int i = 0; i < totalCursors; i++)
            {
                if (initialPages[i].HasValue && initialPages[i]!.Value.Keys.Count > 0)
                {
                    initBytesSum += Math.Max(0, initialPageBytes[i]);
                    initNonEmptyCount++;
                }
                if (nextPageIdx[i] < runs[i].Count)
                {
                    multiPageRuns++;
                }
            }
            if (initNonEmptyCount > 0)
            {
                long avgInitBytes = Math.Max(16L * 1024, initBytesSum / initNonEmptyCount);
                _maxRetiredStreamingPages = (int)Math.Clamp((2L * 1024 * 1024) / avgInitBytes, MaxRetiredStreamingPages, 32);
            }
            bool storesSupportBatch = multiPageRuns > 0 && BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(stores);
            bool useBatchPrefetch = storesSupportBatch && multiPageRuns <= 8;
            bool useWavePrefetch = storesSupportBatch && multiPageRuns > 8;
            if (useBatchPrefetch)
            {
                int batchCap = Math.Clamp(MaxBatchLookaheadPagesTotal / multiPageRuns, 2, 8);
                _runBatchPrefetches = new RunBatchPrefetch?[totalCursors];
                for (int i = 0; i < totalCursors; i++)
                {
                    if (nextPageIdx[i] < runs[i].Count)
                    {
                        _runBatchPrefetches[i] = new RunBatchPrefetch(batchCap);
                    }
                }
                _maxBatchPrefetchBytes = maxPrefetchBytes;
                _maxRunPrefetches = 0;
            }
            else if (useWavePrefetch)
            {
                _wavePrefetch = new SharedWavePrefetch(totalCursors, maxPrefetchBytes);
                _maxRunPrefetches = 0;
            }
            else
            {
                _runPrefetchTasks = new Task<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?>?[totalCursors];
                _runPrefetchedPageBytes = new long[totalCursors];
                _runPrefetchedEstBytes = new long[totalCursors];
                _maxSingleRunPrefetchBytes = maxPrefetchBytes;
                _maxRunPrefetches = multiPageRuns > 0 ? Math.Min(4, multiPageRuns) : 0;
            }
            _cursors = ArrayPool<PageCursor>.Shared.Rent(totalCursors);

            int p = 1;
            while (p < totalCursors) p <<= 1;
            _leafBase = p;
            try
            {
                AllocateTreeBuffer(p * 2);

                for (int i = 0; i < totalCursors; i++)
                {
                    var pageOpt = initialPages[i];
                    ref var cur = ref _cursors[i];
                    cur = default;
                    cur.Key0 = new DataValueContainer();
                    if (pageOpt.HasValue && pageOpt.Value.Keys.Count > 0)
                    {
                        var page = pageOpt.Value;
                        var batch = page.Keys._data;
                        cur.BatchSlot = _chunkBatches.Count;
                        _chunkBatches.Add(batch);
                        cur.Batch = batch;
                        cur.DiskWeights = page.Values;
                        cur.Pos = 0;
                        cur.EndPos = page.Keys.Count;
                        cur.RowIndex = 0;
                        cur.Exhausted = false;
                        InitCursorKey0(ref cur);
                        if (_wavePrefetch != null && nextPageIdx[i] < runs[i].Count)
                        {
                            RecordWaveLastKey0(i, ref cur);
                            _wavePrefetch.RunState[i] = 1;
                            _wavePrefetch.PushHeap(i);
                        }
                        _activeCount++;
                    }
                    else
                    {
                        cur.BatchSlot = -1;
                        cur.Exhausted = true;
                    }
                }

                BuildTree();
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void ClearFallbackKey(DataValueContainer? dv)
        {
            if (dv != null)
            {
                dv._type = ArrowTypeId.Null;
                dv._stringValue = default;
                dv._binaryValue = default;
                dv._listValue = null;
                dv._mapValue = null;
                dv._structValue = null;
            }
        }

        private unsafe void RecordWaveLastKey0(int cursorIdx, ref PageCursor cur)
        {
            var wp = _wavePrefetch!;
            int lastPos = cur.EndPos - 1;
            if (cur.Key0IntPtr != 0)
            {
                int actualRow = cur.Key0OffsetsPtr != 0 ? ((int*)cur.Key0OffsetsPtr)[lastPos] : lastPos;
                wp.LastKey0IsInt64[cursorIdx] = true;
                wp.LastKey0Int64[cursorIdx] = IntegerList.ReadSignedAt((void*)cur.Key0IntPtr, cur.Key0IntWidth, actualRow);
                ClearFallbackKey(wp.LastKey0Fallback[cursorIdx]);
                return;
            }
            var dv = wp.LastKey0Fallback[cursorIdx] ??= new DataValueContainer();
            cur.Batch.Columns[_keyCol0].GetValueAt(lastPos, dv, default);
            if (dv.Type == ArrowTypeId.Int64)
            {
                wp.LastKey0IsInt64[cursorIdx] = true;
                wp.LastKey0Int64[cursorIdx] = dv.AsLong;
                ClearFallbackKey(dv);
            }
            else
            {
                wp.LastKey0IsInt64[cursorIdx] = false;
            }
        }

        private void StartInitialRunBatchPrefetches()
        {
            if (_wavePrefetch != null)
            {
                StartWavePrefetch();
                return;
            }
            if (_runBatchPrefetches == null)
            {
                return;
            }
            for (int i = 0; i < _runBatchPrefetches.Length; i++)
            {
                if (_runBatchPrefetches[i] != null)
                {
                    StartRunBatchPrefetch(i, allowUrgentOverBudget: false);
                }
            }
        }

        private void StartWavePrefetch(int urgentCursorIdx = -1)
        {
            var state = _wavePrefetch;
            if (state == null || state.InFlightTask != null || _runs == null || _stores == null || _runNextPageIdx == null)
            {
                return;
            }
            bool hasByteCap = state.MaxBufferedBytes >= 0;
            long availBytes = hasByteCap ? state.MaxBufferedBytes - state.ReadyEstimatedBytes : long.MaxValue;
            if (urgentCursorIdx < 0 && hasByteCap)
            {
                if (availBytes < BEpsilonTreeStage.MinEstimatedDirectPageBytes)
                {
                    return;
                }
                if (state.ReadyEstimatedBytes > 0 && availBytes < state.MaxBufferedBytes / 2)
                {
                    return;
                }
            }
            int avail = WavePrefetchMaxBufferedPages - state.ReadyCount;
            if (avail <= 0)
            {
                if (urgentCursorIdx < 0)
                {
                    return;
                }
                // Always allow forward progress for an urgently needed cursor even if other runs filled the prefetch buffer.
                avail = 1;
            }
            int desired = Math.Min(WavePrefetchBatchSize, avail);
            if (urgentCursorIdx < 0 && !hasByteCap && state.ReadyCount > 0 && desired < WavePrefetchBatchSize / 2 && state.HeapCount > desired)
            {
                return;
            }

            state.InFlightRefs.Clear();
            int count = 0;
            long plannedBytes = 0;

            if (urgentCursorIdx >= 0 &&
                _runNextPageIdx[urgentCursorIdx] < _runs[urgentCursorIdx].Count &&
                state.RunState[urgentCursorIdx] <= 1)
            {
                state.RemoveHeap(urgentCursorIdx);
                var pr = _runs[urgentCursorIdx][_runNextPageIdx[urgentCursorIdx]];
                long estBytes = BEpsilonTreeStage.EstimatePageNativeBytes(pr.ByteSize);
                state.InFlightRefs.Add(pr);
                state.InFlightCursors[count] = urgentCursorIdx;
                state.InFlightPages[count] = null;
                state.InFlightBytes[count] = Math.Max(0, pr.ByteSize);
                state.InFlightEstBytes[count] = estBytes;
                plannedBytes += estBytes;
                count++;
            }

            while (count < desired && state.HeapCount > 0)
            {
                int c = state.HeapItems[0];
                if (c == urgentCursorIdx || state.RunState[c] != 1 || _runNextPageIdx[c] >= _runs[c].Count)
                {
                    state.PopHeap();
                    continue;
                }
                var pr = _runs[c][_runNextPageIdx[c]];
                long estBytes = BEpsilonTreeStage.EstimatePageNativeBytes(pr.ByteSize);
                if (hasByteCap && plannedBytes + estBytes > availBytes)
                {
                    break;
                }
                state.PopHeap();
                state.InFlightRefs.Add(pr);
                state.InFlightCursors[count] = c;
                state.InFlightPages[count] = null;
                state.InFlightBytes[count] = Math.Max(0, pr.ByteSize);
                state.InFlightEstBytes[count] = estBytes;
                plannedBytes += estBytes;
                count++;
            }

            if (count == 0)
            {
                return;
            }

            var stores = _stores;
            var refs = state.InFlightRefs;
            var dest = state.InFlightPages;
            int localCount = count;
            Task task;
            try
            {
                task = Task.Factory.StartNew(
                    () => ReadRunBatchPagesAsync(stores, refs, dest, localCount),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _prefetchScheduler).Unwrap();
            }
            catch
            {
                // Restore heap entries if scheduler rejected launch so indices and RunState stay consistent.
                for (int k = 0; k < count; k++)
                {
                    int c = state.InFlightCursors[k];
                    if (state.RunState[c] == 1 && !_cursors[c].Exhausted)
                    {
                        state.PushHeap(c);
                    }
                }
                throw;
            }

            // Advance ownership indices only after StartNew succeeds so Dispose/DisposeAsync owns all remaining pages cleanly.
            for (int k = 0; k < count; k++)
            {
                int c = state.InFlightCursors[k];
                _runNextPageIdx[c]++;
                state.RunState[c] = 2;
            }
            state.InFlightCount = count;
            state.InFlightTask = task;
        }

        private async ValueTask HarvestWaveInFlightAsync(SharedWavePrefetch state, CancellationToken ct)
        {
            var inFlight = state.InFlightTask!;
            if (inFlight.IsCompleted)
            {
                state.InFlightTask = null;
                await inFlight;
            }
            else
            {
                // Keep InFlightTask owned by state until WaitAsync succeeds so cancellation never detaches it.
                await inFlight.WaitAsync(ct);
                state.InFlightTask = null;
            }

            int loadedCount = state.InFlightCount;
            state.InFlightCount = 0;
            for (int k = 0; k < loadedCount; k++)
            {
                int c = state.InFlightCursors[k];
                state.ReadyPages[c] = state.InFlightPages[k];
                state.InFlightPages[k] = null;
                state.ReadyBytes[c] = state.InFlightBytes[k];
                state.InFlightBytes[k] = 0;
                long estBytes = state.InFlightEstBytes[k];
                state.InFlightEstBytes[k] = 0;
                state.ReadyEstBytes[c] = estBytes;
                state.ReadyEstimatedBytes += estBytes;
                state.RunState[c] = 3;
                state.ReadyCount++;
            }
        }

        private void StartRunBatchPrefetch(int cursorIdx, bool allowUrgentOverBudget = false)
        {
            if (_runBatchPrefetches == null || _runs == null || _stores == null || _runNextPageIdx == null)
            {
                return;
            }
            var state = _runBatchPrefetches[cursorIdx];
            if (state == null || state.InFlightTask != null)
            {
                return;
            }
            var run = _runs[cursorIdx];
            int idx = _runNextPageIdx[cursorIdx];
            int remaining = run.Count - idx;
            if (remaining <= 0)
            {
                return;
            }
            int readyRemaining = state.ReadyCount - state.ReadyIndex;
            int budgetForRun = state.InFlightPages.Length - readyRemaining;
            if (budgetForRun <= 0)
            {
                return;
            }
            int maxCount = Math.Min(budgetForRun, remaining);
            bool hasByteCap = _maxBatchPrefetchBytes >= 0;
            long availBytes = hasByteCap ? _maxBatchPrefetchBytes - _batchPrefetchBufferedBytes : long.MaxValue;
            state.Refs.Clear();
            int count = 0;
            long batchEstBytes = 0;
            for (int k = 0; k < maxCount; k++)
            {
                var pr = run[idx + k];
                long estBytes = BEpsilonTreeStage.EstimatePageNativeBytes(pr.ByteSize);
                if (hasByteCap && batchEstBytes + estBytes > availBytes)
                {
                    if (count == 0 && allowUrgentOverBudget && readyRemaining == 0)
                    {
                        // Allow 1 urgent page for forward progress when this cursor has no ready pages.
                    }
                    else
                    {
                        break;
                    }
                }
                state.Refs.Add(pr);
                state.InFlightPages[count] = null;
                state.InFlightBytes[count] = Math.Max(0, pr.ByteSize);
                state.InFlightEstBytes[count] = estBytes;
                batchEstBytes += estBytes;
                count++;
            }
            if (count == 0)
            {
                return;
            }
            var stores = _stores;
            var refs = state.Refs;
            var dest = state.InFlightPages;
            int localCount = count;
            var task = Task.Factory.StartNew(
                () => ReadRunBatchPagesAsync(stores, refs, dest, localCount),
                CancellationToken.None,
                TaskCreationOptions.None,
                _prefetchScheduler).Unwrap();
            // Advance ownership indices only after Task.Factory.StartNew succeeds so rejection leaves run[idx..] owned by DisposeAsync.
            _runNextPageIdx[cursorIdx] = idx + count;
            _batchPrefetchBufferedBytes += batchEstBytes;
            state.InFlightCount = count;
            state.InFlightTask = task;
        }

        private static async Task ReadRunBatchPagesAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> refs,
            BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] dest,
            int count)
        {
            long tRead = Stopwatch.GetTimestamp();
            try
            {
                if (count == 1)
                {
                    var pr = refs[0];
                    dest[0] = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId).ConfigureAwait(false);
                }
                else
                {
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, dest, CancellationToken.None).ConfigureAwait(false);
                }
                BEpsilonStats.Add(ref BEpsilonStats.BufferPagesRead, count);
                BEpsilonStats.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
            }
            catch
            {
                // Free any unread spill entries idempotently while preserving the primary read fault.
                for (int k = 0; k < count; k++)
                {
                    if (!dest[k].HasValue)
                    {
                        var pr = refs[k];
                        try
                        {
                            stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                        }
                        catch
                        {
                            // Continue freeing remaining entries; primary exception is rethrown.
                        }
                    }
                }
                throw;
            }
        }

        private void StartRunPrefetch(int cursorIdx)
        {
            if (_maxRunPrefetches <= 0 || _activeRunPrefetches >= _maxRunPrefetches ||
                _runs == null || _stores == null || _runNextPageIdx == null || _runPrefetchTasks == null)
            {
                return;
            }
            if (_runPrefetchTasks[cursorIdx] != null)
            {
                return;
            }
            var run = _runs[cursorIdx];
            int idx = _runNextPageIdx[cursorIdx];
            if (idx >= run.Count)
            {
                return;
            }
            var pr = run[idx];
            long estBytes = BEpsilonTreeStage.EstimatePageNativeBytes(pr.ByteSize);
            if (_maxSingleRunPrefetchBytes >= 0 && _singleRunPrefetchBufferedBytes + estBytes > _maxSingleRunPrefetchBytes)
            {
                return;
            }
            var stores = _stores;
            var task = Task.Factory.StartNew(
                async () =>
                {
                    long tRead = Stopwatch.GetTimestamp();
                    try
                    {
                        var page = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId).ConfigureAwait(false);
                        BEpsilonStats.Add(ref BEpsilonStats.BufferPagesRead, 1);
                        BEpsilonStats.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
                        return (BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?)page;
                    }
                    catch
                    {
                        try
                        {
                            stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                        }
                        catch
                        {
                            // Preserve primary read fault if cleanup free also fails.
                        }
                        throw;
                    }
                },
                CancellationToken.None,
                TaskCreationOptions.None,
                _prefetchScheduler).Unwrap();
            // Advance ownership indices only AFTER Task.Factory.StartNew succeeds so scheduler rejection
            // leaves run[idx] unconsumed and owned by Dispose/DisposeAsync.
            _runNextPageIdx[cursorIdx] = idx + 1;
            _activeRunPrefetches++;
            _runPrefetchedPageBytes![cursorIdx] = Math.Max(0, pr.ByteSize);
            _runPrefetchedEstBytes![cursorIdx] = estBytes;
            _singleRunPrefetchBufferedBytes += estBytes;
            _runPrefetchTasks[cursorIdx] = task;
        }

        /// <summary>
        /// Creates a bounded-RAM streaming merger across sorted disk runs with batched (up to 16 total lookahead pages across 1..8 multi-page runs) or single-page lookahead prefetch.
        /// Takes ownership of all <see cref="BEpsilonBufferPageRef"/>s in <paramref name="runs"/>.
        /// </summary>
        public static async ValueTask<BEpsilonPageMerger> CreateStreamingAsync(
            List<List<BEpsilonBufferPageRef>> runs,
            MultiJoinTreeWriter[] stores,
            int columnCount,
            int keyCol0,
            int[] remainingCols,
            bool keepZeroWeightTombstones,
            IMemoryAllocator allocator,
            CancellationToken ct,
            TaskScheduler? scheduler = null,
            BEpsilonTreeStage.SpillWorkerBudget? workerBudget = null,
            long maxPrefetchBytes = -1)
        {
            int n = runs.Count;
            var effectiveScheduler = scheduler ?? TaskScheduler.Default;
            var initialPages = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[n];
            var initialPageBytes = new long[n];
            var nextPageIdx = new int[n];
            long totalRunSourceBytes = 0;
            for (int i = 0; i < n; i++)
            {
                var run = runs[i];
                for (int j = 0; j < run.Count; j++)
                {
                    totalRunSourceBytes += Math.Max(0, run[j].ByteSize);
                }
            }
            long skippedEmptyRunBytes = 0;
            long tRead = Stopwatch.GetTimestamp();
            int pagesRead = 0;
            int extraAcquired = 0;
            BEpsilonPageMerger merger;
            try
            {
                if (n >= 2 && BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(stores))
                {
                    var firstRefs = new List<BEpsilonBufferPageRef>(n);
                    var firstRunIndices = new int[n];
                    int firstCount = 0;
                    for (int i = 0; i < n; i++)
                    {
                        if (runs[i].Count > 0)
                        {
                            firstRefs.Add(runs[i][0]);
                            firstRunIndices[firstCount++] = i;
                        }
                    }

                    if (firstCount >= 2)
                    {
                        // Native kernel-async batch read of run[0] across all non-empty runs.
                        var batchLoaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[firstCount];
                        await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, firstRefs, batchLoaded, ct).ConfigureAwait(false);

                        try
                        {
                            for (int k = 0; k < firstCount; k++)
                            {
                                int runIdx = firstRunIndices[k];
                                var run = runs[runIdx];
                                var pr = run[0];
                                nextPageIdx[runIdx] = 1;
                                pagesRead++;
                                var page = batchLoaded[k]!.Value;
                                batchLoaded[k] = null;
                                if (page.Keys.Count > 0)
                                {
                                    initialPages[runIdx] = page;
                                    initialPageBytes[runIdx] = Math.Max(0, pr.ByteSize);
                                }
                                else
                                {
                                    skippedEmptyRunBytes += Math.Max(0, pr.ByteSize);
                                    page.Dispose();
                                    while (nextPageIdx[runIdx] < run.Count)
                                    {
                                        ct.ThrowIfCancellationRequested();
                                        var nextPr = run[nextPageIdx[runIdx]];
                                        var nextPage = await stores[nextPr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(nextPr.PageId).ConfigureAwait(false);
                                        nextPageIdx[runIdx]++;
                                        pagesRead++;
                                        if (nextPage.Keys.Count > 0)
                                        {
                                            initialPages[runIdx] = nextPage;
                                            initialPageBytes[runIdx] = Math.Max(0, nextPr.ByteSize);
                                            break;
                                        }
                                        skippedEmptyRunBytes += Math.Max(0, nextPr.ByteSize);
                                        nextPage.Dispose();
                                    }
                                }
                            }
                        }
                        catch
                        {
                            // Dispose remaining loaded run[0] pages and advance nextPageIdx so outer catch only frees unread pages.
                            for (int k = 0; k < firstCount; k++)
                            {
                                if (batchLoaded[k].HasValue)
                                {
                                    int runIdx = firstRunIndices[k];
                                    batchLoaded[k]!.Value.Dispose();
                                    batchLoaded[k] = null;
                                    nextPageIdx[runIdx] = 1;
                                }
                            }
                            throw;
                        }
                    }
                    else if (firstCount == 1)
                    {
                        int runIdx = firstRunIndices[0];
                        var run = runs[runIdx];
                        while (nextPageIdx[runIdx] < run.Count)
                        {
                            ct.ThrowIfCancellationRequested();
                            var pr = run[nextPageIdx[runIdx]];
                            var page = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId).ConfigureAwait(false);
                            nextPageIdx[runIdx]++;
                            pagesRead++;
                            if (page.Keys.Count > 0)
                            {
                                initialPages[runIdx] = page;
                                initialPageBytes[runIdx] = Math.Max(0, pr.ByteSize);
                                break;
                            }
                            skippedEmptyRunBytes += Math.Max(0, pr.ByteSize);
                            page.Dispose();
                        }
                    }
                }
                else
                {
                    int maxDesired = n >= 4 ? Math.Min(n, Math.Clamp(Environment.ProcessorCount, 1, workerBudget != null ? 4 : 8)) : 1;
                    int schedMax = effectiveScheduler.MaximumConcurrencyLevel;
                    if (schedMax > 0 && schedMax < maxDesired)
                    {
                        maxDesired = schedMax;
                    }
                    extraAcquired = workerBudget != null && maxDesired > 1
                        ? workerBudget.TryAcquire(maxDesired - 1)
                        : (maxDesired > 1 ? maxDesired - 1 : 0);
                    int workerCount = 1 + extraAcquired;

                    if (workerCount <= 1)
                    {
                        for (int i = 0; i < n; i++)
                        {
                            var run = runs[i];
                            while (nextPageIdx[i] < run.Count)
                            {
                                ct.ThrowIfCancellationRequested();
                                var pr = run[nextPageIdx[i]];
                                var page = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId);
                                nextPageIdx[i]++;
                                pagesRead++;
                                if (page.Keys.Count > 0)
                                {
                                    initialPages[i] = page;
                                    initialPageBytes[i] = Math.Max(0, pr.ByteSize);
                                    break;
                                }
                                skippedEmptyRunBytes += Math.Max(0, pr.ByteSize);
                                page.Dispose();
                            }
                        }
                    }
                    else
                    {
                        using var loadCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                        Exception? firstFault = null;
                        int nextRun = -1;
                        var workers = new List<Task>(workerCount);
                        try
                        {
                            for (int w = 0; w < workerCount; w++)
                            {
                                workers.Add(Task.Factory.StartNew(async () =>
                                {
                                    try
                                    {
                                        while (!loadCts.IsCancellationRequested)
                                        {
                                            int i = Interlocked.Increment(ref nextRun);
                                            if (i >= n)
                                            {
                                                break;
                                            }
                                            var run = runs[i];
                                            while (nextPageIdx[i] < run.Count)
                                            {
                                                loadCts.Token.ThrowIfCancellationRequested();
                                                var pr = run[nextPageIdx[i]];
                                                var page = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId).ConfigureAwait(false);
                                                nextPageIdx[i]++;
                                                Interlocked.Increment(ref pagesRead);
                                                if (page.Keys.Count > 0)
                                                {
                                                    initialPages[i] = page;
                                                    initialPageBytes[i] = Math.Max(0, pr.ByteSize);
                                                    break;
                                                }
                                                Interlocked.Add(ref skippedEmptyRunBytes, Math.Max(0, pr.ByteSize));
                                                page.Dispose();
                                            }
                                        }
                                    }
                                    catch (OperationCanceledException) when (loadCts.IsCancellationRequested && !ct.IsCancellationRequested)
                                    {
                                    }
                                    catch (Exception ex)
                                    {
                                        if (ex is not OperationCanceledException || !ct.IsCancellationRequested)
                                        {
                                            Interlocked.CompareExchange(ref firstFault, ex, null);
                                        }
                                        try { loadCts.Cancel(); } catch (ObjectDisposedException) { }
                                        throw;
                                    }
                                }, CancellationToken.None, TaskCreationOptions.None, effectiveScheduler).Unwrap());
                            }
                        }
                        catch
                        {
                            try { loadCts.Cancel(); } catch (ObjectDisposedException) { }
                            if (workers.Count > 0)
                            {
                                try { await Task.WhenAll(workers); } catch { }
                            }
                            throw;
                        }

                        try
                        {
                            await Task.WhenAll(workers);
                        }
                        catch
                        {
                            var fault = Volatile.Read(ref firstFault);
                            if (fault != null)
                            {
                                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(fault);
                            }
                            throw;
                        }
                        ct.ThrowIfCancellationRequested();
                    }
                }

                if (pagesRead > 0)
                {
                    BEpsilonStats.Add(ref BEpsilonStats.BufferPagesRead, pagesRead);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
                }
                merger = new BEpsilonPageMerger(runs, stores, initialPages, initialPageBytes, totalRunSourceBytes, Volatile.Read(ref skippedEmptyRunBytes), nextPageIdx, columnCount, keyCol0, remainingCols, keepZeroWeightTombstones, allocator, effectiveScheduler, maxPrefetchBytes);
            }
            catch
            {
                for (int i = 0; i < n; i++)
                {
                    initialPages[i]?.Dispose();
                    var run = runs[i];
                    for (int j = nextPageIdx[i]; j < run.Count; j++)
                    {
                        var pr = run[j];
                        try
                        {
                            stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                        }
                        catch
                        {
                            // Continue freeing remaining pages; primary exception is rethrown.
                        }
                    }
                    run.Clear();
                }
                throw;
            }
            finally
            {
                if (workerBudget != null && extraAcquired > 0)
                {
                    workerBudget.Release(extraAcquired);
                }
            }

            try
            {
                ct.ThrowIfCancellationRequested();
                merger.StartInitialRunBatchPrefetches();
                return merger;
            }
            catch
            {
                await merger.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        private unsafe void InitCursorKey0(ref PageCursor cur)
        {
            Column? concrete = null;
            nint offsetsPtr = 0;
            var col0 = cur.Batch.Columns[_keyCol0];
            if (col0 is Column directCol)
            {
                concrete = directCol;
            }
            else if (col0 is ColumnWithOffset view &&
                     view.InnerColumn is Column innerCol &&
                     !view.HasNullOffsets_ReadOnly())
            {
                concrete = innerCol;
                offsetsPtr = (nint)view.Offsets.GetPointer_Unsafe();
            }

            if (concrete != null &&
                concrete.TryGetNonNullIntegerPointer_Unsafe(out void* ptr, out byte width))
            {
                cur.Key0IsInt64 = true;
                cur.Key0IntPtr = (nint)ptr;
                cur.Key0OffsetsPtr = offsetsPtr;
                cur.Key0IntWidth = width;
                int actualRow = offsetsPtr != 0 ? ((int*)offsetsPtr)[cur.RowIndex] : cur.RowIndex;
                cur.Key0Int64 = IntegerList.ReadSignedAt(ptr, width, actualRow);
            }
            else
            {
                cur.Key0IntPtr = 0;
                cur.Key0OffsetsPtr = 0;
                cur.Key0IntWidth = 0;
                col0.GetValueAt(cur.RowIndex, cur.Key0, default);
                if (cur.Key0.Type == ArrowTypeId.Int64)
                {
                    cur.Key0IsInt64 = true;
                    cur.Key0Int64 = cur.Key0.AsLong;
                }
                else
                {
                    cur.Key0IsInt64 = false;
                }
            }

            if (_keyCol1 >= 0)
            {
                Column? concrete1 = null;
                nint offsetsPtr1 = 0;
                var col1 = cur.Batch.Columns[_keyCol1];
                if (col1 is Column directCol1)
                {
                    concrete1 = directCol1;
                }
                else if (col1 is ColumnWithOffset view1 &&
                         view1.InnerColumn is Column innerCol1 &&
                         !view1.HasNullOffsets_ReadOnly())
                {
                    concrete1 = innerCol1;
                    offsetsPtr1 = (nint)view1.Offsets.GetPointer_Unsafe();
                }

                if (concrete1 != null &&
                    concrete1.TryGetNonNullIntegerPointer_Unsafe(out void* ptr1, out byte width1))
                {
                    cur.Key1IsInt64 = true;
                    cur.Key1IntPtr = (nint)ptr1;
                    cur.Key1OffsetsPtr = offsetsPtr1;
                    cur.Key1IntWidth = width1;
                    int actualRow1 = offsetsPtr1 != 0 ? ((int*)offsetsPtr1)[cur.RowIndex] : cur.RowIndex;
                    cur.Key1Int64 = IntegerList.ReadSignedAt(ptr1, width1, actualRow1);
                }
                else
                {
                    cur.Key1IsInt64 = false;
                    cur.Key1IntPtr = 0;
                    cur.Key1OffsetsPtr = 0;
                    cur.Key1IntWidth = 0;
                }
            }
            else
            {
                cur.Key1IsInt64 = false;
                cur.Key1IntPtr = 0;
                cur.Key1OffsetsPtr = 0;
                cur.Key1IntWidth = 0;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private unsafe void RefreshCursorKey0(ref PageCursor cur)
        {
            if (cur.Key1IntPtr != 0)
            {
                int actualRow1 = cur.Key1OffsetsPtr != 0 ? ((int*)cur.Key1OffsetsPtr)[cur.RowIndex] : cur.RowIndex;
                cur.Key1Int64 = IntegerList.ReadSignedAt((void*)cur.Key1IntPtr, cur.Key1IntWidth, actualRow1);
            }
            if (cur.Key0IntPtr != 0)
            {
                int actualRow = cur.Key0OffsetsPtr != 0 ? ((int*)cur.Key0OffsetsPtr)[cur.RowIndex] : cur.RowIndex;
                cur.Key0Int64 = IntegerList.ReadSignedAt((void*)cur.Key0IntPtr, cur.Key0IntWidth, actualRow);
                return;
            }
            cur.Batch.Columns[_keyCol0].GetValueAt(cur.RowIndex, cur.Key0, default);
            if (cur.Key0.Type == ArrowTypeId.Int64)
            {
                cur.Key0IsInt64 = true;
                cur.Key0Int64 = cur.Key0.AsLong;
            }
            else
            {
                cur.Key0IsInt64 = false;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int CompareCursors(int aIdx, int bIdx)
        {
            ref var a = ref _cursors[aIdx];
            ref var b = ref _cursors[bIdx];
            if (a.Exhausted) return b.Exhausted ? 0 : 1;
            if (b.Exhausted) return -1;

            int cmp;
            if (a.Key0IsInt64 && b.Key0IsInt64)
            {
                long ka = a.Key0Int64;
                long kb = b.Key0Int64;
                if (ka != kb) return ka < kb ? -1 : 1;
            }
            else
            {
                if (a.Key0IsInt64) a.Batch.Columns[_keyCol0].GetValueAt(a.RowIndex, a.Key0, default);
                if (b.Key0IsInt64) b.Batch.Columns[_keyCol0].GetValueAt(b.RowIndex, b.Key0, default);
                cmp = DataValueComparer.CompareTo(a.Key0, b.Key0);
                if (cmp != 0) return cmp;
            }

            int startCol = 0;
            if (a.Key1IsInt64 && b.Key1IsInt64)
            {
                long k1a = a.Key1Int64;
                long k1b = b.Key1Int64;
                if (k1a != k1b) return k1a < k1b ? -1 : 1;
                startCol = 1;
            }

            var aCols = a.Batch.Columns;
            var bCols = b.Batch.Columns;
            int aRow = a.RowIndex;
            int bRow = b.RowIndex;
            for (int i = startCol; i < _remainingCols.Length; i++)
            {
                int col = _remainingCols[i];
                aCols[col].GetValueAt(aRow, _valA, default);
                bCols[col].GetValueAt(bRow, _valB, default);
                cmp = DataValueComparer.CompareTo(_valA, _valB);
                if (cmp != 0) return cmp;
            }
            return 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool EqualRemaining(EventBatchData aBatch, int aRow, EventBatchData bBatch, int bRow, int startCol = 0)
        {
            var aCols = aBatch.Columns;
            var bCols = bBatch.Columns;
            for (int i = startCol; i < _remainingCols.Length; i++)
            {
                int col = _remainingCols[i];
                aCols[col].GetValueAt(aRow, _valA, default);
                bCols[col].GetValueAt(bRow, _valB, default);
                if (DataValueComparer.CompareTo(_valA, _valB) != 0)
                {
                    return false;
                }
            }
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool KeysEqualForAlignment(
            EventBatchData aBatch,
            int aRow,
            EventBatchData bBatch,
            int bRow,
            IReadOnlyList<int> alignKeyOrder)
        {
            var aCols = aBatch.Columns;
            var bCols = bBatch.Columns;
            for (int i = 0; i < alignKeyOrder.Count; i++)
            {
                int col = alignKeyOrder[i];
                aCols[col].GetValueAt(aRow, _valA, default);
                bCols[col].GetValueAt(bRow, _valB, default);
                if (DataValueComparer.CompareTo(_valA, _valB) != 0)
                {
                    return false;
                }
            }
            return true;
        }

        private unsafe void BuildTree()
        {
            int* tree = (int*)_treePtr;
            for (int i = 0; i < _leafBase; i++)
            {
                tree[_leafBase + i] = (i < _cursorCount && !_cursors[i].Exhausted) ? i : -1;
            }

            for (int node = _leafBase - 1; node >= 1; node--)
            {
                int left = tree[node * 2];
                int right = tree[node * 2 + 1];
                if (left < 0) tree[node] = right;
                else if (right < 0) tree[node] = left;
                else tree[node] = CompareCursors(left, right) <= 0 ? left : right;
            }
            tree[0] = tree[1];
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private unsafe void ReplayFrom(int cursorIdx)
        {
            int* tree = (int*)_treePtr;
            int pos = _leafBase + cursorIdx;
            tree[pos] = _cursors[cursorIdx].Exhausted ? -1 : cursorIdx;
            pos >>= 1;
            while (pos >= 1)
            {
                int left = tree[pos * 2];
                int right = tree[pos * 2 + 1];
                if (left < 0) tree[pos] = right;
                else if (right < 0) tree[pos] = left;
                else tree[pos] = CompareCursors(left, right) <= 0 ? left : right;
                pos >>= 1;
            }
            tree[0] = tree[1];
        }

        private unsafe void EnsurePickBuffers(int needed)
        {
            if (_pickCapacity < needed)
            {
                if (!_pickBatchIdsMem.IsNull) { _allocator.Free(ref _pickBatchIdsMem); _pickBatchIdsPtr = 0; }
                if (!_pickRowIndicesMem.IsNull) { _allocator.Free(ref _pickRowIndicesMem); _pickRowIndicesPtr = 0; }
                if (!_pickWeightsMem.IsNull) { _allocator.Free(ref _pickWeightsMem); _pickWeightsPtr = 0; }
                _pickCapacity = 0;
                int bytes = checked(needed * sizeof(int));
                _pickBatchIdsMem = _allocator.AllocateMemory(bytes);
                _pickRowIndicesMem = _allocator.AllocateMemory(bytes);
                _pickWeightsMem = _allocator.AllocateMemory(bytes);
                _pickBatchIdsPtr = (nint)_pickBatchIdsMem.Pointer;
                _pickRowIndicesPtr = (nint)_pickRowIndicesMem.Pointer;
                _pickWeightsPtr = (nint)_pickWeightsMem.Pointer;
                _pickCapacity = needed;
            }
        }

        private unsafe void PullSingleFoldedRow(ref int pickCount, ref long canceled)
        {
            int* tree = (int*)_treePtr;
            int winIdx = tree[0];
            ref var win = ref _cursors[winIdx];
            int winPos = win.Pos;
            int winRow = win.RowIndex;
            var winBatch = win.Batch;
            int sumWeight = win.PermWeights != null ? win.PermWeights[winPos] : win.DiskWeights!.Get(winRow).Value;
            bool key0IsInt64 = win.Key0IsInt64;
            long key0Int64 = win.Key0Int64;
            bool key1IsInt64 = win.Key1IsInt64;
            long key1Int64 = win.Key1Int64;
            if (!key0IsInt64)
            {
                winBatch.Columns[_keyCol0].GetValueAt(winRow, _savedKey0, default);
            }

            win.Pos++;
            if (win.Pos < win.EndPos)
            {
                win.RowIndex = win.PermIdx != null ? win.PermIdx[win.Pos] : win.Pos;
                RefreshCursorKey0(ref win);
            }
            else
            {
                win.Exhausted = true;
                _activeCount--;
                if (_cursorSourceBytes != null && (uint)winIdx < (uint)_cursorSourceBytes.Length)
                {
                    _exhaustedSourceBytes += _cursorSourceBytes[winIdx];
                }
            }
            ReplayFrom(winIdx);

            int duplicates = 0;
            while (tree[0] >= 0)
            {
                int nextIdx = tree[0];
                ref var next = ref _cursors[nextIdx];
                bool key0Eq;
                if (key0IsInt64 && next.Key0IsInt64)
                {
                    key0Eq = key0Int64 == next.Key0Int64;
                }
                else
                {
                    if (key0IsInt64)
                    {
                        winBatch.Columns[_keyCol0].GetValueAt(winRow, _savedKey0, default);
                        key0IsInt64 = false;
                    }
                    if (next.Key0IsInt64)
                    {
                        next.Batch.Columns[_keyCol0].GetValueAt(next.RowIndex, next.Key0, default);
                    }
                    key0Eq = DataValueComparer.CompareTo(_savedKey0, next.Key0) == 0;
                }
                if (!key0Eq)
                {
                    break;
                }
                bool eq;
                if (key1IsInt64 && next.Key1IsInt64)
                {
                    eq = key1Int64 == next.Key1Int64 && EqualRemaining(winBatch, winRow, next.Batch, next.RowIndex, startCol: 1);
                }
                else
                {
                    eq = EqualRemaining(winBatch, winRow, next.Batch, next.RowIndex, startCol: 0);
                }
                if (!eq)
                {
                    break;
                }

                sumWeight += next.PermWeights != null ? next.PermWeights[next.Pos] : next.DiskWeights!.Get(next.RowIndex).Value;
                duplicates++;
                next.Pos++;
                if (next.Pos < next.EndPos)
                {
                    next.RowIndex = next.PermIdx != null ? next.PermIdx[next.Pos] : next.Pos;
                    RefreshCursorKey0(ref next);
                }
                else
                {
                    next.Exhausted = true;
                    _activeCount--;
                    if (_cursorSourceBytes != null && (uint)nextIdx < (uint)_cursorSourceBytes.Length)
                    {
                        _exhaustedSourceBytes += _cursorSourceBytes[nextIdx];
                    }
                }
                ReplayFrom(nextIdx);
            }

            if (sumWeight != 0 || _keepZeroWeightTombstones)
            {
                ((int*)_pickBatchIdsPtr)[pickCount] = winIdx;
                ((int*)_pickRowIndicesPtr)[pickCount] = winRow;
                ((int*)_pickWeightsPtr)[pickCount] = sumWeight;
                pickCount++;
                canceled += duplicates;
            }
            else
            {
                canceled += duplicates + 1;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ref readonly BatchRowSizer GetPageBatchSizer(int batchSlot)
        {
            var sizers = _pageBatchSizers ??= new BatchRowSizer[_pageBatches.Length];
            ref var sizer = ref sizers[batchSlot];
            if (sizer.BaseRowBytes == 0)
            {
                int pageCount = _pages?.Count ?? 0;
                if (batchSlot >= pageCount && _memSlices != null)
                {
                    var cached = _memSlices[batchSlot - pageCount].Entry.CachedRowSizer;
                    sizer = cached ?? BatchRowSizer.Create(_pageBatches[batchSlot], _columnCount);
                }
                else
                {
                    sizer = BatchRowSizer.Create(_pageBatches[batchSlot], _columnCount);
                }
            }
            return ref sizer;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ref readonly BatchRowSizer GetStreamingBatchSizer(int batchSlot)
        {
            var batch = _chunkBatches![batchSlot];
            var sizers = _chunkBatchSizers;
            if (sizers == null || batchSlot >= sizers.Length)
            {
                int newLen = Math.Max(batchSlot + 1, sizers != null ? sizers.Length * 2 : Math.Max(8, _chunkBatches.Count));
                Array.Resize(ref sizers, newLen);
                _chunkBatchSizers = sizers;
            }
            ref var entry = ref sizers[batchSlot];
            if (!ReferenceEquals(entry.Batch, batch))
            {
                entry = (batch, BatchRowSizer.Create(batch, _columnCount));
            }
            return ref entry.Sizer;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private long PreviewStreamingAdd(
            ref PageByteTracker pageBytes, int nextCount, int batchSlot, int row,
            out long nextBaseRow, out long nextVar, out long nextMaxFixedSum, out long nextCollectionBytesSum,
            out bool needsMerge, out bool collectionNeedsMerge)
        {
            ref readonly var sizer = ref GetStreamingBatchSizer(batchSlot);
            return pageBytes.PreviewAdd(nextCount, batchSlot, in sizer, row,
                out nextBaseRow, out nextVar, out nextMaxFixedSum, out nextCollectionBytesSum, out needsMerge, out collectionNeedsMerge);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CommitStreamingAdd(
            ref PageByteTracker pageBytes, int batchSlot, int row,
            long nextBaseRow, long nextVar, long nextMaxFixedSum, long nextCollectionBytesSum,
            bool needsMerge, bool collectionNeedsMerge)
        {
            ref readonly var sizer = ref GetStreamingBatchSizer(batchSlot);
            pageBytes.CommitAdd(batchSlot, in sizer, row,
                nextBaseRow, nextVar, nextMaxFixedSum, nextCollectionBytesSum, needsMerge, collectionNeedsMerge);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void AddStreamingRow(ref PageByteTracker pageBytes, int nextCount, int batchSlot, int row)
        {
            ref readonly var sizer = ref GetStreamingBatchSizer(batchSlot);
            pageBytes.AddRow(nextCount, batchSlot, in sizer, row);
        }

        private unsafe void PullPickedRows(
            int targetRows,
            bool alignChunksToKeyOrder,
            IReadOnlyList<int>? alignKeyOrder,
            out int pickCount,
            out long canceled,
            out bool lastGroupContinues,
            int maxPageBytes = 0)
        {
            int* tree = (int*)_treePtr;
            bool doAlign = alignChunksToKeyOrder && alignKeyOrder != null && alignKeyOrder.Count > 0;
            int maxRows = doAlign
                ? Math.Min((int.MaxValue - 1) / 2, targetRows) * 2
                : targetRows;
            EnsurePickBuffers(doAlign ? maxRows + 1 : maxRows);
            pickCount = 0;
            canceled = 0;
            lastGroupContinues = false;
            PageByteTracker pageBytes = maxPageBytes > 0
                ? new PageByteTracker(
                    _pageMaxFixedWidths ??= new int[_columnCount],
                    _pageColTypes ??= new ArrowTypeId[_columnCount],
                    _pageStructStates,
                    _pageCollectionStates,
                    _pageSeenBatchesExtra)
                : default;

            if (_hasCarriedRow)
            {
                SetPick(0, _carriedBatchSlot, _carriedRowIndex, _carriedWeight);
                pickCount = 1;
                _hasCarriedRow = false;
                if (maxPageBytes > 0)
                {
                    ref readonly var carriedSizer = ref GetPageBatchSizer(_carriedBatchSlot);
                    pageBytes.AddRow(1, _carriedBatchSlot, in carriedSizer, _carriedRowIndex);
                }
            }

            while (pickCount < targetRows && tree[0] >= 0)
            {
                bool preChecked = false;
                int preBatchSlot = -1;
                int preRowIndex = 0;
                long preNonInt = 0;
                long preVar = 0;
                long preMaxIntSum = 0;
                long preCollectionBytesSum = 0;
                bool preWidensInt = false;
                bool preCollectionMerge = false;
                if (maxPageBytes > 0 && pickCount > 0)
                {
                    if (pageBytes.ProjectedBytes(pickCount) >= maxPageBytes)
                    {
                        break;
                    }
                    preBatchSlot = tree[0];
                    preRowIndex = _cursors[preBatchSlot].RowIndex;
                    ref readonly var preSizer = ref GetPageBatchSizer(preBatchSlot);
                    long projected = pageBytes.PreviewAdd(
                        pickCount + 1,
                        preBatchSlot,
                        in preSizer,
                        preRowIndex,
                        out preNonInt,
                        out preVar,
                        out preMaxIntSum,
                        out preCollectionBytesSum,
                        out preWidensInt,
                        out preCollectionMerge);
                    if (projected > maxPageBytes)
                    {
                        break;
                    }
                    preChecked = true;
                }
                int prevPickCount = pickCount;
                PullSingleFoldedRow(ref pickCount, ref canceled);
                if (maxPageBytes > 0 && pickCount > prevPickCount)
                {
                    if (preChecked)
                    {
                        pageBytes.CommitAdd(
                            preBatchSlot,
                            in _pageBatchSizers![preBatchSlot],
                            preRowIndex,
                            preNonInt,
                            preVar,
                            preMaxIntSum,
                            preCollectionBytesSum,
                            preWidensInt,
                            preCollectionMerge);
                    }
                    else
                    {
                        int last = pickCount - 1;
                        int lastSlot = ((int*)_pickBatchIdsPtr)[last];
                        ref readonly var lastSizer = ref GetPageBatchSizer(lastSlot);
                        pageBytes.AddRow(pickCount, lastSlot, in lastSizer, ((int*)_pickRowIndicesPtr)[last]);
                    }
                }
            }
            if (doAlign &&
                pickCount > 0 &&
                tree[0] >= 0)
            {
                var lastBatch = _pageBatches[((int*)_pickBatchIdsPtr)[pickCount - 1]];
                int lastRow = ((int*)_pickRowIndicesPtr)[pickCount - 1];
                long maxAlignBytes = maxPageBytes > 0 ? Math.Min((long)int.MaxValue, (long)maxPageBytes * 2L) : 0;

                while (tree[0] >= 0)
                {
                    int nextCursor = tree[0];
                    ref var next = ref _cursors[nextCursor];
                    if (!KeysEqualForAlignment(lastBatch, lastRow, next.Batch, next.RowIndex, alignKeyOrder!))
                    {
                        break;
                    }
                    bool exceedsLimit = pickCount >= maxRows;
                    int preBatchSlot = -1;
                    int preRowIndex = 0;
                    long preNonInt = 0, preVar = 0, preMaxIntSum = 0, preCollectionBytesSum = 0;
                    bool preWidensInt = false, preCollectionMerge = false;
                    if (!exceedsLimit && maxAlignBytes > 0)
                    {
                        if (pageBytes.ProjectedBytes(pickCount) >= maxAlignBytes)
                        {
                            exceedsLimit = true;
                        }
                        else
                        {
                            preBatchSlot = nextCursor;
                            preRowIndex = next.RowIndex;
                            ref readonly var preSizer = ref GetPageBatchSizer(preBatchSlot);
                            long projected = pageBytes.PreviewAdd(
                                pickCount + 1, preBatchSlot, in preSizer, preRowIndex,
                                out preNonInt, out preVar, out preMaxIntSum, out preCollectionBytesSum,
                                out preWidensInt, out preCollectionMerge);
                            if (projected > maxAlignBytes) exceedsLimit = true;
                        }
                    }
                    if (exceedsLimit)
                    {
                        int beforePick = pickCount;
                        PullSingleFoldedRow(ref pickCount, ref canceled);
                        if (pickCount > beforePick)
                        {
                            _carriedBatchSlot = ((int*)_pickBatchIdsPtr)[beforePick];
                            _carriedRowIndex = ((int*)_pickRowIndicesPtr)[beforePick];
                            _carriedWeight = ((int*)_pickWeightsPtr)[beforePick];
                            _hasCarriedRow = true;
                            pickCount = beforePick;
                            lastGroupContinues = true;
                            break;
                        }
                        continue;
                    }
                    int prevPick = pickCount;
                    PullSingleFoldedRow(ref pickCount, ref canceled);
                    if (maxAlignBytes > 0 && pickCount > prevPick)
                    {
                        pageBytes.CommitAdd(preBatchSlot, in _pageBatchSizers![preBatchSlot], preRowIndex,
                            preNonInt, preVar, preMaxIntSum, preCollectionBytesSum, preWidensInt, preCollectionMerge);
                    }
                }
            }
            if (maxPageBytes > 0)
            {
                if (pageBytes.StructStates != null)
                {
                    _pageStructStates = pageBytes.StructStates;
                }
                if (pageBytes.CollectionStates != null)
                {
                    _pageCollectionStates = pageBytes.CollectionStates;
                }
                if (pageBytes.SeenBatchesExtra != null)
                {
                    _pageSeenBatchesExtra = pageBytes.SeenBatchesExtra;
                }
            }
        }

        public unsafe BEpsilonChunkResult ReadNextChunk(
            int targetRows,
            bool alignChunksToKeyOrder = false,
            IReadOnlyList<int>? alignKeyOrder = null,
            int maxPageBytes = 0)
        {
            int* tree = (int*)_treePtr;
            if (!_hasCarriedRow && (_activeCount == 0 || tree[0] < 0))
            {
                return new BEpsilonChunkResult(null, 0, false);
            }

            long tEmit = Stopwatch.GetTimestamp();

            // Single active contiguous disk page fast-path: zero comparisons, direct range slice.
            if (!_hasCarriedRow && _activeCount == 1 && _cursors[tree[0]].PermIdx == null)
            {
                int winIdx = tree[0];
                ref var win = ref _cursors[winIdx];
                int remaining = win.EndPos - win.Pos;
                if (remaining <= 0)
                {
                    return new BEpsilonChunkResult(null, 0, false);
                }
                long weightBytes = (long)remaining * sizeof(int);
                bool fitsFastPath = maxPageBytes <= 0 ||
                    win.Batch.GetByteSize() + weightBytes <= maxPageBytes ||
                    (win.Pos > 0 && win.Batch.GetByteSize(win.Pos, win.EndPos - 1) + weightBytes <= maxPageBytes);
                if (fitsFastPath)
                {
                    int avail = Math.Min(targetRows, remaining);
                    bool lastGroupContinues = false;
                    if (alignChunksToKeyOrder &&
                        alignKeyOrder != null &&
                        alignKeyOrder.Count > 0 &&
                        avail < remaining)
                    {
                        int maxAvail = Math.Min(remaining, Math.Min(int.MaxValue / 2, targetRows) * 2);
                        int lastIdx = win.Pos + avail - 1;
                        while (avail < maxAvail &&
                               KeysEqualForAlignment(win.Batch, lastIdx, win.Batch, win.Pos + avail, alignKeyOrder))
                        {
                            avail++;
                        }
                        if (avail < remaining &&
                            KeysEqualForAlignment(win.Batch, lastIdx, win.Batch, win.Pos + avail, alignKeyOrder))
                        {
                            lastGroupContinues = true;
                        }
                    }

                    int startRow = win.Pos;
                    win.Pos += avail;
                    win.RowIndex = win.Pos;
                    if (win.Pos >= win.EndPos)
                    {
                        win.Exhausted = true;
                        if (_cursorSourceBytes != null && winIdx < _cursorSourceBytes.Length)
                        {
                            _exhaustedSourceBytes += _cursorSourceBytes[winIdx];
                        }
                        _activeCount--;
                        tree[0] = -1;
                    }

                    var outCols = new IColumn[_columnCount];
                    PrimitiveList<int>? outWeights = null;
                    PrimitiveList<uint>? outIters = null;
                    try
                    {
                        var srcCols = win.Batch.Columns;
                        for (int c = 0; c < _columnCount; c++)
                        {
                            var col = Column.Create(_allocator);
                            outCols[c] = col;
                            col.InsertRangeFrom(0, srcCols[c], startRow, avail);
                        }
                        outWeights = new PrimitiveList<int>(_allocator, avail);
                        outWeights.MoveAtIndex(0, avail);
                        var dstW = outWeights.Span.Slice(0, avail);
                        for (int k = 0; k < avail; k++)
                        {
                            dstW[k] = win.DiskWeights!.Get(startRow + k).Value;
                        }
                        outIters = new PrimitiveList<uint>(_allocator, avail);
                        outIters.InsertStaticRange(0, 0u, avail);
                    }
                    catch
                    {
                        for (int c = 0; c < _columnCount; c++) outCols[c]?.Dispose();
                        outWeights?.Dispose();
                        outIters?.Dispose();
                        throw;
                    }
                    BEpsilonStats.Add(ref BEpsilonStats.EmitTicks, Stopwatch.GetTimestamp() - tEmit);
                    var fastChunk = new EventBatchWeighted(outWeights, outIters, new EventBatchData(outCols));
                    fastChunk.Rent(1);
                    return new BEpsilonChunkResult(fastChunk, 0, lastGroupContinues);
                }
            }

            PullPickedRows(targetRows, alignChunksToKeyOrder, alignKeyOrder, out int pickCount, out long canceled, out bool continues, maxPageBytes);

            if (pickCount == 0)
            {
                BEpsilonStats.Add(ref BEpsilonStats.EmitTicks, Stopwatch.GetTimestamp() - tEmit);
                return new BEpsilonChunkResult(null, canceled, false);
            }

            var cols = new IColumn[_columnCount];
            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iters = null;
            try
            {
                weights = new PrimitiveList<int>(_allocator, pickCount);
                weights.MoveAtIndex(0, pickCount);
                GatherAndCopyPicked(_pageBatches, pickCount, cols, weights.Span.Slice(0, pickCount));
                iters = new PrimitiveList<uint>(_allocator, pickCount);
                iters.InsertStaticRange(0, 0u, pickCount);
            }
            catch
            {
                for (int c = 0; c < _columnCount; c++) cols[c]?.Dispose();
                weights?.Dispose();
                iters?.Dispose();
                throw;
            }

            BEpsilonStats.Add(ref BEpsilonStats.EmitTicks, Stopwatch.GetTimestamp() - tEmit);
            var chunk = new EventBatchWeighted(weights, iters, new EventBatchData(cols));
            chunk.Rent(1);
            return new BEpsilonChunkResult(chunk, canceled, continues);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryAdvanceStreamingInCurrentPage(int cursorIdx)
        {
            int nextPos = _cursors[cursorIdx].Pos + 1;
            if (nextPos >= _cursors[cursorIdx].EndPos)
            {
                return false;
            }
            ref var c = ref _cursors[cursorIdx];
            c.Pos = nextPos;
            c.RowIndex = nextPos;
            if (c.EndPos >= 64 && nextPos == (c.EndPos >> 1))
            {
                StartRunPrefetch(cursorIdx);
            }
            RefreshCursorKey0(ref c);
            ReplayFrom(cursorIdx);
            return true;
        }

        private Stack<int>? _freeChunkBatchSlots;

        private void ReplaceChunkBatchSlot(int cursorIdx, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> nextPage, int reuseSlot)
        {
            _runCurrentPages![cursorIdx] = nextPage;
            var batch = nextPage.Keys._data;
            int newSlot;
            if (reuseSlot >= 0 && reuseSlot < _chunkBatches!.Count)
            {
                _chunkBatches[reuseSlot] = batch;
                newSlot = reuseSlot;
            }
            else if (_freeChunkBatchSlots != null && _freeChunkBatchSlots.Count > 0)
            {
                newSlot = _freeChunkBatchSlots.Pop();
                if (newSlot >= 0 && newSlot < _chunkBatches!.Count)
                {
                    _chunkBatches[newSlot] = batch;
                }
                else
                {
                    newSlot = _chunkBatches!.Count;
                    _chunkBatches.Add(batch);
                }
            }
            else
            {
                newSlot = _chunkBatches!.Count;
                _chunkBatches.Add(batch);
            }
            if (_chunkBatchSizers != null && (uint)newSlot < (uint)_chunkBatchSizers.Length)
            {
                _chunkBatchSizers[newSlot] = default;
            }
            ref var c = ref _cursors[cursorIdx];
            c.Batch = batch;
            c.BatchSlot = newSlot;
            c.DiskWeights = nextPage.Values;
            c.Pos = 0;
            c.EndPos = nextPage.Keys.Count;
            c.RowIndex = 0;
            c.Exhausted = false;
            c.LastPickChunkEpoch = 0;
            InitCursorKey0(ref c);
            if (_wavePrefetch != null && _runNextPageIdx![cursorIdx] < _runs![cursorIdx].Count)
            {
                RecordWaveLastKey0(cursorIdx, ref c);
                if (_wavePrefetch.RunState[cursorIdx] == 0)
                {
                    _wavePrefetch.RunState[cursorIdx] = 1;
                    _wavePrefetch.PushHeap(cursorIdx);
                }
            }
            ReplayFrom(cursorIdx);
        }

        private void ClearDisposedChunkBatchSlot(int deadSlot)
        {
            if (deadSlot < 0 || _chunkBatches == null || deadSlot >= _chunkBatches.Count)
            {
                return;
            }
            // Leave disposed slots null during streaming so accidental reads fail fast and no borrowed aliases can go stale.
            _chunkBatches[deadSlot] = null!;
            _chunkBatchesDirty = true;
            (_freeChunkBatchSlots ??= new Stack<int>(8)).Push(deadSlot);
        }

        private void FillFreeChunkBatchSlotsForGather()
        {
            if (_chunkBatches == null || _freeChunkBatchSlots == null || _freeChunkBatchSlots.Count == 0)
            {
                return;
            }
            // Column.AppendGatheredFromBatches inspects every slot in _chunkBatches[0..Count-1].
            // Fill free slots once right before gathering with a batch guaranteed live and referenced by the picks.
            _chunkBatchesDirty = true;
            var liveBatch = _chunkBatches[GetPick(0).BatchId];
            while (_freeChunkBatchSlots.Count > 0)
            {
                int freeSlot = _freeChunkBatchSlots.Pop();
                if ((uint)freeSlot < (uint)_chunkBatches.Count)
                {
                    if (_chunkBatches[freeSlot] != null)
                    {
                        throw new InvalidOperationException($"Free chunk batch slot {freeSlot} was unexpectedly occupied.");
                    }
                    _chunkBatches[freeSlot] = liveBatch;
                }
            }
        }

        private async ValueTask AdvanceStreamingCursorAsync(int cursorIdx, bool keepPageForCurrentWinner, CancellationToken ct)
        {
            if (TryAdvanceStreamingInCurrentPage(cursorIdx))
            {
                return;
            }
            ct.ThrowIfCancellationRequested();

            int oldBatchSlot = _cursors[cursorIdx].BatchSlot;
            bool disposedDirectly = false;
            if (_wavePrefetch != null)
            {
                if (_wavePrefetch.RunState[cursorIdx] == 1)
                {
                    _wavePrefetch.RemoveHeap(cursorIdx);
                    _wavePrefetch.RunState[cursorIdx] = 0;
                }
                ClearFallbackKey(_wavePrefetch.LastKey0Fallback[cursorIdx]);
            }
            var oldPage = _runCurrentPages![cursorIdx];
            if (oldPage.HasValue)
            {
                _runCurrentPages[cursorIdx] = null;
                long oldPageBytes = _runCurrentPageBytes![cursorIdx];
                _runCurrentPageBytes[cursorIdx] = 0;
                _exhaustedSourceBytes += oldPageBytes;
                if (_cursors[cursorIdx].LastPickChunkEpoch == _chunkEpoch || keepPageForCurrentWinner)
                {
                    _retiredPages!.Add(oldPage.Value);
                    _retiredPageBytes!.Add(oldPageBytes);
                }
                else
                {
                    oldPage.Value.Dispose();
                    disposedDirectly = true;
                    if (oldBatchSlot >= 0 && oldBatchSlot < _chunkBatches!.Count)
                    {
                        _chunkBatches[oldBatchSlot] = null!;
                    }
                }
            }

            var run = _runs![cursorIdx];
            var waveState = _wavePrefetch;
            if (waveState != null)
            {
                while (true)
                {
                    if (waveState.ReadyPages[cursorIdx].HasValue)
                    {
                        var nextPage = waveState.ReadyPages[cursorIdx]!.Value;
                        waveState.ReadyPages[cursorIdx] = null;
                        long nextPageBytes = waveState.ReadyBytes[cursorIdx];
                        waveState.ReadyBytes[cursorIdx] = 0;
                        waveState.ReadyEstimatedBytes = Math.Max(0, waveState.ReadyEstimatedBytes - waveState.ReadyEstBytes[cursorIdx]);
                        waveState.ReadyEstBytes[cursorIdx] = 0;
                        waveState.ReadyCount--;
                        waveState.RunState[cursorIdx] = 0;

                        if (nextPage.Keys.Count == 0)
                        {
                            _exhaustedSourceBytes += nextPageBytes;
                            nextPage.Dispose();
                            if (_runNextPageIdx![cursorIdx] < run.Count)
                            {
                                continue;
                            }
                            break;
                        }

                        _runCurrentPageBytes![cursorIdx] = nextPageBytes;
                        ReplaceChunkBatchSlot(cursorIdx, nextPage, disposedDirectly ? oldBatchSlot : -1);
                        if (waveState.InFlightTask != null && waveState.InFlightTask.IsCompleted)
                        {
                            await HarvestWaveInFlightAsync(waveState, ct);
                        }
                        if (waveState.InFlightTask == null && waveState.ReadyCount <= WavePrefetchMaxBufferedPages - WavePrefetchBatchSize)
                        {
                            StartWavePrefetch();
                        }
                        return;
                    }

                    // Do not block on an unrelated in-flight wave when this cursor is not in flight and has no remaining pages.
                    if (waveState.RunState[cursorIdx] != 2 && _runNextPageIdx![cursorIdx] >= run.Count)
                    {
                        break;
                    }

                    if (waveState.InFlightTask != null)
                    {
                        await HarvestWaveInFlightAsync(waveState, ct);
                        if (waveState.ReadyPages[cursorIdx].HasValue &&
                            waveState.InFlightTask == null &&
                            waveState.ReadyCount <= WavePrefetchMaxBufferedPages - WavePrefetchBatchSize)
                        {
                            StartWavePrefetch();
                        }
                        continue;
                    }

                    if (_runNextPageIdx![cursorIdx] < run.Count)
                    {
                        ct.ThrowIfCancellationRequested();
                        StartWavePrefetch(urgentCursorIdx: cursorIdx);
                        continue;
                    }

                    break;
                }

                if (disposedDirectly)
                {
                    ClearDisposedChunkBatchSlot(oldBatchSlot);
                }
                MarkStreamingCursorExhausted(cursorIdx);
                return;
            }
            var batchState = _runBatchPrefetches != null ? _runBatchPrefetches[cursorIdx] : null;
            if (batchState != null)
            {
                while (true)
                {
                    if (batchState.ReadyIndex < batchState.ReadyCount)
                    {
                        int rIdx = batchState.ReadyIndex++;
                        var nextPage = batchState.ReadyPages[rIdx]!.Value;
                        batchState.ReadyPages[rIdx] = null;
                        long nextPageBytes = batchState.ReadyBytes[rIdx];
                        batchState.ReadyBytes[rIdx] = 0;
                        _batchPrefetchBufferedBytes = Math.Max(0, _batchPrefetchBufferedBytes - batchState.ReadyEstBytes[rIdx]);
                        batchState.ReadyEstBytes[rIdx] = 0;

                        int remainingReady = batchState.ReadyCount - batchState.ReadyIndex;
                        int kickCount = batchState.InFlightPages.Length - remainingReady;
                        bool shouldKickNextBatch = batchState.InFlightTask == null &&
                            remainingReady <= batchState.InFlightPages.Length / 2 &&
                            _runNextPageIdx![cursorIdx] < run.Count &&
                            (kickCount >= 2 || _runNextPageIdx[cursorIdx] + 1 >= run.Count);

                        if (nextPage.Keys.Count == 0)
                        {
                            _exhaustedSourceBytes += nextPageBytes;
                            nextPage.Dispose();
                            if (shouldKickNextBatch)
                            {
                                StartRunBatchPrefetch(cursorIdx);
                            }
                            continue;
                        }

                        // Transfer page ownership to the cursor before launching the next prefetch batch.
                        _runCurrentPageBytes![cursorIdx] = nextPageBytes;
                        ReplaceChunkBatchSlot(cursorIdx, nextPage, disposedDirectly ? oldBatchSlot : -1);
                        if (shouldKickNextBatch)
                        {
                            StartRunBatchPrefetch(cursorIdx);
                        }
                        return;
                    }

                    if (batchState.InFlightTask != null)
                    {
                        // Keep InFlightTask owned by batchState until WaitAsync succeeds so cancellation never detaches it.
                        if (batchState.InFlightTask.IsCompleted)
                        {
                            var completedTask = batchState.InFlightTask;
                            batchState.InFlightTask = null;
                            await completedTask;
                        }
                        else
                        {
                            await batchState.InFlightTask.WaitAsync(ct);
                            batchState.InFlightTask = null;
                        }

                        int loadedCount = batchState.InFlightCount;
                        batchState.InFlightCount = 0;
                        for (int k = 0; k < loadedCount; k++)
                        {
                            batchState.ReadyPages[k] = batchState.InFlightPages[k];
                            batchState.InFlightPages[k] = null;
                            batchState.ReadyBytes[k] = batchState.InFlightBytes[k];
                            batchState.InFlightBytes[k] = 0;
                            batchState.ReadyEstBytes[k] = batchState.InFlightEstBytes[k];
                            batchState.InFlightEstBytes[k] = 0;
                        }
                        batchState.ReadyIndex = 0;
                        batchState.ReadyCount = loadedCount;
                        continue;
                    }

                    if (_runNextPageIdx![cursorIdx] < run.Count)
                    {
                        ct.ThrowIfCancellationRequested();
                        StartRunBatchPrefetch(cursorIdx, allowUrgentOverBudget: true);
                        continue;
                    }

                    break;
                }

                if (disposedDirectly)
                {
                    ClearDisposedChunkBatchSlot(oldBatchSlot);
                }
                MarkStreamingCursorExhausted(cursorIdx);
                return;
            }

            while (true)
            {
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> nextPage;
                long nextPageBytes;
                var prefetch = _runPrefetchTasks != null ? _runPrefetchTasks[cursorIdx] : null;
                if (prefetch != null)
                {
                    BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>? prefetched;
                    if (prefetch.IsCompleted)
                    {
                        _runPrefetchTasks![cursorIdx] = null;
                        _activeRunPrefetches--;
                        nextPageBytes = _runPrefetchedPageBytes![cursorIdx];
                        _runPrefetchedPageBytes[cursorIdx] = 0;
                        _singleRunPrefetchBufferedBytes = Math.Max(0, _singleRunPrefetchBufferedBytes - _runPrefetchedEstBytes![cursorIdx]);
                        _runPrefetchedEstBytes[cursorIdx] = 0;
                        prefetched = await prefetch;
                    }
                    else
                    {
                        // Keep prefetch in _runPrefetchTasks[cursorIdx] until WaitAsync succeeds so a
                        // canceled wait leaves the task owned by DisposeAsync/Dispose (never detached).
                        prefetched = await prefetch.WaitAsync(ct);
                        _runPrefetchTasks![cursorIdx] = null;
                        _activeRunPrefetches--;
                        nextPageBytes = _runPrefetchedPageBytes![cursorIdx];
                        _runPrefetchedPageBytes[cursorIdx] = 0;
                        _singleRunPrefetchBufferedBytes = Math.Max(0, _singleRunPrefetchBufferedBytes - _runPrefetchedEstBytes![cursorIdx]);
                        _runPrefetchedEstBytes[cursorIdx] = 0;
                    }
                    if (!prefetched.HasValue)
                    {
                        _exhaustedSourceBytes += nextPageBytes;
                        if (_runNextPageIdx![cursorIdx] < run.Count)
                        {
                            StartRunPrefetch(cursorIdx);
                            continue;
                        }
                        break;
                    }
                    nextPage = prefetched.Value;
                }
                else
                {
                    if (_runNextPageIdx![cursorIdx] >= run.Count)
                    {
                        break;
                    }
                    ct.ThrowIfCancellationRequested();
                    long tRead = Stopwatch.GetTimestamp();
                    var pr = run[_runNextPageIdx[cursorIdx]];
                    nextPageBytes = Math.Max(0, pr.ByteSize);
                    nextPage = await _stores![pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId);
                    _runNextPageIdx[cursorIdx]++;
                    BEpsilonStats.Add(ref BEpsilonStats.BufferPagesRead, 1);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
                }

                if (nextPage.Keys.Count == 0)
                {
                    _exhaustedSourceBytes += nextPageBytes;
                    nextPage.Dispose();
                    if (_runNextPageIdx![cursorIdx] < run.Count)
                    {
                        StartRunPrefetch(cursorIdx);
                        continue;
                    }
                    break;
                }
                _runCurrentPageBytes![cursorIdx] = nextPageBytes;
                ReplaceChunkBatchSlot(cursorIdx, nextPage, disposedDirectly ? oldBatchSlot : -1);
                StartRunPrefetch(cursorIdx);
                return;
            }

            if (disposedDirectly)
            {
                ClearDisposedChunkBatchSlot(oldBatchSlot);
            }
            MarkStreamingCursorExhausted(cursorIdx);
        }

        private void MarkStreamingCursorExhausted(int cursorIdx)
        {
            ref var exhaustedCur = ref _cursors[cursorIdx];
            exhaustedCur.Exhausted = true;
            exhaustedCur.LastPickChunkEpoch = 0;
            exhaustedCur.BatchSlot = -1;
            exhaustedCur.Batch = null!;
            exhaustedCur.DiskWeights = null;
            exhaustedCur.Key0IsInt64 = false;
            exhaustedCur.Key0IntPtr = 0;
            exhaustedCur.Key0OffsetsPtr = 0;
            exhaustedCur.Key0IntWidth = 0;
            exhaustedCur.Key1IsInt64 = false;
            exhaustedCur.Key1IntPtr = 0;
            exhaustedCur.Key1OffsetsPtr = 0;
            exhaustedCur.Key1IntWidth = 0;
            _activeCount--;
            ReplayFrom(cursorIdx);
        }

        private unsafe int GetPickWeight(int idx) => ((int*)_pickWeightsPtr)[idx];

        private void CaptureCarriedStreamingRow(int slotIdx)
        {
            var (cBatchSlot, cRow) = GetPick(slotIdx);
            int cWeight = GetPickWeight(slotIdx);
            var cBatch = _chunkBatches![cBatchSlot];

            _carriedPage = null;
            _carriedRunCursor = -1;
            if (_retiredPages != null)
            {
                for (int r = _retiredPages.Count - 1; r >= 0; r--)
                {
                    if (ReferenceEquals(_retiredPages[r].Keys._data, cBatch))
                    {
                        _carriedPage = _retiredPages[r];
                        _retiredPages.RemoveAt(r);
                        _carriedPageSourceBytes = _retiredPageBytes![r];
                        _retiredPageBytes.RemoveAt(r);
                        break;
                    }
                }
            }
            if (!_carriedPage.HasValue && _runCurrentPages != null)
            {
                for (int k = 0; k < _cursorCount; k++)
                {
                    var p = _runCurrentPages[k];
                    if (p.HasValue && ReferenceEquals(p.Value.Keys._data, cBatch))
                    {
                        _carriedRunCursor = k;
                        break;
                    }
                }
            }

            _carriedRowIndex = cRow;
            _carriedWeight = cWeight;
            _hasCarriedRow = true;
        }

        private async ValueTask<(int PickCount, long Canceled, bool LastGroupContinues)> PullPickedRowsStreamingAsync(
            int targetRows,
            bool alignChunksToKeyOrder,
            IReadOnlyList<int>? alignKeyOrder,
            CancellationToken ct,
            int maxPageBytes = 0)
        {
            bool doAlign = alignChunksToKeyOrder && alignKeyOrder != null && alignKeyOrder.Count > 0;
            int maxRows = doAlign
                ? Math.Min((int.MaxValue - 1) / 2, targetRows) * 2
                : targetRows;
            EnsurePickBuffers(doAlign ? maxRows + 1 : maxRows);
            int pickCount = 0;
            long canceled = 0;
            bool lastGroupContinues = false;
            PageByteTracker pageBytes = maxPageBytes > 0
                ? new PageByteTracker(
                    _pageMaxFixedWidths ??= new int[_columnCount],
                    _pageColTypes ??= new ArrowTypeId[_columnCount],
                    _pageStructStates,
                    _pageCollectionStates,
                    _pageSeenBatchesExtra)
                : default;

            if (_hasCarriedRow)
            {
                int batchSlot;
                if (_carriedPage.HasValue)
                {
                    var cp = _carriedPage.Value;
                    _carriedPage = null;
                    _retiredPages!.Add(cp);
                    _retiredPageBytes!.Add(_carriedPageSourceBytes);
                    _carriedPageSourceBytes = 0;
                    batchSlot = _chunkBatches!.Count;
                    _chunkBatches.Add(cp.Keys._data);
                }
                else
                {
                    _carriedPageSourceBytes = 0;
                    batchSlot = _cursors[_carriedRunCursor].BatchSlot;
                    _cursors[_carriedRunCursor].LastPickChunkEpoch = _chunkEpoch;
                    _carriedRunCursor = -1;
                }
                SetPick(0, batchSlot, _carriedRowIndex, _carriedWeight);
                pickCount = 1;
                _hasCarriedRow = false;
                if (maxPageBytes > 0)
                {
                    AddStreamingRow(ref pageBytes, 1, batchSlot, _carriedRowIndex);
                }
            }

            while (pickCount < targetRows && GetTreeRoot() >= 0)
            {
                bool preChecked = false;
                int preBatchSlot = -1;
                int preRowIndex = 0;
                long preNonInt = 0;
                long preVar = 0;
                long preMaxIntSum = 0;
                long preCollectionBytesSum = 0;
                bool preWidensInt = false;
                bool preCollectionMerge = false;
                if (maxPageBytes > 0 && pickCount > 0)
                {
                    if (pageBytes.ProjectedBytes(pickCount) >= maxPageBytes)
                    {
                        break;
                    }
                    int nextCursor = GetTreeRoot();
                    preBatchSlot = _cursors[nextCursor].BatchSlot;
                    preRowIndex = _cursors[nextCursor].RowIndex;
                    long projected = PreviewStreamingAdd(
                        ref pageBytes,
                        pickCount + 1,
                        preBatchSlot,
                        preRowIndex,
                        out preNonInt,
                        out preVar,
                        out preMaxIntSum,
                        out preCollectionBytesSum,
                        out preWidensInt,
                        out preCollectionMerge);
                    if (projected > maxPageBytes)
                    {
                        break;
                    }
                    preChecked = true;
                }
                int prevPickCount = pickCount;
                var pullTask = PullSingleFoldedRowStreamingFastAsync(pickCount, canceled, ct);
                (pickCount, canceled) = pullTask.IsCompletedSuccessfully
                    ? pullTask.Result
                    : await pullTask;
                if (maxPageBytes > 0 && pickCount > prevPickCount)
                {
                    if (preChecked)
                    {
                        CommitStreamingAdd(
                            ref pageBytes,
                            preBatchSlot,
                            preRowIndex,
                            preNonInt,
                            preVar,
                            preMaxIntSum,
                            preCollectionBytesSum,
                            preWidensInt,
                            preCollectionMerge);
                    }
                    else
                    {
                        var (lastSlot, lastRow) = GetPick(pickCount - 1);
                        AddStreamingRow(ref pageBytes, pickCount, lastSlot, lastRow);
                    }
                }
                if (pickCount == 0 && (_retiredPages!.Count > 0 || _chunkBatches!.Count > _cursorCount))
                {
                    ReleaseRetiredStreamingPages();
                }
                else if (pickCount > 0 && (_retiredPages!.Count >= _maxRetiredStreamingPages || _chunkBatches!.Count >= _cursorCount + _maxRetiredStreamingPages))
                {
                    break;
                }
            }
            if (doAlign &&
                pickCount > 0 &&
                GetTreeRoot() >= 0)
            {
                var (lastBatchSlot, lastRow) = GetPick(pickCount - 1);
                var lastBatch = _chunkBatches![lastBatchSlot];
                long maxAlignBytes = maxPageBytes > 0 ? Math.Min((long)int.MaxValue, (long)maxPageBytes * 2L) : 0;

                while (GetTreeRoot() >= 0)
                {
                    int nextIdx = GetTreeRoot();
                    if (!KeysEqualForAlignment(lastBatch, lastRow, _cursors[nextIdx].Batch, _cursors[nextIdx].RowIndex, alignKeyOrder!))
                    {
                        break;
                    }
                    bool exceedsLimit = pickCount >= maxRows ||
                        _retiredPages!.Count >= _maxRetiredStreamingPages * 2 ||
                        _chunkBatches!.Count >= _cursorCount + _maxRetiredStreamingPages * 2;
                    int preBatchSlot = -1;
                    int preRowIndex = 0;
                    long preNonInt = 0, preVar = 0, preMaxIntSum = 0, preCollectionBytesSum = 0;
                    bool preWidensInt = false, preCollectionMerge = false;
                    if (!exceedsLimit && maxAlignBytes > 0)
                    {
                        if (pageBytes.ProjectedBytes(pickCount) >= maxAlignBytes)
                        {
                            exceedsLimit = true;
                        }
                        else
                        {
                            preBatchSlot = _cursors[nextIdx].BatchSlot;
                            preRowIndex = _cursors[nextIdx].RowIndex;
                            long projected = PreviewStreamingAdd(
                                ref pageBytes, pickCount + 1, preBatchSlot, preRowIndex,
                                out preNonInt, out preVar, out preMaxIntSum, out preCollectionBytesSum,
                                out preWidensInt, out preCollectionMerge);
                            if (projected > maxAlignBytes) exceedsLimit = true;
                        }
                    }
                    if (exceedsLimit)
                    {
                        int beforePick = pickCount;
                        (pickCount, canceled) = await PullSingleFoldedRowStreamingAsync(pickCount, canceled, ct);
                        if (pickCount > beforePick)
                        {
                            CaptureCarriedStreamingRow(beforePick);
                            pickCount = beforePick;
                            lastGroupContinues = true;
                            break;
                        }
                        continue;
                    }
                    int prevPick = pickCount;
                    (pickCount, canceled) = await PullSingleFoldedRowStreamingAsync(pickCount, canceled, ct);
                    if (maxAlignBytes > 0 && pickCount > prevPick)
                    {
                        CommitStreamingAdd(ref pageBytes, preBatchSlot, preRowIndex,
                            preNonInt, preVar, preMaxIntSum, preCollectionBytesSum, preWidensInt, preCollectionMerge);
                    }
                }
            }
            if (maxPageBytes > 0)
            {
                if (pageBytes.StructStates != null)
                {
                    _pageStructStates = pageBytes.StructStates;
                }
                if (pageBytes.CollectionStates != null)
                {
                    _pageCollectionStates = pageBytes.CollectionStates;
                }
                if (pageBytes.SeenBatchesExtra != null)
                {
                    _pageSeenBatchesExtra = pageBytes.SeenBatchesExtra;
                }
            }

            return (pickCount, canceled, lastGroupContinues);
        }

        private (int WinRow, int WinBatchSlot, EventBatchData WinBatch, int Weight, bool Key0IsInt64, long Key0Int64, bool Key1IsInt64, long Key1Int64) ReadStreamingWinner(int winIdx)
        {
            ref var win = ref _cursors[winIdx];
            int winRow = win.RowIndex;
            var winBatch = win.Batch;
            bool key0IsInt64 = win.Key0IsInt64;
            if (!key0IsInt64)
            {
                winBatch.Columns[_keyCol0].GetValueAt(winRow, _savedKey0, default);
            }
            return (winRow, win.BatchSlot, winBatch, win.DiskWeights!.Get(winRow).Value, key0IsInt64, win.Key0Int64, win.Key1IsInt64, win.Key1Int64);
        }

        private bool TryMatchStreamingDuplicate(
            int nextIdx,
            EventBatchData winBatch,
            int winRow,
            ref bool key0IsInt64,
            long key0Int64,
            bool key1IsInt64,
            long key1Int64,
            out int nextWeight)
        {
            ref var next = ref _cursors[nextIdx];
            bool key0Eq;
            if (key0IsInt64 && next.Key0IsInt64)
            {
                key0Eq = key0Int64 == next.Key0Int64;
            }
            else
            {
                if (key0IsInt64)
                {
                    winBatch.Columns[_keyCol0].GetValueAt(winRow, _savedKey0, default);
                    key0IsInt64 = false;
                }
                if (next.Key0IsInt64)
                {
                    next.Batch.Columns[_keyCol0].GetValueAt(next.RowIndex, next.Key0, default);
                }
                key0Eq = DataValueComparer.CompareTo(_savedKey0, next.Key0) == 0;
            }
            bool eq;
            if (!key0Eq)
            {
                eq = false;
            }
            else if (key1IsInt64 && next.Key1IsInt64)
            {
                eq = key1Int64 == next.Key1Int64 && EqualRemaining(winBatch, winRow, next.Batch, next.RowIndex, startCol: 1);
            }
            else
            {
                eq = EqualRemaining(winBatch, winRow, next.Batch, next.RowIndex, startCol: 0);
            }
            if (!eq)
            {
                nextWeight = 0;
                return false;
            }
            nextWeight = next.DiskWeights!.Get(next.RowIndex).Value;
            return true;
        }

        private unsafe ValueTask<(int PickCount, long Canceled)> PullSingleFoldedRowStreamingFastAsync(
            int pickCount,
            long canceled,
            CancellationToken ct)
        {
            int* tree = (int*)_treePtr;
            int winIdx = tree[0];
            ref var win = ref _cursors[winIdx];
            if (win.Pos + 1 >= win.EndPos)
            {
                return PullSingleFoldedRowStreamingAsync(pickCount, canceled, ct);
            }

            int winRow = win.RowIndex;
            int winBatchSlot = win.BatchSlot;
            var winBatch = win.Batch;
            int sumWeight = win.DiskWeights!.Get(winRow).Value;
            bool key0IsInt64 = win.Key0IsInt64;
            long key0Int64 = win.Key0Int64;
            bool key1IsInt64 = win.Key1IsInt64;
            long key1Int64 = win.Key1Int64;
            if (!key0IsInt64)
            {
                winBatch.Columns[_keyCol0].GetValueAt(winRow, _savedKey0, default);
            }

            // Advance winner synchronously within its current page (guaranteed Pos + 1 < EndPos).
            TryAdvanceStreamingInCurrentPage(winIdx);

            int duplicates = 0;
            while (tree[0] >= 0)
            {
                int nextIdx = tree[0];
                if (!TryMatchStreamingDuplicate(nextIdx, winBatch, winRow, ref key0IsInt64, key0Int64, key1IsInt64, key1Int64, out int nextWeight))
                {
                    break;
                }
                if (_cursors[nextIdx].Pos + 1 >= _cursors[nextIdx].EndPos)
                {
                    bool winHadPriorPicks = _cursors[winIdx].LastPickChunkEpoch == _chunkEpoch;
                    return FinishStreamingDuplicatesAsync(
                        winIdx, winRow, winBatchSlot, winBatch, sumWeight, duplicates,
                        winHadPriorPicks, winPageRetired: false, winRetiredIdx: -1,
                        key0IsInt64, key0Int64, key1IsInt64, key1Int64, pickCount, canceled, ct);
                }
                sumWeight += nextWeight;
                duplicates++;
                TryAdvanceStreamingInCurrentPage(nextIdx);
            }

            if (sumWeight != 0 || _keepZeroWeightTombstones)
            {
                _cursors[winIdx].LastPickChunkEpoch = _chunkEpoch;
                SetPick(pickCount, winBatchSlot, winRow, sumWeight);
                pickCount++;
                canceled += duplicates;
            }
            else
            {
                canceled += duplicates + 1;
            }
            return new ValueTask<(int, long)>((pickCount, canceled));
        }

        private async ValueTask<(int PickCount, long Canceled)> FinishStreamingDuplicatesAsync(
            int winIdx,
            int winRow,
            int winBatchSlot,
            EventBatchData winBatch,
            int sumWeight,
            int duplicates,
            bool winHadPriorPicks,
            bool winPageRetired,
            int winRetiredIdx,
            bool key0IsInt64,
            long key0Int64,
            bool key1IsInt64,
            long key1Int64,
            int pickCount,
            long canceled,
            CancellationToken ct)
        {
            while (GetTreeRoot() >= 0)
            {
                int nextIdx = GetTreeRoot();
                if (!TryMatchStreamingDuplicate(nextIdx, winBatch, winRow, ref key0IsInt64, key0Int64, key1IsInt64, key1Int64, out int nextWeight))
                {
                    break;
                }
                sumWeight += nextWeight;
                duplicates++;
                int beforeRet = _retiredPages!.Count;
                bool keepWinPage = nextIdx == winIdx && !winPageRetired;
                await AdvanceStreamingCursorAsync(nextIdx, keepPageForCurrentWinner: keepWinPage, ct);
                if (keepWinPage && _retiredPages.Count > beforeRet)
                {
                    winPageRetired = true;
                    winRetiredIdx = _retiredPages.Count - 1;
                }
            }

            if (sumWeight != 0 || _keepZeroWeightTombstones)
            {
                if (!winPageRetired)
                {
                    _cursors[winIdx].LastPickChunkEpoch = _chunkEpoch;
                }
                SetPick(pickCount, winBatchSlot, winRow, sumWeight);
                pickCount++;
                canceled += duplicates;
            }
            else
            {
                if (!winHadPriorPicks && winPageRetired)
                {
                    _retiredPages![winRetiredIdx].Dispose();
                    _retiredPages.RemoveAt(winRetiredIdx);
                    _retiredPageBytes!.RemoveAt(winRetiredIdx);
                    ClearDisposedChunkBatchSlot(winBatchSlot);
                }
                canceled += duplicates + 1;
            }
            return (pickCount, canceled);
        }

        private async ValueTask<(int PickCount, long Canceled)> PullSingleFoldedRowStreamingAsync(
            int pickCount,
            long canceled,
            CancellationToken ct)
        {
            int winIdx = GetTreeRoot();
            var (winRow, winBatchSlot, winBatch, sumWeight, key0IsInt64, key0Int64, key1IsInt64, key1Int64) = ReadStreamingWinner(winIdx);

            bool winHadPriorPicks = _cursors[winIdx].LastPickChunkEpoch == _chunkEpoch;
            int retiredBefore = _retiredPages!.Count;
            await AdvanceStreamingCursorAsync(winIdx, keepPageForCurrentWinner: true, ct);
            bool winPageRetired = _retiredPages.Count > retiredBefore;
            int winRetiredIdx = winPageRetired ? _retiredPages.Count - 1 : -1;

            return await FinishStreamingDuplicatesAsync(
                winIdx, winRow, winBatchSlot, winBatch, sumWeight, duplicates: 0,
                winHadPriorPicks, winPageRetired, winRetiredIdx,
                key0IsInt64, key0Int64, key1IsInt64, key1Int64, pickCount, canceled, ct);
        }

        private void ReleaseRetiredStreamingPages()
        {
            _chunkEpoch++;
            if (_chunkEpoch == int.MaxValue)
            {
                _chunkEpoch = 1;
                for (int i = 0; i < _cursorCount; i++)
                {
                    _cursors[i].LastPickChunkEpoch = 0;
                }
            }
            if (_retiredPages == null)
            {
                return;
            }
            if (!_chunkBatchesDirty &&
                _retiredPages.Count == 0 &&
                (_freeChunkBatchSlots == null || _freeChunkBatchSlots.Count == 0) &&
                _chunkBatches!.Count <= _cursorCount)
            {
                return;
            }
            _chunkBatchesDirty = false;
            for (int i = 0; i < _retiredPages.Count; i++)
            {
                _retiredPages[i].Dispose();
            }
            _retiredPages.Clear();
            _retiredPageBytes?.Clear();
            _freeChunkBatchSlots?.Clear();

            var sizers = _chunkBatchSizers;
            (EventBatchData? Batch, BatchRowSizer Sizer)[]? nextSizers = null;
            if (sizers != null)
            {
                int needed = Math.Max(sizers.Length, _cursorCount);
                nextSizers = _chunkBatchSizersScratch;
                if (nextSizers == null || nextSizers.Length < needed)
                {
                    nextSizers = new (EventBatchData? Batch, BatchRowSizer Sizer)[needed];
                }
            }

            _chunkBatches!.Clear();
            for (int i = 0; i < _cursorCount; i++)
            {
                var p = _runCurrentPages![i];
                if (p.HasValue)
                {
                    int oldSlot = _cursors[i].BatchSlot;
                    int newSlot = _chunkBatches.Count;
                    var batch = p.Value.Keys._data;
                    _cursors[i].BatchSlot = newSlot;
                    _cursors[i].LastPickChunkEpoch = 0;
                    _chunkBatches.Add(batch);
                    if (sizers != null)
                    {
                        if ((uint)oldSlot < (uint)sizers.Length && ReferenceEquals(sizers[oldSlot].Batch, batch))
                        {
                            nextSizers![newSlot] = sizers[oldSlot];
                        }
                        else
                        {
                            nextSizers![newSlot] = default;
                        }
                    }
                }
                else
                {
                    _cursors[i].BatchSlot = -1;
                    _cursors[i].LastPickChunkEpoch = 0;
                }
            }
            if (sizers != null)
            {
                int liveCount = _chunkBatches.Count;
                if (liveCount < nextSizers!.Length)
                {
                    Array.Clear(nextSizers, liveCount, nextSizers.Length - liveCount);
                }
                Array.Clear(sizers, 0, sizers.Length);
                _chunkBatchSizers = nextSizers;
                _chunkBatchSizersScratch = sizers;
            }
        }

        public async ValueTask<BEpsilonChunkResult> ReadNextChunkAsync(
            int targetRows,
            bool alignChunksToKeyOrder,
            IReadOnlyList<int>? alignKeyOrder,
            CancellationToken ct,
            int maxPageBytes = 0)
        {
            ct.ThrowIfCancellationRequested();
            if (_runs == null)
            {
                return ReadNextChunk(targetRows, alignChunksToKeyOrder, alignKeyOrder, maxPageBytes);
            }
            if (!_hasCarriedRow && (_activeCount == 0 || GetTreeRoot() < 0))
            {
                return new BEpsilonChunkResult(null, 0, false);
            }

            long tEmit = Stopwatch.GetTimestamp();
            try
            {
                var (pickCount, canceled, continues) = await PullPickedRowsStreamingAsync(targetRows, alignChunksToKeyOrder, alignKeyOrder, ct, maxPageBytes);
                if (pickCount == 0)
                {
                    BEpsilonStats.Add(ref BEpsilonStats.EmitTicks, Stopwatch.GetTimestamp() - tEmit);
                    return new BEpsilonChunkResult(null, canceled, false);
                }

                var cols = new IColumn[_columnCount];
                PrimitiveList<int>? weights = null;
                PrimitiveList<uint>? iters = null;
                try
                {
                    weights = new PrimitiveList<int>(_allocator, pickCount);
                    weights.MoveAtIndex(0, pickCount);
                    FillFreeChunkBatchSlotsForGather();
                    GatherAndCopyPicked(_chunkBatches!, pickCount, cols, weights.Span.Slice(0, pickCount));
                    iters = new PrimitiveList<uint>(_allocator, pickCount);
                    iters.InsertStaticRange(0, 0u, pickCount);
                }
                catch
                {
                    for (int c = 0; c < _columnCount; c++) cols[c]?.Dispose();
                    weights?.Dispose();
                    iters?.Dispose();
                    throw;
                }

                BEpsilonStats.Add(ref BEpsilonStats.EmitTicks, Stopwatch.GetTimestamp() - tEmit);
                var chunk = new EventBatchWeighted(weights, iters, new EventBatchData(cols));
                chunk.Rent(1);
                return new BEpsilonChunkResult(chunk, canceled, continues);
            }
            finally
            {
                ReleaseRetiredStreamingPages();
            }
        }

        /// <summary>
        /// Streams multi-page runs directly into byte-bounded sorted temp FileCache pages without an intermediate chunk copy.
        /// </summary>
        public async ValueTask<(int PagesWritten, long TotalCanceled)> WriteSortedDiskPagesStreamingAsync(
            MultiJoinTreeWriter store,
            byte storeIdx,
            int maxRowsPerPage,
            int targetPageBytes,
            List<BEpsilonBufferPageRef> outPages,
            CancellationToken ct)
        {
            int pagesWritten = 0;
            long totalCanceled = 0;
            int target = Math.Max(1, maxRowsPerPage);

            while (_hasCarriedRow || (_activeCount > 0 && GetTreeRoot() >= 0))
            {
                ct.ThrowIfCancellationRequested();
                int pickCount;
                long canceled;
                bool retiredReleased = false;
                try
                {
                    (pickCount, canceled, _) = await PullPickedRowsStreamingAsync(target, alignChunksToKeyOrder: false, alignKeyOrder: null, ct, targetPageBytes);
                    totalCanceled += canceled;
                    if (pickCount == 0)
                    {
                        if (canceled == 0)
                        {
                            break;
                        }
                        continue;
                    }

                    var cols = new IColumn[_columnCount];
                    FlowtideMemory wMem = default;
                    bool wMemOwned = false;
                    bool transferredToStore = false;
                    try
                    {
                        wMem = _allocator.AllocateMemory(pickCount * sizeof(int));
                        wMemOwned = true;
                        FillFreeChunkBatchSlotsForGather();
                        GatherAndCopyPicked(_chunkBatches!, pickCount, cols, MemoryMarshal.Cast<byte, int>(wMem.Span));
                        ReleaseRetiredStreamingPages();
                        retiredReleased = true;
                        var keyContainer = new ColumnKeyStorageContainer(_columnCount, new EventBatchData(cols), pickCount);
                        var valContainer = new MultiJoinWeightContainer(wMem, pickCount, _allocator);
                        wMemOwned = false;
                        transferredToStore = true;

                        long pageBytes = Math.Max(16L, (long)keyContainer.GetByteSize() + (long)pickCount * sizeof(int));

                        long pageId = store.Staging.StoreBufferPageDirect(keyContainer, valContainer);
                        outPages.Add(new BEpsilonBufferPageRef(pageId, storeIdx, pageBytes, pickCount, continuesPreviousRun: pagesWritten > 0));
                        pagesWritten++;
                    }
                    catch
                    {
                        if (!transferredToStore)
                        {
                            for (int c = 0; c < _columnCount; c++) cols[c]?.Dispose();
                            if (wMemOwned) _allocator.Free(ref wMem);
                        }
                        throw;
                    }
                }
                finally
                {
                    if (!retiredReleased)
                    {
                        ReleaseRetiredStreamingPages();
                    }
                }
            }

            return (pagesWritten, totalCanceled);
        }

        /// <summary>
        /// Drains all cursors directly into sorted temp FileCache buffer pages (single pass, zero intermediate RunBuffer).
        /// </summary>
        public int WriteSortedDiskPages(
            MultiJoinTreeWriter store,
            byte storeIdx,
            int maxRowsPerPage,
            List<BEpsilonBufferPageRef> outPages,
            out long totalCanceled,
            CancellationToken ct = default)
            => WriteSortedDiskPages(store, storeIdx, maxRowsPerPage, 0, outPages, out totalCanceled, out _, ct);

        /// <summary>
        /// Drains all cursors directly into byte-bounded sorted temp FileCache buffer pages and reports actual bytes written.
        /// </summary>
        public int WriteSortedDiskPages(
            MultiJoinTreeWriter store,
            byte storeIdx,
            int maxRowsPerPage,
            int targetPageBytes,
            List<BEpsilonBufferPageRef> outPages,
            out long totalCanceled,
            out long totalActualBytes,
            CancellationToken ct = default)
        {
            int pagesWritten = 0;
            totalCanceled = 0;
            totalActualBytes = 0;
            int target = Math.Max(1, maxRowsPerPage);

            while (GetTreeRoot() >= 0)
            {
                ct.ThrowIfCancellationRequested();
                PullPickedRows(target, alignChunksToKeyOrder: false, alignKeyOrder: null, out int pickCount, out long canceled, out _, targetPageBytes);
                totalCanceled += canceled;
                if (pickCount == 0)
                {
                    break;
                }

                var cols = new IColumn[_columnCount];
                FlowtideMemory wMem = default;
                bool wMemOwned = false;
                bool transferredToStore = false;
                try
                {
                    wMem = _allocator.AllocateMemory(pickCount * sizeof(int));
                    wMemOwned = true;
                    GatherAndCopyPicked(_pageBatches, pickCount, cols, MemoryMarshal.Cast<byte, int>(wMem.Span));
                    var keyContainer = new ColumnKeyStorageContainer(_columnCount, new EventBatchData(cols), pickCount);
                    var valContainer = new MultiJoinWeightContainer(wMem, pickCount, _allocator);
                    wMemOwned = false;
                    transferredToStore = true;
                    long pageBytes = Math.Max(16L, (long)keyContainer.GetByteSize() + (long)pickCount * sizeof(int));

                    long pageId = store.Staging.StoreBufferPageDirect(keyContainer, valContainer);
                    outPages.Add(new BEpsilonBufferPageRef(pageId, storeIdx, pageBytes, pickCount, continuesPreviousRun: pagesWritten > 0));
                    totalActualBytes += pageBytes;
                    pagesWritten++;
                }
                catch
                {
                    if (!transferredToStore)
                    {
                        for (int c = 0; c < _columnCount; c++) cols[c]?.Dispose();
                        if (wMemOwned) _allocator.Free(ref wMem);
                    }
                    throw;
                }
            }

            return pagesWritten;
        }

        /// <summary>
        /// Drains all cursors directly into byte-bounded sorted temp FileCache buffer pages, reporting actual bytes written
        /// and optionally extracting owned [minKey, maxKey] bounds over the leading <paramref name="keyBoundPrefixLength"/> columns.
        /// </summary>
        public int WriteSortedDiskPages(
            MultiJoinTreeWriter store,
            byte storeIdx,
            int maxRowsPerPage,
            int targetPageBytes,
            List<BEpsilonBufferPageRef> outPages,
            out long totalCanceled,
            out long totalActualBytes,
            int keyBoundPrefixLength,
            out IDataValue[]? minKey,
            out IDataValue[]? maxKey,
            CancellationToken ct = default)
        {
            int pagesWritten = 0;
            totalCanceled = 0;
            totalActualBytes = 0;
            minKey = null;
            maxKey = null;
            bool boundsInvalid = false;
            int[]? boundCols = null;
            DataValueContainer? boundScratch = null;
            if (keyBoundPrefixLength > 0 && keyBoundPrefixLength <= 1 + _remainingCols.Length)
            {
                boundCols = new int[keyBoundPrefixLength];
                boundCols[0] = _keyCol0;
                for (int k = 1; k < keyBoundPrefixLength; k++)
                {
                    boundCols[k] = _remainingCols[k - 1];
                }
                boundScratch = new DataValueContainer();
            }
            int target = Math.Max(1, maxRowsPerPage);

            while (GetTreeRoot() >= 0)
            {
                ct.ThrowIfCancellationRequested();
                PullPickedRows(target, alignChunksToKeyOrder: false, alignKeyOrder: null, out int pickCount, out long canceled, out _, targetPageBytes);
                totalCanceled += canceled;
                if (pickCount == 0)
                {
                    break;
                }

                var cols = new IColumn[_columnCount];
                FlowtideMemory wMem = default;
                bool wMemOwned = false;
                bool transferredToStore = false;
                try
                {
                    wMem = _allocator.AllocateMemory(pickCount * sizeof(int));
                    wMemOwned = true;
                    GatherAndCopyPicked(_pageBatches, pickCount, cols, MemoryMarshal.Cast<byte, int>(wMem.Span));
                    var batchData = new EventBatchData(cols);
                    if (boundCols != null && !boundsInvalid)
                    {
                        if (pagesWritten == 0)
                        {
                            minKey = BEpsilonKeyBounds.ExtractOwnedKey(batchData, 0, boundCols, boundScratch!);
                            if (minKey == null)
                            {
                                boundsInvalid = true;
                            }
                        }
                        if (!boundsInvalid)
                        {
                            maxKey = BEpsilonKeyBounds.ExtractOwnedKey(batchData, pickCount - 1, boundCols, boundScratch!);
                            if (maxKey == null)
                            {
                                minKey = null;
                                boundsInvalid = true;
                            }
                        }
                    }
                    var keyContainer = new ColumnKeyStorageContainer(_columnCount, batchData, pickCount);
                    var valContainer = new MultiJoinWeightContainer(wMem, pickCount, _allocator);
                    wMemOwned = false;
                    transferredToStore = true;
                    long pageBytes = Math.Max(16L, (long)keyContainer.GetByteSize() + (long)pickCount * sizeof(int));

                    long pageId = store.Staging.StoreBufferPageDirect(keyContainer, valContainer);
                    outPages.Add(new BEpsilonBufferPageRef(pageId, storeIdx, pageBytes, pickCount, continuesPreviousRun: pagesWritten > 0));
                    totalActualBytes += pageBytes;
                    pagesWritten++;
                }
                catch
                {
                    if (!transferredToStore)
                    {
                        for (int c = 0; c < _columnCount; c++) cols[c]?.Dispose();
                        if (wMemOwned) _allocator.Free(ref wMem);
                    }
                    throw;
                }
            }

            return pagesWritten;
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }
            if (_wavePrefetch != null)
            {
                var inFlight = _wavePrefetch.InFlightTask;
                _wavePrefetch.InFlightTask = null;
                if (inFlight != null)
                {
                    try
                    {
                        await inFlight.ConfigureAwait(false);
                    }
                    catch
                    {
                        // Observe and swallow faults on disposal.
                    }
                }
            }
            if (_runBatchPrefetches != null)
            {
                for (int i = 0; i < _runBatchPrefetches.Length; i++)
                {
                    var state = _runBatchPrefetches[i];
                    if (state == null)
                    {
                        continue;
                    }
                    var inFlight = state.InFlightTask;
                    state.InFlightTask = null;
                    if (inFlight != null)
                    {
                        try
                        {
                            await inFlight.ConfigureAwait(false);
                        }
                        catch
                        {
                            // Observe and swallow faults on disposal.
                        }
                    }
                }
            }
            if (_runPrefetchTasks != null)
            {
                for (int i = 0; i < _runPrefetchTasks.Length; i++)
                {
                    var task = _runPrefetchTasks[i];
                    _runPrefetchTasks[i] = null;
                    if (task == null)
                    {
                        continue;
                    }
                    try
                    {
                        var page = await task.ConfigureAwait(false);
                        page?.Dispose();
                    }
                    catch
                    {
                        // Observe and swallow faults on disposal.
                    }
                }
                _activeRunPrefetches = 0;
                _singleRunPrefetchBufferedBytes = 0;
                if (_runPrefetchedEstBytes != null)
                {
                    Array.Clear(_runPrefetchedEstBytes);
                }
            }
            Dispose();
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }
            _disposed = true;

            if (_carriedPage.HasValue)
            {
                _carriedPage.Value.Dispose();
                _carriedPage = null;
            }
            _hasCarriedRow = false;
            _carriedRunCursor = -1;

            if (!_pickBatchIdsMem.IsNull)
            {
                _allocator.Free(ref _pickBatchIdsMem);
                _pickBatchIdsPtr = 0;
            }
            if (!_pickRowIndicesMem.IsNull)
            {
                _allocator.Free(ref _pickRowIndicesMem);
                _pickRowIndicesPtr = 0;
            }
            if (!_pickWeightsMem.IsNull)
            {
                _allocator.Free(ref _pickWeightsMem);
                _pickWeightsPtr = 0;
            }
            _pickCapacity = 0;
            if (!_treeMem.IsNull)
            {
                _allocator.Free(ref _treeMem);
                _treePtr = 0;
            }
            if (_cursorCount > 0)
            {
                Array.Clear(_cursors, 0, _cursorCount);
                ArrayPool<PageCursor>.Shared.Return(_cursors);
            }
            if (_retiredPages != null)
            {
                for (int i = 0; i < _retiredPages.Count; i++)
                {
                    _retiredPages[i].Dispose();
                }
                _retiredPages.Clear();
                _freeChunkBatchSlots?.Clear();
                if (_chunkBatchSizers != null)
                {
                    Array.Clear(_chunkBatchSizers, 0, _chunkBatchSizers.Length);
                    _chunkBatchSizers = null;
                }
                if (_chunkBatchSizersScratch != null)
                {
                    Array.Clear(_chunkBatchSizersScratch, 0, _chunkBatchSizersScratch.Length);
                    _chunkBatchSizersScratch = null;
                }
            }
            if (_wavePrefetch != null)
            {
                var inFlight = _wavePrefetch.InFlightTask;
                _wavePrefetch.InFlightTask = null;
                if (inFlight != null)
                {
                    try
                    {
                        inFlight.GetAwaiter().GetResult();
                    }
                    catch
                    {
                        // Observe and swallow faults on disposal.
                    }
                }
                for (int k = 0; k < _wavePrefetch.InFlightPages.Length; k++)
                {
                    _wavePrefetch.InFlightPages[k]?.Dispose();
                    _wavePrefetch.InFlightPages[k] = null;
                }
                for (int k = 0; k < _wavePrefetch.ReadyPages.Length; k++)
                {
                    _wavePrefetch.ReadyPages[k]?.Dispose();
                    _wavePrefetch.ReadyPages[k] = null;
                }
                Array.Clear(_wavePrefetch.LastKey0Fallback);
                _wavePrefetch.InFlightCount = 0;
                _wavePrefetch.ReadyCount = 0;
                _wavePrefetch.ReadyEstimatedBytes = 0;
                _wavePrefetch.HeapCount = 0;
            }
            _batchPrefetchBufferedBytes = 0;
            if (_runBatchPrefetches != null)
            {
                for (int i = 0; i < _runBatchPrefetches.Length; i++)
                {
                    var state = _runBatchPrefetches[i];
                    if (state == null)
                    {
                        continue;
                    }
                    var inFlight = state.InFlightTask;
                    state.InFlightTask = null;
                    if (inFlight != null)
                    {
                        try
                        {
                            inFlight.GetAwaiter().GetResult();
                        }
                        catch
                        {
                            // Observe and swallow faults on disposal.
                        }
                    }
                    for (int k = 0; k < state.InFlightPages.Length; k++)
                    {
                        state.InFlightPages[k]?.Dispose();
                        state.InFlightPages[k] = null;
                    }
                    for (int k = 0; k < state.ReadyPages.Length; k++)
                    {
                        state.ReadyPages[k]?.Dispose();
                        state.ReadyPages[k] = null;
                    }
                    state.InFlightCount = 0;
                    state.ReadyIndex = 0;
                    state.ReadyCount = 0;
                }
            }
            if (_runPrefetchTasks != null)
            {
                for (int i = 0; i < _runPrefetchTasks.Length; i++)
                {
                    var task = _runPrefetchTasks[i];
                    _runPrefetchTasks[i] = null;
                    if (task == null)
                    {
                        continue;
                    }
                    try
                    {
                        var page = task.GetAwaiter().GetResult();
                        page?.Dispose();
                    }
                    catch
                    {
                        // Observe and swallow faults on disposal.
                    }
                }
                _activeRunPrefetches = 0;
                _singleRunPrefetchBufferedBytes = 0;
                if (_runPrefetchedEstBytes != null)
                {
                    Array.Clear(_runPrefetchedEstBytes);
                }
            }
            if (_runCurrentPages != null)
            {
                for (int i = 0; i < _runCurrentPages.Length; i++)
                {
                    _runCurrentPages[i]?.Dispose();
                    _runCurrentPages[i] = null;
                }
            }
            if (_runs != null && _stores != null && _runNextPageIdx != null)
            {
                for (int i = 0; i < _runs.Count; i++)
                {
                    var run = _runs[i];
                    for (int j = _runNextPageIdx[i]; j < run.Count; j++)
                    {
                        var pr = run[j];
                        try
                        {
                            _stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                        }
                        catch
                        {
                            // Suppress page-free errors during disposal so remaining pages are still released.
                        }
                    }
                    run.Clear();
                }
            }
            if (_pages != null)
            {
                for (int i = 0; i < _pages.Count; i++)
                {
                    _pages[i].Dispose();
                }
                _pages.Clear();
            }
        }
    }
}
