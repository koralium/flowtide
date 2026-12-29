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

using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Text;

namespace FlowtideDotNet.Core.ColumnStore.Serialization
{
    /// <summary>
    /// Deserializer that aims to not allocate any extra memory except for the buffers that are needed to store the data.
    /// </summary>
    public ref struct EventBatchDeserializer
    {
        private ReadOnlySpan<byte> _schemaBytes;
        private ReadOnlySpan<byte> _recordBatchHeaderBytes;
        private byte[]? _rentedHeaderBytes;
        private byte[]? _rentedSchemaBytes;

        private readonly IMemoryAllocator memoryAllocator;
        private readonly IBatchDecompressor? decompressor;
        private int bufferIndex;
        private int fieldNodeIndex;
        private int readDataIndex;
        private int bufferStart;
        private bool isCompressed;
        private bool _schemaRead;
        private int _buffersLength;
        private FlowtideMemorySlab _slab;
        private ReadOnlySpan<byte> _slabSourceSpan;
        private int _slabWriteOffset;
        private bool _hasSlab;
        private bool _padSlabSlots;

        private static int SlabSlotCapacity(int bufferLength, int totalBodyLength, bool padForMutation)
        {
            if (!padForMutation)
            {
                return (int)(((long)bufferLength + 63L) & ~63L);
            }
            return PaddedSlotCapacity(bufferLength, totalBodyLength);
        }

        private static int PaddedSlotCapacity(int bufferLength, int totalBodyLength)
        {
            // Scale headroom inversely with leaf fullness to absorb in-place inserts without wasting RSS on near-full pages.
            int extra;
            if (totalBodyLength <= 20_480)
            {
                extra = bufferLength >> 1;
            }
            else if (totalBodyLength <= 26_624)
            {
                extra = bufferLength >> 2;
            }
            else
            {
                extra = bufferLength >> 3;
            }
            if (extra < 64)
            {
                extra = 64;
            }
            long target = (long)bufferLength + extra;
            return (int)((target + 63L) & ~63L);
        }

        private static void ValidateFieldCount(int fieldsLength, int nodesLength)
        {
            if (fieldsLength < 0 || fieldsLength > nodesLength)
            {
                throw new InvalidOperationException($"Schema declares {fieldsLength} fields but the record batch only carries {nodesLength} field nodes.");
            }
        }

        public EventBatchDeserializer(IMemoryAllocator memoryAllocator, IBatchDecompressor? decompressor = default)
        {
            this.memoryAllocator = memoryAllocator;
            this.decompressor = decompressor;
        }

        private void ReadSchemaFromSequence(ref SequenceReader<byte> data)
        {
            if (data.TryReadLittleEndian(out int magicNumber))
            {
                if (magicNumber != -1)
                {
                    throw new Exception("Invalid magic number");
                }
            }
            else
            {
                throw new Exception("Failed to read magic number");
            }

            if (!data.TryReadLittleEndian(out int messageLength))
            {
                throw new Exception("Failed to read message length");
            }
            if (data.UnreadSequence.Length < messageLength)
            {
                throw new Exception($"Not enough data to read schema message, have {data.UnreadSequence.Length} bytes left but expected {messageLength} bytes.");
            }

            if (data.UnreadSpan.Length < messageLength)
            {
                _rentedSchemaBytes = ArrayPool<byte>.Shared.Rent(messageLength);
                data.UnreadSequence.Slice(0, messageLength).CopyTo(_rentedSchemaBytes);
                _schemaBytes = _rentedSchemaBytes.AsSpan(0, messageLength);
            }
            else
            {
                _schemaBytes = data.UnreadSpan.Slice(0, messageLength);
            }
            
            data.Advance(messageLength);
        }

        private void ReadRecordBatchHeaderFromSequence(ref SequenceReader<byte> data)
        {
            if (!data.TryReadLittleEndian(out int magicNumber))
            {
                throw new Exception("Failed to read magic number");
            }
            if (magicNumber != -1)
            {
                throw new Exception("Invalid magic number");
            }
            if (!data.TryReadLittleEndian(out int messageLength))
            {
                throw new Exception("Failed to read message length");
            }

            if (data.UnreadSequence.Length < messageLength)
            {
                throw new Exception("Not enough data to read record batch message");
            }

            if (data.UnreadSpan.Length < messageLength)
            {
                _rentedHeaderBytes = ArrayPool<byte>.Shared.Rent(messageLength);
                data.UnreadSequence.Slice(0, messageLength).CopyTo(_rentedHeaderBytes);
                _recordBatchHeaderBytes = _rentedHeaderBytes.AsSpan(0, messageLength);
            }
            else
            {
                _recordBatchHeaderBytes = data.UnreadSpan.Slice(0, messageLength);
            }
            
            data.Advance(messageLength);
        }

        public void SetSchema(ReadOnlySpan<byte> schemaBytes)
        {
            if (BinaryPrimitives.ReadInt32LittleEndian(schemaBytes) == -1)
            {
                // Skip the first 8 bytes to remove the IPC header
                schemaBytes = schemaBytes.Slice(8);
            }
            _schemaBytes = schemaBytes;
            _schemaRead = true;
        }

        public bool HasEnoughBytesForProjection(ref SequenceReader<byte> data, System.Collections.Generic.IReadOnlyList<int>? includeColumns = null)
        {
            var initialPosition = data.Consumed;
            byte[]? rentedSchemaBytes = null;
            byte[]? rentedRbBytes = null;

            int originalFieldNodeIndex = fieldNodeIndex;
            int originalBufferIndex = bufferIndex;

            try
            {
                ReadOnlySpan<byte> schemaSpan;

                if (!_schemaRead)
                {
                    if (!data.TryReadLittleEndian(out int magicNumber) || magicNumber != -1) return false;
                    if (!data.TryReadLittleEndian(out int messageLength)) return false;
                    if (data.Remaining < messageLength) return false;

                    var schemaData = data.Sequence.Slice(data.Position, messageLength);
                    if (schemaData.IsSingleSegment)
                    {
                        schemaSpan = schemaData.FirstSpan;
                    }
                    else
                    {
                        rentedSchemaBytes = ArrayPool<byte>.Shared.Rent(messageLength);
                        schemaData.CopyTo(rentedSchemaBytes);
                        schemaSpan = rentedSchemaBytes.AsSpan(0, messageLength);
                    }
                    data.Advance(messageLength);
                }
                else
                {
                    schemaSpan = _schemaBytes;
                }

                if (!data.TryReadLittleEndian(out int rbMagicNumber) || rbMagicNumber != -1) return false;
                if (!data.TryReadLittleEndian(out int rbMessageLength)) return false;
                if (data.Remaining < rbMessageLength) return false;

                var rbData = data.Sequence.Slice(data.Position, rbMessageLength);
                ReadOnlySpan<byte> rbSpan;
                if (rbData.IsSingleSegment)
                {
                    rbSpan = rbData.FirstSpan;
                }
                else
                {
                    rentedRbBytes = ArrayPool<byte>.Shared.Rent(rbMessageLength);
                    rbData.CopyTo(rentedRbBytes);
                    rbSpan = rentedRbBytes.AsSpan(0, rbMessageLength);
                }

                var rbMessage = MessageStruct.GetRootAsMessage(ref rbSpan, 0);
                if (rbMessage.HeaderType != MessageHeader.RecordBatch || includeColumns == null)
                {
                    return data.Remaining >= rbMessageLength + rbMessage.BodyLength;
                }

                var recordBatchHeader = new RecordBatchStruct(rbSpan, rbMessage.HeaderPosition());
                
                var schemaMessage = MessageStruct.GetRootAsMessage(ref schemaSpan, 0);
                var schema = new SchemaStruct(schemaSpan, schemaMessage.HeaderPosition());

                long maxRequiredBodyBytes = 0;
                
                fieldNodeIndex = 0;
                bufferIndex = 0;

                for (int i = 0; i < schema.FieldsLength; i++)
                {
                    var field = new FieldStruct(schemaSpan, schema.FieldPosition(i));
                    
                    bool include = false;
                    for (int k = 0; k < includeColumns.Count; k++)
                    {
                        if (includeColumns[k] == i)
                        {
                            include = true;
                            break;
                        }
                    }

                    int startBufferIndex = bufferIndex;
                    SkipColumn(in field);
                    
                    if (include)
                    {
                        for (int j = startBufferIndex; j < bufferIndex; j++)
                        {
                            var bufferInfoSpan = rbSpan.Slice(recordBatchHeader.BuffersStartIndex + (j * 16));
                            var bufferOffset = BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan);
                            var bufferLength = BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan.Slice(8));
                            long end = bufferOffset + bufferLength;
                            if (end > maxRequiredBodyBytes)
                            {
                                maxRequiredBodyBytes = end;
                            }
                        }
                    }
                }
                
                return data.Remaining >= rbMessageLength + maxRequiredBodyBytes;
            }
            catch
            {
                return false;
            }
            finally
            {
                fieldNodeIndex = originalFieldNodeIndex;
                bufferIndex = originalBufferIndex;

                if (rentedSchemaBytes != null)
                {
                    ArrayPool<byte>.Shared.Return(rentedSchemaBytes);
                }
                if (rentedRbBytes != null)
                {
                    ArrayPool<byte>.Shared.Return(rentedRbBytes);
                }
                
                data.Rewind(data.Consumed - initialPosition);
            }
        }

        public EventBatchDeserializeResult DeserializeBatch(ref SequenceReader<byte> data, System.Collections.Generic.IReadOnlyList<int>? includeColumns = null)
        {
            return DeserializeBatchCore(ref data, includeColumns, reusableColumns: null, padForMutation: false);
        }

        internal EventBatchDeserializeResult DeserializeBatch(ref SequenceReader<byte> data, bool padForMutation)
        {
            return DeserializeBatchCore(ref data, includeColumns: null, reusableColumns: null, padForMutation);
        }

        internal EventBatchDeserializeResult DeserializeBatchInto(ref SequenceReader<byte> data, Column[] reusableColumns, bool padForMutation = true)
        {
            return DeserializeBatchCore(ref data, includeColumns: null, reusableColumns, padForMutation);
        }

        private EventBatchDeserializeResult DeserializeBatchCore(ref SequenceReader<byte> data, System.Collections.Generic.IReadOnlyList<int>? includeColumns, Column[]? reusableColumns, bool padForMutation)
        {
            var initialPosition = data.Consumed;
            if (!_schemaRead)
            {
                ReadSchemaFromSequence(ref data);
                _schemaRead = true;
            }

            ReadRecordBatchHeaderFromSequence(ref data);
            long headerBytes = data.Consumed - initialPosition;

            var message = MessageStruct.GetRootAsMessage(ref _schemaBytes, 0);

            var headerType = message.HeaderType;

            if (headerType != MessageHeader.Schema)
            {
                throw new Exception("Expecting schema message type as the first message");
            }

            var schema = new SchemaStruct(_schemaBytes, message.HeaderPosition());
            var fieldsLength = schema.FieldsLength;

            var recordBatchMessage = MessageStruct.GetRootAsMessage(ref _recordBatchHeaderBytes, 0);
            var recordBatchHeader = new RecordBatchStruct(_recordBatchHeaderBytes, recordBatchMessage.HeaderPosition());

            if (recordBatchHeader.HasCompression)
            {
                var compressionInfo = recordBatchHeader.Compression;
                if (compressionInfo.Codec != CompressionType.ZSTD)
                {
                    throw new NotSupportedException("Only zstd compression is supported at this time");
                }
                if (compressionInfo.Method != BodyCompressionMethod.BUFFER)
                {
                    throw new NotSupportedException("Only buffer compression method is supported at this time");
                }
                isCompressed = true;
            }

            var batchLength = checked((int)recordBatchHeader.Length);
            bufferStart = recordBatchHeader.BuffersStartIndex;
            _buffersLength = recordBatchHeader.BuffersLength;
            // We size an array from this before reading anything.
            ValidateFieldCount(fieldsLength, recordBatchHeader.NodesLength);
            bool reusing = reusableColumns != null && fieldsLength == reusableColumns.Length;
            IColumn[]? columns = reusing ? null : new IColumn[fieldsLength];
            int builtColumns = 0;
            long bodyLength = recordBatchMessage.BodyLength;
            try
            {
                if (!isCompressed &&
                    includeColumns == null &&
                    memoryAllocator.SupportsSlab &&
                    bodyLength > 0 &&
                    bodyLength <= IMemoryAllocator.MaxSlabBodyLength &&
                    _buffersLength > 0 &&
                    bufferStart >= 0 &&
                    (long)_buffersLength * 16 <= _recordBatchHeaderBytes.Length - bufferStart &&
                    data.UnreadSpan.Length >= bodyLength)
                {
                    long totalSlabBytes = 0;
                    bool canUseSlab = true;
                    long expectedMinOff = 0;
                    for (int b = 0; b < _buffersLength; b++)
                    {
                        var bSpan = _recordBatchHeaderBytes.Slice(bufferStart + (b * 16));
                        long bOff = BinaryPrimitives.ReadInt64LittleEndian(bSpan);
                        long bLen = BinaryPrimitives.ReadInt64LittleEndian(bSpan.Slice(8));
                        if (bLen < 0 || bOff < 0 || bOff > bodyLength - bLen)
                        {
                            canUseSlab = false;
                            break;
                        }
                        if (bLen > 0)
                        {
                            if (bOff < expectedMinOff || bLen > IMemoryAllocator.MaxSlabBodyLength / 2)
                            {
                                canUseSlab = false;
                                break;
                            }
                            expectedMinOff = bOff + bLen;
                            totalSlabBytes += SlabSlotCapacity((int)bLen, (int)bodyLength, padForMutation);
                            if (totalSlabBytes > IMemoryAllocator.MaxSlabBodyLength)
                            {
                                canUseSlab = false;
                                break;
                            }
                        }
                    }

                    if (canUseSlab && totalSlabBytes > 0)
                    {
                        int bodyLen = (int)bodyLength;
                        _slab = memoryAllocator.AllocateSlab((int)totalSlabBytes);
                        _slabSourceSpan = data.UnreadSpan.Slice(0, bodyLen);
                        _slabWriteOffset = 0;
                        _padSlabSlots = padForMutation;
                        _hasSlab = true;
                        data.Advance(bodyLen);
                    }
                }

                for (int i = 0; i < fieldsLength; i++)
                {
                    var field = new FieldStruct(_schemaBytes, schema.FieldPosition(i));
                    if (decompressor != null)
                    {
                        decompressor.ColumnChange(i);
                    }
                    if (includeColumns != null)
                    {
                        bool found = false;
                        for (int k = 0; k < includeColumns.Count; k++)
                        {
                            if (includeColumns[k] == i)
                            {
                                found = true;
                                break;
                            }
                        }
                        if (!found)
                        {
                            SkipColumn(in field);
                            columns![i] = new Column(batchLength, default, default(BitmapList), ArrowTypeId.Null, memoryAllocator);
                            builtColumns = i + 1;
                            continue;
                        }
                    }
                    var column = DeserializeColumn(ref data, in field, in recordBatchHeader, reusing ? reusableColumns![i] : null);
                    if (!reusing)
                    {
                        columns![i] = column;
                    }
                    builtColumns = i + 1;
                }

                if (!_hasSlab && readDataIndex < bodyLength)
                {
                    // Padding at the end of the record batch, advance past the padding
                    var padding = bodyLength - readDataIndex;
                    if (data.Remaining >= padding)
                    {
                        data.Advance(padding);
                        readDataIndex += (int)padding;
                    }
                    else
                    {
                        readDataIndex += (int)data.Remaining;
                        data.Advance(data.Remaining);
                    }
                }
                if (readDataIndex > bodyLength)
                {
                    throw new Exception("Read past the end of the record batch");
                }
                if (fieldNodeIndex < recordBatchHeader.NodesLength)
                {
                    throw new Exception("Not all field nodes were read");
                }
                if (_hasSlab)
                {
                    _hasSlab = false;
                    memoryAllocator.ReleaseSlab(ref _slab);
                    _slabSourceSpan = default;
                    _slabWriteOffset = 0;
                }
            }
            catch
            {
                if (reusing)
                {
                    for (int i = 0; i < builtColumns; i++)
                    {
                        reusableColumns![i].DisposeForPool();
                    }
                }
                else
                {
                    for (int i = 0; i < builtColumns; i++)
                    {
                        columns![i]?.Dispose();
                    }
                }
                if (_hasSlab)
                {
                    _hasSlab = false;
                    memoryAllocator.ReleaseSlab(ref _slab);
                    _slabSourceSpan = default;
                    _slabWriteOffset = 0;
                }
                throw;
            }

            if (_rentedHeaderBytes != null)
            {
                ArrayPool<byte>.Shared.Return(_rentedHeaderBytes);
                _rentedHeaderBytes = null;
            }
            if (_rentedSchemaBytes != null)
            {
                ArrayPool<byte>.Shared.Return(_rentedSchemaBytes);
                _rentedSchemaBytes = null;
            }

            int totalLength = (int)headerBytes + (int)recordBatchMessage.BodyLength;
            return new EventBatchDeserializeResult(reusing ? null! : new EventBatchData(columns!), batchLength, totalLength);
        }

        public DataColumnsDeserializeResult DeserializeDataColumns(ref SequenceReader<byte> data, System.Collections.Generic.IReadOnlyList<int>? includeColumns = null)
        {
            if (!_schemaRead)
            {
                ReadSchemaFromSequence(ref data);
                _schemaRead = true;
            }

            ReadRecordBatchHeaderFromSequence(ref data);

            var message = MessageStruct.GetRootAsMessage(ref _schemaBytes, 0);

            var headerType = message.HeaderType;

            if (headerType != MessageHeader.Schema)
            {
                throw new Exception("Expecting schema message type as the first message");
            }

            var schema = new SchemaStruct(_schemaBytes, message.HeaderPosition());
            var fieldsLength = schema.FieldsLength;

            var recordBatchMessage = MessageStruct.GetRootAsMessage(ref _recordBatchHeaderBytes, 0);
            var recordBatchHeader = new RecordBatchStruct(_recordBatchHeaderBytes, recordBatchMessage.HeaderPosition());

            if (recordBatchHeader.HasCompression)
            {
                var compressionInfo = recordBatchHeader.Compression;
                if (compressionInfo.Codec != CompressionType.ZSTD)
                {
                    throw new NotSupportedException("Only zstd compression is supported at this time");
                }
                if (compressionInfo.Method != BodyCompressionMethod.BUFFER)
                {
                    throw new NotSupportedException("Only buffer compression method is supported at this time");
                }
                isCompressed = true;
            }

            bufferStart = recordBatchHeader.BuffersStartIndex;
            _buffersLength = recordBatchHeader.BuffersLength;
            ValidateFieldCount(fieldsLength, recordBatchHeader.NodesLength);
            IDataColumn[] columns = new IDataColumn[fieldsLength];
            int builtColumns = 0;
            int batchLength;
            try
            {
                for (int i = 0; i < fieldsLength; i++)
                {
                    var field = new FieldStruct(_schemaBytes, schema.FieldPosition(i));
                    if (decompressor != null)
                    {
                        decompressor.ColumnChange(i);
                    }
                    if (includeColumns != null)
                    {
                        bool found = false;
                        for (int k = 0; k < includeColumns.Count; k++)
                        {
                            if (includeColumns[k] == i)
                            {
                                found = true;
                                break;
                            }
                        }
                        if (!found)
                        {
                            SkipColumn(in field);
                            columns[i] = new NullColumn(0); // Dummy column for data columns
                            builtColumns = i + 1;
                            continue;
                        }
                    }
                    var fieldNode = ReadNextFieldNode(in recordBatchHeader);
                    var dataColumnResult = DeserializeDataColumn(ref data, in field, in recordBatchHeader, checked((int)fieldNode.Length));
                    columns[i] = dataColumnResult.dataColumn;
                    builtColumns = i + 1;
                }

                if (readDataIndex < recordBatchMessage.BodyLength)
                {
                    // Padding at the end of the record batch, advance past the padding
                    var padding = recordBatchMessage.BodyLength - readDataIndex;
                    if (data.Remaining >= padding)
                    {
                        data.Advance(padding);
                        readDataIndex += (int)padding;
                    }
                    else
                    {
                        readDataIndex += (int)data.Remaining;
                        data.Advance(data.Remaining);
                    }
                }
                if (readDataIndex > recordBatchMessage.BodyLength)
                {
                    throw new Exception("Read past the end of the record batch");
                }
                if (fieldNodeIndex < recordBatchHeader.NodesLength)
                {
                    throw new Exception("Not all field nodes were read");
                }

                // This read can throw on a corrupt header.
                batchLength = checked((int)recordBatchHeader.Length);
            }
            catch
            {
                for (int i = 0; i < builtColumns; i++)
                {
                    columns[i]?.Dispose(memoryAllocator);
                }
                throw;
            }

            if (_rentedHeaderBytes != null)
            {
                ArrayPool<byte>.Shared.Return(_rentedHeaderBytes);
                _rentedHeaderBytes = null;
            }
            if (_rentedSchemaBytes != null)
            {
                ArrayPool<byte>.Shared.Return(_rentedSchemaBytes);
                _rentedSchemaBytes = null;
            }

            return new DataColumnsDeserializeResult(columns, batchLength);
        }

        private FieldNodeStruct ReadNextFieldNode(ref readonly RecordBatchStruct recordBatchStruct)
        {
            var fieldNode = recordBatchStruct.Nodes(fieldNodeIndex);
            fieldNodeIndex++;
            return fieldNode;
        }

        private Column DeserializeColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            Column? targetColumn = null)
        {
            var fieldNode = ReadNextFieldNode(in recordBatchStruct);

            // We read this before allocating, it can throw.
            var nodeLength = checked((int)fieldNode.Length);
            var nodeNullCount = checked((int)fieldNode.NullCount);

            BitmapList validityList = default;
            var typeType = fieldStruct.TypeType;

            if (typeType == ArrowType.Null)
            {
                if (targetColumn != null)
                {
                    targetColumn.Assign(nodeNullCount, null, default(BitmapList), ArrowTypeId.Null, memoryAllocator);
                    return targetColumn;
                }
                return new Column(nodeNullCount, default, default(BitmapList), ArrowTypeId.Null, memoryAllocator);
            }

            if (typeType != ArrowType.Union)
            {
                if (ReadSizedBuffer(ref data, out var validityMemory, out var validityByteCount, ((long)nodeLength + 7) / 8, required: nodeNullCount > 0))
                {
                    if (validityMemory.Length > validityByteCount)
                    {
                        validityMemory.Span.Slice(validityByteCount).Clear();
                    }
                    validityList = new BitmapList(validityMemory, nodeLength);
                }
            }
            else
            {
                // A union keeps its nulls inside the union column
                nodeNullCount = 0;
            }

            var reusableDataColumn = targetColumn?.DetachPooledDataColumn();
            DataColumnResult dataColumnResult = default;
            try
            {
                dataColumnResult = DeserializeDataColumn(ref data, in fieldStruct, in recordBatchStruct, nodeLength, reusableDataColumn);
                // The local moves into the column and is not used again.
                if (targetColumn != null)
                {
#pragma warning disable RS0042
                    targetColumn.Assign(nodeNullCount, dataColumnResult.dataColumn, validityList, dataColumnResult.arrowTypeId, memoryAllocator);
#pragma warning restore RS0042
                    return targetColumn;
                }
#pragma warning disable RS0042
                var finalColumn = new Column(nodeNullCount, dataColumnResult.dataColumn, validityList, dataColumnResult.arrowTypeId, memoryAllocator);
#pragma warning restore RS0042

                return finalColumn;
            }
            catch
            {
                // The struct has no finalizer so we free it here.
                validityList.Dispose(memoryAllocator);
                dataColumnResult.dataColumn?.Dispose(memoryAllocator);
                throw;
            }
        }

        private struct DataColumnResult
        {
            public IDataColumn dataColumn;
            public ArrowTypeId arrowTypeId;

            public DataColumnResult(IDataColumn dataColumn, ArrowTypeId arrowTypeId)
            {
                this.dataColumn = dataColumn;
                this.arrowTypeId = arrowTypeId;
            }
        }

        private DataColumnResult DeserializeDataColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            switch (fieldStruct.TypeType)
            {
                case ArrowType.Null:
                    return new DataColumnResult(DeserializeNullColumn(in fieldStruct, in recordBatchStruct, length), ArrowTypeId.Null);
                case ArrowType.Int:
                    return new DataColumnResult(DeserializeIntegerColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Int64);
                case ArrowType.Bool:
                    return new DataColumnResult(DeserializeBoolColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Boolean);
                case ArrowType.Utf8:
                    return new DataColumnResult(DeserializeStringColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.String);
                case ArrowType.Binary:
                    return new DataColumnResult(DeserializeBinaryColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Binary);
                case ArrowType.FixedSizeBinary:
                    return DeserializeFixedSizeBinaryColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable);
                case ArrowType.FloatingPoint:
                    return new DataColumnResult(DeserializeDoubleColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Double);
                case ArrowType.List:
                    return new DataColumnResult(DeserializeListColumn(ref data, in fieldStruct, in recordBatchStruct, length), ArrowTypeId.List);
                case ArrowType.Map:
                    return new DataColumnResult(DeserializeMapColumn(ref data, in fieldStruct, in recordBatchStruct, length), ArrowTypeId.Map);
                case ArrowType.Union:
                    return new DataColumnResult(DeserializeUnionColumn(ref data, in fieldStruct, in recordBatchStruct, length), ArrowTypeId.Union);
                case ArrowType.Struct_:
                    return new DataColumnResult(DeserializeStructColumn(ref data, in fieldStruct, in recordBatchStruct, length), ArrowTypeId.Struct);
                default:
                    throw new NotImplementedException(fieldStruct.TypeType.ToString());
            }
        }

        private NullColumn DeserializeNullColumn(ref readonly FieldStruct fieldStruct, ref readonly RecordBatchStruct recordBatchStruct, int length)
        {
            return new NullColumn(length);
        }

        private UnionColumn DeserializeUnionColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length)
        {
            bool hasTypeMemory = ReadSizedBuffer(ref data, out var typeMemory, length);
            bool hasOffsetMemory = false;
            FlowtideMemory offsetMemory = default;

            List<IDataColumn> children = new List<IDataColumn>();
            try
            {
                hasOffsetMemory = ReadSizedBuffer(ref data, out offsetMemory, (long)length * sizeof(int));

                var childrenCount = fieldStruct.ChildrenLength;

                var nullFieldNode = ReadNextFieldNode(in recordBatchStruct);
                children.Add(new NullColumn(checked((int)nullFieldNode.Length)));

                for (int i = 1; i < childrenCount; i++)
                {
                    var child = fieldStruct.Children(i);
                    var fieldNode = ReadNextFieldNode(in recordBatchStruct);
                    ExceptEmptyBuffer(ref data);
                    children.Add(DeserializeDataColumn(ref data, in child, in recordBatchStruct, checked((int)fieldNode.Length)).dataColumn);
                }

                if (hasTypeMemory != hasOffsetMemory)
                {
                    throw new InvalidOperationException("Union column must have both type and offset memory");
                }

                if (hasTypeMemory)
                {
                    // The constructor can throw on corrupt input so it runs inside the try.
                    return new UnionColumn(children, typeMemory, offsetMemory, length, memoryAllocator);
                }
            }
            catch
            {
                memoryAllocator.Free(ref typeMemory);
                memoryAllocator.Free(ref offsetMemory);
                for (int i = 0; i < children.Count; i++)
                {
                    children[i].Dispose(memoryAllocator);
                }
                throw;
            }

            // Dispose the children
            for (int i = 0; i < children.Count; i++)
            {
                children[i].Dispose(memoryAllocator);
            }
            return new UnionColumn(memoryAllocator);
        }

        private MapColumn DeserializeMapColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length)
        {
            if (fieldStruct.ChildrenLength != 1)
            {
                throw new InvalidOperationException("Map column must have exactly one child of type struct with two columns");
            }

            var structField = fieldStruct.Children(0);

            if (structField.ChildrenLength != 2)
            {
                throw new InvalidOperationException("Map column struct must have exactly two children");
            }

            var listFieldNode = ReadNextFieldNode(in recordBatchStruct);

            var keyField = structField.Children(0);
            var valueField = structField.Children(1);

            bool readOffsets = ReadSizedBuffer(ref data, out var offsetMemory, ((long)length + 1) * sizeof(int), required: length > 0);

            Column? keyColumn = null;
            Column valueColumn;
            try
            {
                // Read validity buffer, skipped here
                ExceptEmptyBuffer(ref data);

                keyColumn = DeserializeColumn(ref data, in keyField, in recordBatchStruct);
                valueColumn = DeserializeColumn(ref data, in valueField, in recordBatchStruct);
            }
            catch
            {
                memoryAllocator.Free(ref offsetMemory);
                keyColumn?.Dispose();
                throw;
            }

            if (readOffsets)
            {
                int lastOffset = LastOffset(in offsetMemory, length);
                if (keyColumn.Count != valueColumn.Count || lastOffset < 0 || lastOffset > keyColumn.Count)
                {
                    int keys = keyColumn.Count;
                    int values = valueColumn.Count;
                    memoryAllocator.Free(ref offsetMemory);
                    keyColumn.Dispose();
                    valueColumn.Dispose();
                    throw new InvalidOperationException($"The offsets of a map end at {lastOffset}; it holds {keys} keys and {values} values.");
                }
                return new MapColumn(keyColumn, valueColumn, offsetMemory, length + 1, memoryAllocator);
            }

            // This should not happen normally
            keyColumn.Dispose();
            valueColumn.Dispose();
            return new MapColumn(memoryAllocator);

        }

        private ListColumn DeserializeListColumn(
            ref SequenceReader<byte> data,
            scoped ref readonly FieldStruct fieldStruct,
            scoped ref readonly RecordBatchStruct recordBatchStruct,
            int length)
        {
            if (fieldStruct.ChildrenLength != 1)
            {
                throw new InvalidOperationException("List column must have exactly one child");
            }

            var child = fieldStruct.Children(0);

            bool readOffsets = ReadSizedBuffer(ref data, out var offsetMemory, ((long)length + 1) * sizeof(int), required: length > 0);

            Column internalColumn;
            try
            {
                internalColumn = DeserializeColumn(ref data, in child, in recordBatchStruct);
            }
            catch
            {
                memoryAllocator.Free(ref offsetMemory);
                throw;
            }

            if (readOffsets)
            {
                int lastOffset = LastOffset(in offsetMemory, length);
                if (lastOffset < 0 || lastOffset > internalColumn.Count)
                {
                    int elements = internalColumn.Count;
                    memoryAllocator.Free(ref offsetMemory);
                    internalColumn.Dispose();
                    throw new InvalidOperationException($"The offsets of a list end at {lastOffset}; it holds {elements} elements.");
                }
                return new ListColumn(internalColumn, offsetMemory, length + 1, memoryAllocator);
            }
            // If there was no offsets, ignore the read internal column since the column is empty
            // This should not happen normally
            internalColumn.Dispose();
            return new ListColumn(memoryAllocator);
        }

        private DoubleColumn DeserializeDoubleColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            if (ReadSizedBuffer(ref data, out var memory, (long)length * sizeof(double)))
            {
                if (reusable is DoubleColumn existing)
                {
                    existing.Reset(memory, length);
                    return existing;
                }
                return new DoubleColumn(memory, length, memoryAllocator);
            }
            if (reusable is DoubleColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new DoubleColumn(memoryAllocator);
        }

        private DataColumnResult DeserializeFixedSizeBinaryColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            if (fieldStruct.CustomMetadataLength < 1)
            {
                throw new InvalidOperationException("Fixed size binary column must have custom metadata to mark which data type it is");
            }

            bool foundExtension = false;
            ReadOnlySpan<byte> valueBytes = default;
            for (int i = 0; i < fieldStruct.CustomMetadataLength; i++)
            {
                var customMetadata = fieldStruct.CustomMetadata(i);

                if (customMetadata.KeyBytes.SequenceEqual("ARROW:extension:name"u8))
                {
                    valueBytes = customMetadata.ValueBytes;
                    foundExtension = true;
                }
            }

            if (!foundExtension)
            {
                throw new InvalidOperationException("Fixed size binary column must have custom metadata to mark which data type it is");
            }

            if (valueBytes.SequenceEqual("flowtide.floatingdecimaltype"u8))
            {
                return new DataColumnResult(DeserializeDecimalColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Decimal128);
            }
            if (valueBytes.SequenceEqual("flowtide.timestamptz"u8))
            {
                return new DataColumnResult(DeserializeTimestampTzColumn(ref data, in fieldStruct, in recordBatchStruct, length, reusable), ArrowTypeId.Timestamp);
            }
            if (valueBytes.SequenceEqual("flowtide.rowref"u8))
            {
                int byteWidth = fieldStruct.TypeAsFixedSizeBinary().ByteWidth;
                if (byteWidth != sizeof(ulong))
                {
                    throw new InvalidOperationException($"A flowtide.rowref column must be 8 bytes wide, this one is {byteWidth}.");
                }
                return new DataColumnResult(DeserializeRowRefColumn(ref data, length, reusable), ArrowTypeId.RowRef);
            }

            throw new NotImplementedException(Encoding.UTF8.GetString(valueBytes));
        }

        private TimestampTzColumn DeserializeTimestampTzColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            if (ReadSizedBuffer(ref data, out var memory, (long)length * System.Runtime.CompilerServices.Unsafe.SizeOf<TimestampTzValue>()))
            {
                if (reusable is TimestampTzColumn existing)
                {
                    existing.Reset(memory, length);
                    return existing;
                }
                return new TimestampTzColumn(memory, length, memoryAllocator);
            }
            if (reusable is TimestampTzColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new TimestampTzColumn(memoryAllocator);
        }

        private RowRefColumn DeserializeRowRefColumn(ref SequenceReader<byte> data, int length, IDataColumn? reusable = null)
        {
            var hasValues = TryReadNextBuffer(ref data, out var memory, out var byteCount);
            if (byteCount < (long)length * sizeof(ulong))
            {
                if (hasValues)
                {
                    memoryAllocator.Free(ref memory);
                }
                throw new InvalidOperationException($"A flowtide.rowref column of {length} rows needs {(long)length * sizeof(ulong)} bytes, this one has {byteCount}.");
            }
            if (hasValues)
            {
                if (reusable is RowRefColumn existing)
                {
                    existing.Reset(memory, length);
                    return existing;
                }
                return new RowRefColumn(memory, length, memoryAllocator);
            }
            if (reusable is RowRefColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new RowRefColumn(memoryAllocator);
        }

        private DecimalColumn DeserializeDecimalColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            if (ReadSizedBuffer(ref data, out var memory, (long)length * sizeof(decimal)))
            {
                if (reusable is DecimalColumn existing)
                {
                    existing.Reset(memory, length);
                    return existing;
                }
                return new DecimalColumn(memory, length, memoryAllocator);
            }
            if (reusable is DecimalColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new DecimalColumn(memoryAllocator);
        }

        private BinaryColumn DeserializeBinaryColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            bool haveOffsetBuffer = ReadSizedBuffer(ref data, out var offsetMemory, ((long)length + 1) * sizeof(int), required: length > 0);
            bool haveDataBuffer;
            FlowtideMemory dataMemory;
            try
            {
                haveDataBuffer = TryReadNextBuffer(ref data, out dataMemory, out var dataBytes);
                if (haveDataBuffer && !haveOffsetBuffer)
                {
                    memoryAllocator.Free(ref dataMemory);
                    throw new InvalidOperationException("Data buffer found without offset buffer");
                }
                if (haveOffsetBuffer)
                {
                    int lastOffset = LastOffset(in offsetMemory, length);
                    if (lastOffset < 0 || lastOffset > (haveDataBuffer ? dataBytes : 0))
                    {
                        if (haveDataBuffer)
                        {
                            memoryAllocator.Free(ref dataMemory);
                        }
                        throw new InvalidOperationException($"The offsets of a column end at {lastOffset}; its data holds {(haveDataBuffer ? dataBytes : 0)} bytes.");
                    }
                }
            }
            catch
            {
                memoryAllocator.Free(ref offsetMemory);
                throw;
            }
            if (!haveOffsetBuffer)
            {
                if (reusable is BinaryColumn existingEmpty)
                {
                    existingEmpty.ResetEmpty(memoryAllocator);
                    return existingEmpty;
                }
                return new BinaryColumn(memoryAllocator);
            }
            if (reusable is BinaryColumn existing)
            {
                existing.Reset(offsetMemory, length + 1, dataMemory);
                return existing;
            }
            return new BinaryColumn(offsetMemory, length + 1, dataMemory, memoryAllocator);
        }

        private IntegerColumn DeserializeIntegerColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            var intType = fieldStruct.TypeAsInt();
            // We read this before allocating, it can throw.
            var bitWidth = intType.BitWidth;
            if (ReadSizedBuffer(ref data, out var memory, (long)length * (bitWidth / 8)))
            {
                if (reusable is IntegerColumn existing)
                {
                    existing.Reset(memoryAllocator, memory, length, bitWidth);
                    return existing;
                }
                return new IntegerColumn(memoryAllocator, memory, length, bitWidth);
            }
            if (reusable is IntegerColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new IntegerColumn(memoryAllocator);
        }

        private BoolColumn DeserializeBoolColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            if (ReadSizedBuffer(ref data, out var memory, out var byteCount, ((long)length + 7) / 8))
            {
                if (memory.Length > byteCount)
                {
                    memory.Span.Slice(byteCount).Clear();
                }
                if (reusable is BoolColumn existing)
                {
                    existing.Reset(memory, length);
                    return existing;
                }
                return new BoolColumn(memory, length, memoryAllocator);
            }
            if (reusable is BoolColumn existingEmpty)
            {
                existingEmpty.ResetEmpty();
                return existingEmpty;
            }
            return new BoolColumn(memoryAllocator);
        }

        private StringColumn DeserializeStringColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length,
            IDataColumn? reusable = null)
        {
            bool haveOffsetBuffer = ReadSizedBuffer(ref data, out var offsetMemory, ((long)length + 1) * sizeof(int), required: length > 0);
            bool haveDataBuffer;
            FlowtideMemory dataMemory;
            try
            {
                haveDataBuffer = TryReadNextBuffer(ref data, out dataMemory, out var dataBytes);
                if (haveDataBuffer && !haveOffsetBuffer)
                {
                    memoryAllocator.Free(ref dataMemory);
                    throw new InvalidOperationException("Data buffer found without offset buffer");
                }
                if (haveOffsetBuffer)
                {
                    int lastOffset = LastOffset(in offsetMemory, length);
                    if (lastOffset < 0 || lastOffset > (haveDataBuffer ? dataBytes : 0))
                    {
                        if (haveDataBuffer)
                        {
                            memoryAllocator.Free(ref dataMemory);
                        }
                        throw new InvalidOperationException($"The offsets of a column end at {lastOffset}; its data holds {(haveDataBuffer ? dataBytes : 0)} bytes.");
                    }
                }
            }
            catch
            {
                memoryAllocator.Free(ref offsetMemory);
                throw;
            }
            if (!haveOffsetBuffer)
            {
                if (reusable is StringColumn existingEmpty)
                {
                    existingEmpty.ResetEmpty(memoryAllocator);
                    return existingEmpty;
                }
                return new StringColumn(memoryAllocator);
            }
            if (reusable is StringColumn existing)
            {
                existing.Reset(offsetMemory, length + 1, dataMemory);
                return existing;
            }
            return new StringColumn(offsetMemory, length + 1, dataMemory, memoryAllocator);
        }

        private StructColumn DeserializeStructColumn(
            ref SequenceReader<byte> data,
            ref readonly FieldStruct fieldStruct,
            ref readonly RecordBatchStruct recordBatchStruct,
            int length)
        {
            var childLength = fieldStruct.ChildrenLength;
            // We size two arrays from this before reading children.
            ValidateFieldCount(childLength, recordBatchStruct.NodesLength);

            Column[] children = new Column[childLength];

            // This array might be able to be improved
            string[] fieldNames = new string[childLength];
            int builtChildren = 0;
            try
            {
                for (int i = 0; i < childLength; i++)
                {
                    var field = fieldStruct.Children(i);
                    fieldNames[i] = Encoding.UTF8.GetString(field.GetNameBytes());
                    children[i] = DeserializeColumn(ref data, ref field, in recordBatchStruct);
                    builtChildren = i + 1;
                    if (children[i].Count != length)
                    {
                        throw new InvalidOperationException($"A field of a struct of {length} rows holds {children[i].Count}.");
                    }
                }
            }
            catch
            {
                for (int i = 0; i < builtChildren; i++)
                {
                    children[i]?.Dispose();
                }
                throw;
            }

            StructHeader structHeader = StructHeader.Create(fieldNames);
            return new StructColumn(structHeader, children, length);
        }

        private void ExceptEmptyBuffer(ref SequenceReader<byte> data)
        {
            if (bufferIndex >= _buffersLength)
            {
                throw new InvalidOperationException("Record batch does not contain the requested buffer");
            }
            var bufferInfoSpan = _recordBatchHeaderBytes.Slice(bufferStart + (bufferIndex * 16));
            var bufferOffset = checked((int)BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan));
            var bufferLength = checked((int)BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan.Slice(8)));
            bufferIndex++;

            var difference = bufferOffset - readDataIndex;
            if (difference != 0)
            {
                readDataIndex += difference;
                if (!_hasSlab)
                {
                    data.Advance(difference);
                }
            }

            if (bufferLength != 0)
            {
                throw new InvalidOperationException("Expected empty buffer");
            }
        }

        // A buffer too small for its rows, or missing, is refused
        private bool ReadSizedBuffer(ref SequenceReader<byte> data, out FlowtideMemory memory, long neededBytes, bool required = true)
        {
            return ReadSizedBuffer(ref data, out memory, out _, neededBytes, required);
        }

        private bool ReadSizedBuffer(ref SequenceReader<byte> data, out FlowtideMemory memory, out int byteCount, long neededBytes, bool required = true)
        {
            bool hasBuffer = TryReadNextBuffer(ref data, out memory, out byteCount);
            if (hasBuffer ? byteCount < neededBytes : (required && neededBytes > 0))
            {
                if (hasBuffer)
                {
                    memoryAllocator.Free(ref memory);
                }
                throw new InvalidOperationException($"A buffer of {byteCount} bytes cannot hold its column's rows, which need {neededBytes}.");
            }
            return hasBuffer;
        }

        // A column's last offset; -1 when it has none
        private static int LastOffset(in FlowtideMemory offsetMemory, int length)
        {
            var offsets = offsetMemory.Span;
            if (length < 0 || ((long)length + 1) * sizeof(int) > offsets.Length)
            {
                return -1;
            }
            return BinaryPrimitives.ReadInt32LittleEndian(offsets.Slice(length * sizeof(int)));
        }

        /// <summary>
        /// Must not throw after allocating, the caller cannot free it.
        /// </summary>
        private bool TryReadNextBuffer(ref SequenceReader<byte> data, out FlowtideMemory memory)
        {
            return TryReadNextBuffer(ref data, out memory, out _);
        }

        // byteCount is the size of the data, the memory can be larger
        private bool TryReadNextBuffer(ref SequenceReader<byte> data, out FlowtideMemory memory, out int byteCount)
        {
            // Without this we walk past the buffer table.
            if (bufferIndex >= _buffersLength)
            {
                throw new InvalidOperationException("Record batch does not contain the requested buffer");
            }
            var bufferInfoSpan = _recordBatchHeaderBytes.Slice(bufferStart + (bufferIndex * 16));
            if (_hasSlab)
            {
                long rawOff = BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan);
                long rawLen = BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan.Slice(8));
                bufferIndex++;

                if (rawLen < 0 || rawOff < 0 || rawOff > _slabSourceSpan.Length - rawLen)
                {
                    throw new InvalidOperationException("Invalid buffer bounds in record batch header");
                }
                int off = (int)rawOff;
                int len = (int)rawLen;
                if (len == 0)
                {
                    readDataIndex = off;
                    memory = default;
                    byteCount = 0;
                    return false;
                }

                int slotCap = SlabSlotCapacity(len, _slabSourceSpan.Length, _padSlabSlots);
                var src = _slabSourceSpan.Slice(off, len);
                if (_slabWriteOffset > _slab.BodyLength - slotCap)
                {
                    throw new InvalidOperationException("Slab capacity exceeded while reading record batch buffer");
                }
                memory = _slab.CreateSlice(_slabWriteOffset, slotCap);
                _slabWriteOffset += slotCap;
                src.CopyTo(memory.Span);
                readDataIndex = off + len;
                byteCount = len;
                return true;
            }
            var bufferOffset = checked((int)BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan));
            var bufferLength = checked((int)BinaryPrimitives.ReadInt64LittleEndian(bufferInfoSpan.Slice(8)));
            bufferIndex++;

            // A negative length makes the guards below always false.
            if (bufferLength < 0)
            {
                throw new InvalidOperationException("Negative buffer length in record batch header");
            }

            var difference = bufferOffset - readDataIndex;
            if (difference != 0)
            {
                readDataIndex += difference;
                data.Advance(difference);
            }

            if (bufferLength == 0)
            {
                memory = default;
                byteCount = 0;
                return false;
            }

            if (isCompressed)
            {
                // The 8 byte length prefix is inside bufferLength.
                if (bufferLength < 8)
                {
                    throw new InvalidOperationException("Compressed buffer is too small to contain the uncompressed length");
                }
                if (!data.TryReadLittleEndian(out long uncompressedLength))
                {
                    throw new InvalidOperationException("Failed to read uncompressed length");
                }
                if (uncompressedLength == -1)
                {
                    if (data.Remaining < bufferLength - 8)
                    {
                        throw new InvalidOperationException("Not enough data to read buffer");
                    }
                    byteCount = bufferLength - 8;
                    memory = memoryAllocator.AllocateMemory(bufferLength - 8);
                    data.TryCopyTo(memory.Span.Slice(0, bufferLength - 8));
                    readDataIndex += bufferLength;
                    data.Advance(bufferLength - 8);
                }
                else
                {
                    if (uncompressedLength < 0 || uncompressedLength > int.MaxValue)
                    {
                        throw new InvalidOperationException("Invalid uncompressed buffer length");
                    }
                    if (data.UnreadSpan.Length < (bufferLength - 8))
                    {
                        throw new InvalidOperationException("Not enough data to read compressed buffer");
                    }
                    // We slice before allocating.
                    var compressedData = data.UnreadSpan.Slice(0, bufferLength - 8);
                    memory = memoryAllocator.AllocateMemory((int)uncompressedLength);
                    try
                    {
                        byteCount = decompressor!.Unwrap(compressedData, memory.Span);
                    }
                    catch
                    {
                        memoryAllocator.Free(ref memory);
                        throw;
                    }
                    readDataIndex += bufferLength;
                    data.Advance(bufferLength - 8);
                }
            }
            else
            {
                if (data.Remaining < bufferLength)
                {
                    throw new InvalidOperationException("Not enough data to read buffer");
                }
                byteCount = bufferLength;
                memory = memoryAllocator.AllocateMemory(bufferLength);
                data.TryCopyTo(memory.Span.Slice(0, bufferLength));
                readDataIndex += bufferLength;
                data.Advance(bufferLength);
            }


            return true;
        }

        private void SkipColumn(ref readonly FieldStruct fieldStruct)
        {
            fieldNodeIndex++;

            if (fieldStruct.TypeType == ArrowType.Null)
            {
                return;
            }

            if (fieldStruct.TypeType != ArrowType.Union)
            {
                bufferIndex++; // validity
            }

            SkipDataColumn(in fieldStruct);
        }

        private void SkipDataColumn(ref readonly FieldStruct fieldStruct)
        {
            switch (fieldStruct.TypeType)
            {
                case ArrowType.Null:
                    break;
                case ArrowType.Int:
                case ArrowType.Bool:
                case ArrowType.FloatingPoint:
                case ArrowType.FixedSizeBinary:
                    bufferIndex++;
                    break;
                case ArrowType.Utf8:
                case ArrowType.Binary:
                    bufferIndex += 2;
                    break;
                case ArrowType.List:
                    bufferIndex++;
                    var listChild = fieldStruct.Children(0);
                    SkipColumn(in listChild);
                    break;
                case ArrowType.Map:
                    var mapChild = fieldStruct.Children(0);
                    fieldNodeIndex++;
                    bufferIndex += 2; // offset and ExceptEmptyBuffer
                    var keyField = mapChild.Children(0);
                    var valueField = mapChild.Children(1);
                    SkipColumn(in keyField);
                    SkipColumn(in valueField);
                    break;
                case ArrowType.Union:
                    bufferIndex += 2;
                    fieldNodeIndex++; // null field node
                    for (int i = 1; i < fieldStruct.ChildrenLength; i++)
                    {
                        var child = fieldStruct.Children(i);
                        fieldNodeIndex++;
                        bufferIndex++;
                        SkipDataColumn(in child);
                    }
                    break;
                case ArrowType.Struct_:
                    for (int i = 0; i < fieldStruct.ChildrenLength; i++)
                    {
                        var child = fieldStruct.Children(i);
                        SkipColumn(in child);
                    }
                    break;
                default:
                    throw new NotImplementedException(fieldStruct.TypeType.ToString());
            }
        }
    }
}
