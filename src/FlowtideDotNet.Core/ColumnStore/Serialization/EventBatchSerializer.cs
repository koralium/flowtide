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

using FlowtideDotNet.Core.ColumnStore.Serialization.Serializer;
using System.Buffers;
using System.Buffers.Binary;
using ZstdSharp;

namespace FlowtideDotNet.Core.ColumnStore.Serialization
{
    public class EventBatchSerializer
    {
        // Build scratch, per thread since checkpoint commit and cache eviction serialize concurrently
        [ThreadStatic]
        private static int[]? t_vtable;

        [ThreadStatic]
        private static int[]? t_vtables;

        [ThreadStatic]
        private static int[]? t_stackPointers;

        private static void RentScratch(int fieldNodeCount, out int[] vtable, out int[] vtables, out int[] stackPointers)
        {
            var size = Math.Max(256, fieldNodeCount * 2);
            if (t_vtable == null || t_vtable.Length < size)
            {
                t_vtable = new int[size];
                t_vtables = new int[size];
                t_stackPointers = new int[size];
            }
            vtable = t_vtable;
            vtables = t_vtables!;
            stackPointers = t_stackPointers!;
        }

        public SerializationEstimation GetSerializationEstimation(ReadOnlySpan<IColumn> columns)
        {
            SerializationEstimation serializationEstimation = new SerializationEstimation();

            for (int i = 0; i < columns.Length; i++)
            {
                var estimate = columns[i].GetSerializationEstimate();
                serializationEstimation.fieldNodeCount += estimate.fieldNodeCount;
                serializationEstimation.bodyLength += estimate.bodyLength;
                serializationEstimation.bufferCount += estimate.bufferCount;
            }
            return serializationEstimation;
        }

        public SerializationEstimation GetSerializationEstimation(IDataColumn[] dataColumns)
        {
            SerializationEstimation serializationEstimation = new SerializationEstimation();

            for (int i = 0; i < dataColumns.Length; i++)
            {
                var estimate = dataColumns[i].GetSerializationEstimate();
                serializationEstimation.fieldNodeCount += estimate.fieldNodeCount;
                serializationEstimation.bodyLength += estimate.bodyLength;
                serializationEstimation.bufferCount += estimate.bufferCount;
            }
            return serializationEstimation;
        }

        public int GetEstimatedBufferSize(SerializationEstimation serializationEstimation)
        {
            var overhead = (200 + (serializationEstimation.fieldNodeCount * 100)) * 2;
            return serializationEstimation.bodyLength + overhead + (serializationEstimation.bufferCount * 16);
        }

        /// <summary>
        /// Serializes an event batch data to an IBufferWriter
        /// </summary>
        /// <param name="bufferWriter">The writer to serialize to</param>
        /// <param name="columns">The data to serialize</param>
        public void SerializeEventBatch(IBufferWriter<byte> bufferWriter, ReadOnlySpan<IColumn> columns, int count, IBatchCompressor? compressor = default)
        {
            var estimation = GetSerializationEstimation(columns);
            var size = GetEstimatedBufferSize(estimation);
            var buffer = bufferWriter.GetSpan(size);
            var writtenData = SerializeEventBatch(buffer, estimation, columns, count, compressor);
            bufferWriter.Advance(writtenData);
        }

        /// <summary>
        /// Serializes an array of data columns to an IBufferWriter
        /// </summary>
        /// <param name="bufferWriter"></param>
        /// <param name="dataColumns"></param>
        /// <param name="count"></param>
        /// <param name="compressor"></param>
        public void SerializeDataColumns(IBufferWriter<byte> bufferWriter, IDataColumn[] dataColumns, int count, IBatchCompressor? compressor = default)
        {
            var estimation = GetSerializationEstimation(dataColumns);
            var size = GetEstimatedBufferSize(estimation);
            var buffer = bufferWriter.GetSpan(size);
            var writtenData = SerializeDataColumns(buffer, estimation, dataColumns, count, compressor);
            bufferWriter.Advance(writtenData);
        }

        /// <summary>
        /// Serializes a batch directly to a span.
        /// This method enables writing directly to a span without the need for a buffer writer.
        /// This is required for flowtide to write compressed buffers since the recordbatch header must be updated when the data is written.
        /// </summary>
        /// <param name="destination"></param>
        /// <param name="serializationEstimation"></param>
        /// <param name="columns"></param>
        /// <param name="count"></param>
        /// <returns>The amount of bytes written to the destination</returns>
        public int SerializeEventBatch(
            Span<byte> destination,
            SerializationEstimation serializationEstimation,
            ReadOnlySpan<IColumn> columns,
            int count,
            IBatchCompressor? compressor = default)
        {
            var schemaSpan = SerializeSchemaHeader(destination, columns, serializationEstimation);
            var recordBatchHeader = SerializeRecordBatchHeader(destination.Slice(schemaSpan.Length), columns, count, serializationEstimation, compressor != null);

            // Get the buffer span from the record batch to update lengths and offsets
            var writtenDataLength = SerializeRecordBatchData(destination.Slice(schemaSpan.Length + recordBatchHeader.Length), recordBatchHeader, columns, compressor);

            return schemaSpan.Length + recordBatchHeader.Length + writtenDataLength;
        }

        public int SerializeDataColumns(
            Span<byte> destination,
            SerializationEstimation serializationEstimation,
            IDataColumn[] dataColumns,
            int count,
            IBatchCompressor? compressor = default)
        {
            var schemaSpan = SerializeSchemaHeader(destination, dataColumns, serializationEstimation);
            var recordBatchHeader = SerializeRecordBatchHeader(destination.Slice(schemaSpan.Length), dataColumns, count, serializationEstimation, compressor != null);

            // Get the buffer span from the record batch to update lengths and offsets
            var writtenDataLength = SerializeRecordBatchData(destination.Slice(schemaSpan.Length + recordBatchHeader.Length), recordBatchHeader, dataColumns, compressor);

            return schemaSpan.Length + recordBatchHeader.Length + writtenDataLength;
        }

        public int SerializeRecordBatchData(Span<byte> destination, Span<byte> recordBatchHeader, ReadOnlySpan<IColumn> columns, IBatchCompressor? compressor = default)
        {
            ReadOnlySpan<byte> readOnlyHeaderSpan = recordBatchHeader;
            var message = MessageStruct.ReadMessage(in readOnlyHeaderSpan);
            var recordBatch = message.RecordBatch();
            var bufferSpan = recordBatchHeader.Slice(recordBatch.BuffersStartIndex, recordBatch.BuffersLength * 16);

            var writtenDataLength = SerializeBufferData(destination, bufferSpan, columns, compressor);

            // Write new body length since compression can have reduced it, but only if there is data, otherwise this value will not be written in the flatbuffer table
            if (writtenDataLength != 0)
            {
                BinaryPrimitives.WriteInt64LittleEndian(recordBatchHeader.Slice((int)message.BodyLengthIndex), writtenDataLength);
            }

            return writtenDataLength;
        }

        public int SerializeRecordBatchData(Span<byte> destination, Span<byte> recordBatchHeader, IDataColumn[] dataColumns, IBatchCompressor? compressor = default)
        {
            ReadOnlySpan<byte> readOnlyHeaderSpan = recordBatchHeader;
            var message = MessageStruct.ReadMessage(in readOnlyHeaderSpan);
            var recordBatch = message.RecordBatch();
            var bufferSpan = recordBatchHeader.Slice(recordBatch.BuffersStartIndex, recordBatch.BuffersLength * 16);

            var writtenDataLength = SerializeBufferData(destination, bufferSpan, dataColumns, compressor);

            // Write new body length since compression can have reduced it, but only if there is data, otherwise this value will not be written in the flatbuffer table
            if (writtenDataLength != 0)
            {
                BinaryPrimitives.WriteInt64LittleEndian(recordBatchHeader.Slice((int)message.BodyLengthIndex), writtenDataLength);
            }

            return writtenDataLength;
        }

        private int SerializeBufferData(Span<byte> destinationSpan, Span<byte> bufferSpan, ReadOnlySpan<IColumn> columns, IBatchCompressor? compressor = default)
        {
            var arrowDataWriter = new ArrowDataWriter(destinationSpan, bufferSpan, compressor);
            for (int i = 0; i < columns.Length; i++)
            {
                if (compressor != null)
                {
                    // Notify compressor that we changed column, this allows it to change dictionaries if needed/in use
                    compressor.ColumnChange(i);
                }
                columns[i].WriteDataToBuffer(ref arrowDataWriter);
            }
            return arrowDataWriter.BodyLength;
        }

        private int SerializeBufferData(Span<byte> destinationSpan, Span<byte> bufferSpan, IDataColumn[] dataColumns, IBatchCompressor? compressor = default)
        {
            var arrowDataWriter = new ArrowDataWriter(destinationSpan, bufferSpan, compressor);
            for (int i = 0; i < dataColumns.Length; i++)
            {
                if (compressor != null)
                {
                    // Notify compressor that we changed column, this allows it to change dictionaries if needed/in use
                    compressor.ColumnChange(i);
                }
                dataColumns[i].WriteDataToBuffer(ref arrowDataWriter);
            }
            return arrowDataWriter.BodyLength;
        }

        public void SerializeRecordBatchHeader(IBufferWriter<byte> bufferWriter, ReadOnlySpan<IColumn> columns, int count, SerializationEstimation serializationEstimation)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100) + (serializationEstimation.bufferCount * 16);
            var span = bufferWriter.GetSpan(overhead);
            var recordBatchSpan = SerializeRecordBatchHeader(span, columns, count, serializationEstimation, false);
            bufferWriter.Advance(recordBatchSpan.Length);
        }

        public void SerializeRecordBatchHeader(IBufferWriter<byte> bufferWriter, IDataColumn[] dataColumns, int count, SerializationEstimation serializationEstimation)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100) + (serializationEstimation.bufferCount * 16);
            var span = bufferWriter.GetSpan(overhead);
            var recordBatchSpan = SerializeRecordBatchHeader(span, dataColumns, count, serializationEstimation, false);
            bufferWriter.Advance(recordBatchSpan.Length);
        }

        public Span<byte> SerializeRecordBatchHeader(
            Span<byte> destination,
            ReadOnlySpan<IColumn> columns,
            int count,
            SerializationEstimation serializationEstimation,
            bool compressed)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100) + (serializationEstimation.bufferCount * 16);

            if (destination.Length < overhead)
            {
                throw new ArgumentException("Destination span is too small");
            }

            RentScratch(serializationEstimation.fieldNodeCount, out var vtable, out var vtables, out var stackPointers);

            ArrowSerializer arrowSerializer = new ArrowSerializer(destination, vtable, vtables);

            arrowSerializer.RecordBatchStartNodesVector(serializationEstimation.fieldNodeCount);
            for (int i = columns.Length - 1; i >= 0; i--)
            {
                columns[i].AddFieldNodes(ref arrowSerializer);
            }
            var nodesPointer = arrowSerializer.EndVector();

            // Allocates the memory for the entire vector, then forward iteration is used to add the buffers since their offset must be added
            // Which is much easier to calculate in forward mode
            arrowSerializer.RecordBatchStartBuffersVectorForward(serializationEstimation.bufferCount);

            for (int i = 0; i < columns.Length; i++)
            {
                columns[i].AddBuffers(ref arrowSerializer);
            }

            var buffersPointer = arrowSerializer.EndVector();

            int compressionOffset = 0;
            if (compressed)
            {
                compressionOffset = arrowSerializer.CreateBodyCompression(CompressionType.ZSTD, BodyCompressionMethod.BUFFER);
            }

            var recordBatchPointer = arrowSerializer.CreateRecordBatch(count, nodesPointer, buffersPointer, compressionOffset);

            var messagePointer = arrowSerializer.CreateMessage(4, MessageHeader.RecordBatch, recordBatchPointer, arrowSerializer.BufferBodyLength);

            arrowSerializer.Finish(messagePointer);
            var padding = arrowSerializer.WriteMessageLengthAndPadding();
            var recordBatchSpan = arrowSerializer.CopyToStart(padding);

            return recordBatchSpan;
        }

        public Span<byte> SerializeRecordBatchHeader(
            Span<byte> destination,
            IDataColumn[] dataColumns,
            int count,
            SerializationEstimation serializationEstimation,
            bool compressed)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100) + (serializationEstimation.bufferCount * 16);

            if (destination.Length < overhead)
            {
                throw new ArgumentException("Destination span is too small");
            }

            RentScratch(serializationEstimation.fieldNodeCount, out var vtable, out var vtables, out var stackPointers);

            ArrowSerializer arrowSerializer = new ArrowSerializer(destination, vtable, vtables);

            arrowSerializer.RecordBatchStartNodesVector(serializationEstimation.fieldNodeCount);
            for (int i = dataColumns.Length - 1; i >= 0; i--)
            {
                dataColumns[i].AddFieldNodes(ref arrowSerializer, 0);
            }
            var nodesPointer = arrowSerializer.EndVector();

            // Allocates the memory for the entire vector, then forward iteration is used to add the buffers since their offset must be added
            // Which is much easier to calculate in forward mode
            arrowSerializer.RecordBatchStartBuffersVectorForward(serializationEstimation.bufferCount);

            for (int i = 0; i < dataColumns.Length; i++)
            {
                dataColumns[i].AddBuffers(ref arrowSerializer);
            }

            var buffersPointer = arrowSerializer.EndVector();

            int compressionOffset = 0;
            if (compressed)
            {
                compressionOffset = arrowSerializer.CreateBodyCompression(CompressionType.ZSTD, BodyCompressionMethod.BUFFER);
            }

            var recordBatchPointer = arrowSerializer.CreateRecordBatch(count, nodesPointer, buffersPointer, compressionOffset);

            var messagePointer = arrowSerializer.CreateMessage(4, MessageHeader.RecordBatch, recordBatchPointer, arrowSerializer.BufferBodyLength);

            arrowSerializer.Finish(messagePointer);
            var padding = arrowSerializer.WriteMessageLengthAndPadding();
            var recordBatchSpan = arrowSerializer.CopyToStart(padding);

            return recordBatchSpan;
        }

        /// <summary>
        /// Serialize the schema to a buffer writer
        /// </summary>
        /// <param name="bufferWriter"></param>
        /// <param name="columns"></param>
        /// <param name="serializationEstimation"></param>
        public void SerializeSchemaHeader(IBufferWriter<byte> bufferWriter, ReadOnlySpan<IColumn> columns, SerializationEstimation serializationEstimation)
        {
            // Struct field names are counted in the estimate's size
            var span = bufferWriter.GetSpan(GetEstimatedBufferSize(serializationEstimation));
            var resultSpan = SerializeSchemaHeader(span, columns, serializationEstimation);
            bufferWriter.Advance(resultSpan.Length);
        }

        public void SerializeSchemaHeader(IBufferWriter<byte> bufferWriter, IDataColumn[] dataColumns, SerializationEstimation serializationEstimation)
        {
            // Struct field names are counted in the estimate's size
            var span = bufferWriter.GetSpan(GetEstimatedBufferSize(serializationEstimation));
            var resultSpan = SerializeSchemaHeader(span, dataColumns, serializationEstimation);
            bufferWriter.Advance(resultSpan.Length);
        }

        public Span<byte> SerializeSchemaHeader(Span<byte> destination, ReadOnlySpan<IColumn> columns, SerializationEstimation serializationEstimation)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100);

            if (destination.Length < overhead)
            {
                throw new ArgumentException("Destination span is too small");
            }

            RentScratch(serializationEstimation.fieldNodeCount, out var vtable, out var vtables, out var stackPointers);

            ArrowSerializer arrowSerializer = new ArrowSerializer(destination, vtable, vtables);

            var stack = stackPointers.AsSpan();
            var childrenStack = stack.Slice(columns.Length);

            var emptyStringPos = arrowSerializer.CreateEmptyString();
            for (int i = 0; i < columns.Length; i++)
            {
                stack[i] = columns[i].CreateSchemaField(ref arrowSerializer, emptyStringPos, childrenStack);
            }

            var fieldsPointer = arrowSerializer.SchemaCreateFieldsVector(stack.Slice(0, columns.Length));

            var schemaPointer = arrowSerializer.CreateSchema(0, fieldsPointer);

            var messagePointer = arrowSerializer.CreateMessage(4, MessageHeader.Schema, schemaPointer);

            arrowSerializer.Finish(messagePointer);
            var schemaPadding = arrowSerializer.WriteMessageLengthAndPadding();
            var resultSpan = arrowSerializer.CopyToStart(schemaPadding);
            return resultSpan;
        }

        public Span<byte> SerializeSchemaHeader(Span<byte> destination, IDataColumn[] dataColumns, SerializationEstimation serializationEstimation)
        {
            var overhead = 200 + (serializationEstimation.fieldNodeCount * 100);

            if (destination.Length < overhead)
            {
                throw new ArgumentException("Destination span is too small");
            }

            RentScratch(serializationEstimation.fieldNodeCount, out var vtable, out var vtables, out var stackPointers);

            ArrowSerializer arrowSerializer = new ArrowSerializer(destination, vtable, vtables);

            var stack = stackPointers.AsSpan();
            var childrenStack = stack.Slice(dataColumns.Length);

            var emptyStringPos = arrowSerializer.CreateEmptyString();
            for (int i = 0; i < dataColumns.Length; i++)
            {
                stack[i] = dataColumns[i].CreateSchemaField(ref arrowSerializer, emptyStringPos, childrenStack);
            }

            var fieldsPointer = arrowSerializer.SchemaCreateFieldsVector(stack.Slice(0, dataColumns.Length));

            var schemaPointer = arrowSerializer.CreateSchema(0, fieldsPointer);

            var messagePointer = arrowSerializer.CreateMessage(4, MessageHeader.Schema, schemaPointer);

            arrowSerializer.Finish(messagePointer);
            var schemaPadding = arrowSerializer.WriteMessageLengthAndPadding();
            var resultSpan = arrowSerializer.CopyToStart(schemaPadding);
            return resultSpan;
        }
        // The batch forms: the batch's own columns
        public SerializationEstimation GetSerializationEstimation(EventBatchData eventBatchData)
            => GetSerializationEstimation(new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()));

        public void SerializeEventBatch(IBufferWriter<byte> bufferWriter, EventBatchData eventBatchData, int count, IBatchCompressor? compressor = default)
            => SerializeEventBatch(bufferWriter, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), count, compressor);

        public int SerializeEventBatch(Span<byte> destination, SerializationEstimation serializationEstimation, EventBatchData eventBatchData, int count, IBatchCompressor? compressor = default)
            => SerializeEventBatch(destination, serializationEstimation, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), count, compressor);

        public int SerializeRecordBatchData(Span<byte> destination, Span<byte> recordBatchHeader, EventBatchData eventBatchData, IBatchCompressor? compressor = default)
            => SerializeRecordBatchData(destination, recordBatchHeader, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), compressor);

        public void SerializeRecordBatchHeader(IBufferWriter<byte> bufferWriter, EventBatchData eventBatchData, int count, SerializationEstimation serializationEstimation)
            => SerializeRecordBatchHeader(bufferWriter, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), count, serializationEstimation);

        public Span<byte> SerializeRecordBatchHeader(Span<byte> destination, EventBatchData eventBatchData, int count, SerializationEstimation serializationEstimation, bool compressed)
            => SerializeRecordBatchHeader(destination, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), count, serializationEstimation, compressed);

        public void SerializeSchemaHeader(IBufferWriter<byte> bufferWriter, EventBatchData eventBatchData, SerializationEstimation serializationEstimation)
            => SerializeSchemaHeader(bufferWriter, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), serializationEstimation);

        public Span<byte> SerializeSchemaHeader(Span<byte> destination, EventBatchData eventBatchData, SerializationEstimation serializationEstimation)
            => SerializeSchemaHeader(destination, new ReadOnlySpan<IColumn>(eventBatchData.GetColumns_Unsafe()), serializationEstimation);
    }
}
