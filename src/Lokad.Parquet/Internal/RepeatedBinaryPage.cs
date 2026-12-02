using System.Buffers.Binary;
using System.Numerics;

namespace Lokad.Parquet.Internal;

// One repeated ancestor, with independent row and entry counts. Every supported
// page begins at a row boundary; level entries preserve missing/empty structures.
internal sealed class RepeatedBinaryPage(
    PooledArrayOwner<int> rows,
    PooledArrayOwner<byte> definitions,
    PooledArrayOwner<int> values,
    PooledArrayOwner<byte> payload) : IDisposable
{
    internal ReadOnlyMemory<int> Rows => rows.Memory;
    internal ReadOnlyMemory<byte> Definitions => definitions.Memory;
    internal ReadOnlyMemory<int> Values => values.Memory;
    internal ReadOnlyMemory<byte> Payload => payload.Memory;

    public void Dispose() => OwnerDisposal.DisposeAll([rows, definitions, values, payload]);

    internal static ParquetRepeatedBinaryColumnBatch CopySlice(
        ParquetColumn column,
        ReadOnlyMemory<int> rows,
        ReadOnlyMemory<byte> definitions,
        ReadOnlyMemory<int> values,
        ReadOnlyMemory<byte> payload,
        int sourceOffset,
        int count,
        BatchLifetime lifetime,
        ParquetValidity validity,
        ParquetScanMemoryBudget budget,
        IDisposable[] owners,
        ref int ownerCount,
        CancellationToken cancellationToken)
    {
        var first = rows.Span[sourceOffset];
        var entries = rows.Span[sourceOffset + count] - first;
        var firstByte = values.Span[first];
        var bytes = values.Span[first + entries] - firstByte;
        var rowOwner = PooledArrayOwner<int>.Rent(count + 1, budget);
        owners[ownerCount++] = rowOwner;
        var definitionsOwner = PooledArrayOwner<byte>.Rent(entries, budget);
        owners[ownerCount++] = definitionsOwner;
        var valueOwner = PooledArrayOwner<int>.Rent(entries + 1, budget);
        owners[ownerCount++] = valueOwner;
        var payloadOwner = PooledArrayOwner<byte>.Rent(bytes, budget);
        owners[ownerCount++] = payloadOwner;
        ParquetScanEnumerable.CopyBinaryOffsets(rows.Span.Slice(sourceOffset, count + 1), rowOwner.Memory.Span, cancellationToken);
        ParquetScanEnumerable.CopyBinaryOffsets(values.Span.Slice(first, entries + 1), valueOwner.Memory.Span, cancellationToken);
        definitions.Span.Slice(first, entries).CopyTo(definitionsOwner.Memory.Span);
        payload.Span.Slice(firstByte, bytes).CopyTo(payloadOwner.Memory.Span);
        return new ParquetRepeatedBinaryColumnBatch(lifetime, column, validity, rowOwner.Memory,
            definitionsOwner.Memory, valueOwner.Memory, payloadOwner.Memory);
    }

    internal static RepeatedBinaryPage Decode(
        ValidatedPageHeader header,
        ReadOnlySpan<byte> payload,
        int entryCount,
        int maxDefinition,
        int repeatedDefinition,
        bool dictionaryEncoded,
        ScanDictionaryDecoder dictionary,
        ParquetReaderOptions options,
        ParquetScanMemoryBudget budget,
        ParquetErrorLocation location,
        CancellationToken cancellationToken)
    {
        ReadOnlySpan<byte> repetitions;
        ReadOnlySpan<byte> definitions;
        if (header.PageType == ValidatedPageType.DataV1)
        {
            if (header.DataV1.RepetitionEncodingCode != (int)ParquetEncoding.RunLength ||
                header.DataV1.DefinitionEncodingCode != (int)ParquetEncoding.RunLength)
                throw new ParquetUnsupportedFeatureException("Repeated binary levels require V1 RLE/bit-packed hybrid encoding.", location);
            var repetition = DefinitionLevelCodec.SplitOptionalV1Section(payload, location);
            repetitions = payload.Slice(repetition.LevelOffset, repetition.LevelByteCount);
            payload = payload[repetition.PhysicalOffset..];
            var definition = DefinitionLevelCodec.SplitOptionalV1Section(payload, location);
            definitions = payload.Slice(definition.LevelOffset, definition.LevelByteCount);
            payload = payload[definition.PhysicalOffset..];
        }
        else
        {
            var v2 = header.DataV2;
            var levelsLength = DefinitionLevelCodec.GetV2LevelByteCount(v2, location);
            if (levelsLength > payload.Length)
                throw new ParquetFormatException("Repeated binary levels exceed the page payload.", location);
            repetitions = payload[..v2.RepetitionLevelsByteLength];
            definitions = payload.Slice(v2.RepetitionLevelsByteLength, v2.DefinitionLevelsByteLength);
            payload = payload[levelsLength..];
        }

        using var reps = PooledArrayOwner<int>.Rent(entryCount, budget);
        using var defs = PooledArrayOwner<int>.Rent(entryCount, budget);
        DecodeLevels(repetitions, 1, reps.Memory.Span);
        DecodeLevels(definitions, 1 + BitOperations.Log2((uint)maxDefinition), defs.Memory.Span);
        if (entryCount == 0 || reps.Memory.Span[0] != 0)
            throw new ParquetUnsupportedFeatureException("Repeated binary pages must begin at a row boundary and contain entries.", location);
        var rowCount = 0;
        var physicalCount = 0;
        for (var entry = 0; entry < entryCount; entry++)
        {
            if ((entry & 1023) == 0)
                cancellationToken.ThrowIfCancellationRequested();
            var definition = defs.Memory.Span[entry];
            if (definition > maxDefinition)
                throw new ParquetFormatException("A repeated binary definition level exceeds the schema maximum.", location);
            if (reps.Memory.Span[entry] == 0)
                rowCount++;
            else if (definition < repeatedDefinition || defs.Memory.Span[entry - 1] < repeatedDefinition)
                throw new ParquetFormatException("A repetition level extends a missing or empty repeated ancestor.", location);
            if (definition == maxDefinition)
                physicalCount++;
        }
        if (header.PageType == ValidatedPageType.DataV2 &&
            (rowCount != header.DataV2.RowCount || entryCount - physicalCount != header.DataV2.NullCount))
            throw new ParquetFormatException("Repeated binary levels disagree with V2 row or null counts.", location);

        using var indices = dictionaryEncoded ? PooledArrayOwner<int>.Rent(physicalCount, budget) : null;
        if (indices is not null)
        {
            if (payload.IsEmpty)
                throw new ParquetFormatException("A dictionary data page is missing its index bit width.", location);
            DecodeLevels(payload[1..], payload[0], indices.Memory.Span);
        }

        PooledArrayOwner<int>? rowOffsets = null;
        PooledArrayOwner<byte>? levelBytes = null;
        PooledArrayOwner<int>? valueOffsets = null;
        PooledArrayOwner<byte>? data = null;
        try
        {
            rowOffsets = PooledArrayOwner<int>.Rent(checked(rowCount + 1), budget);
            levelBytes = PooledArrayOwner<byte>.Rent(entryCount, budget);
            valueOffsets = PooledArrayOwner<int>.Rent(checked(entryCount + 1), budget);
            var physical = 0;
            var input = payload;
            long total = 0;
            var row = 0;
            valueOffsets.Memory.Span[0] = 0;
            for (var entry = 0; entry < entryCount; entry++)
            {
                if ((entry & 1023) == 0)
                    cancellationToken.ThrowIfCancellationRequested();
                if (reps.Memory.Span[entry] == 0)
                    rowOffsets.Memory.Span[row++] = entry;
                var definition = defs.Memory.Span[entry];
                levelBytes.Memory.Span[entry] = (byte)definition;
                if (definition == maxDefinition)
                    total += ReadValue(ref input, ref physical).Length;
                if (total > int.MaxValue || total > options.MaximumScanPooledBytes)
                    throw new ParquetLimitExceededException("A repeated binary page exceeds the configured scan-memory limit.", location);
                valueOffsets.Memory.Span[entry + 1] = (int)total;
            }
            rowOffsets.Memory.Span[row] = entryCount;
            if (indices is null && !input.IsEmpty)
                throw new ParquetFormatException("A PLAIN repeated binary page has trailing physical bytes.", location);
            data = PooledArrayOwner<byte>.Rent((int)total, budget);
            input = payload;
            physical = 0;
            for (var entry = 0; entry < entryCount; entry++)
            {
                if ((entry & 1023) == 0)
                    cancellationToken.ThrowIfCancellationRequested();
                if (defs.Memory.Span[entry] == maxDefinition)
                    ReadValue(ref input, ref physical).CopyTo(data.Memory.Span[valueOffsets.Memory.Span[entry]..]);
            }
            // Release scratch within the ownership guard before publishing the page.
            indices?.Dispose();
            defs.Dispose();
            reps.Dispose();
            return new RepeatedBinaryPage(rowOffsets, levelBytes, valueOffsets, data);
        }
        catch
        {
            try { rowOffsets?.Dispose(); } catch (Exception) { }
            try { levelBytes?.Dispose(); } catch (Exception) { }
            try { valueOffsets?.Dispose(); } catch (Exception) { }
            try { data?.Dispose(); } catch (Exception) { }
            throw;
        }

        void DecodeLevels(ReadOnlySpan<byte> encoded, int width, Span<int> output)
        {
            try
            {
                if (RleBitPackedHybridDecoder.Decode(encoded, width, output, cancellationToken) != encoded.Length)
                    throw new ParquetFormatException("A repeated binary level or index section has trailing bytes.", location);
            }
            catch (ParquetFormatException error) when (error.RowGroupOrdinal is null)
            {
                throw new ParquetFormatException(error.Message, error, location);
            }
        }

        ReadOnlySpan<byte> ReadValue(ref ReadOnlySpan<byte> input, ref int index)
        {
            if (indices is not null)
                return dictionary.GetBinaryEntry(indices.Memory.Span[index++], location);
            if (input.Length < sizeof(int))
                throw new ParquetFormatException("A PLAIN repeated BYTE_ARRAY length is truncated.", location);
            var length = BinaryPrimitives.ReadInt32LittleEndian(input);
            input = input[sizeof(int)..];
            if (length < 0 || length > input.Length)
                throw new ParquetFormatException("A PLAIN repeated BYTE_ARRAY length is invalid.", location);
            if (length > options.MaximumBinaryValueBytes)
                throw new ParquetLimitExceededException("A repeated BYTE_ARRAY value exceeds the configured byte limit.", location);
            var value = input[..length];
            input = input[length..];
            return value;
        }
    }

}
