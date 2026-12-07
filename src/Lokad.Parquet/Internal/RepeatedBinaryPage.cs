using System.Buffers.Binary;
using System.Numerics;

namespace Lokad.Parquet.Internal;

// One repeated ancestor, with independent row and entry counts. Every supported
// page begins at a row boundary. Positions hold dictionary indices, offsets
// into the original PLAIN bytes, or end offsets into a compact PLAIN payload.
internal sealed class RepeatedBinaryPage(
    PooledArrayOwner<int> rows,
    PooledArrayOwner<byte> definitions,
    PooledArrayOwner<int> positions,
    ReadOnlyMemory<byte> plainPayload,
    PooledArrayOwner<byte>? compactPayload,
    ScanDictionaryDecoder? dictionary,
    ParquetErrorLocation location) : IDisposable
{
    internal ReadOnlyMemory<int> Rows => rows.Memory;
    internal ReadOnlyMemory<byte> Definitions => definitions.Memory;
    internal bool RetainsPlainPayload => !plainPayload.IsEmpty;

    public void Dispose() => OwnerDisposal.DisposeAll(compactPayload is null
        ? [rows, definitions, positions]
        : [rows, definitions, positions, compactPayload]);

    internal int FitBatch(int sourceOffset, ref int count, int maximumBytes, long targetBytes, CancellationToken cancellationToken)
    {
        var boundaries = rows.Memory.Span;
        var end = sourceOffset + count;
        var entry = boundaries[sourceOffset];
        var bytes = 0;
        for (var row = sourceOffset; row < end; row++)
        {
            var limit = row == sourceOffset ? maximumBytes : targetBytes;
            long nextBytes = bytes;
            for (; entry < boundaries[row + 1]; entry++)
            {
                if ((entry & 1023) == 0)
                    cancellationToken.ThrowIfCancellationRequested();
                nextBytes += GetValue(entry).Length;
                if (nextBytes <= limit)
                    continue;
                if (row == sourceOffset)
                    throw new ParquetLimitExceededException("A repeated binary row exceeds the configured binary batch limit.", location);
                count = row - sourceOffset;
                return bytes;
            }
            bytes = (int)nextBytes;
        }
        return bytes;
    }

    internal ParquetRepeatedBinaryColumnBatch MaterializeSlice(
        ParquetColumn column,
        int sourceOffset,
        int count,
        int bytes,
        BatchLifetime lifetime,
        ParquetValidity validity,
        ParquetScanMemoryBudget budget,
        IDisposable[] owners,
        ref int ownerCount,
        CancellationToken cancellationToken)
    {
        var batch = AllocateSlice(column, Rows, Definitions, sourceOffset, count, bytes, lifetime, validity,
            budget, owners, ref ownerCount, cancellationToken, out var outputValues, out var outputPayload);
        var first = rows.Memory.Span[sourceOffset];
        var written = 0;
        outputValues[0] = 0;
        for (var entry = 0; entry < outputValues.Length - 1; entry++)
        {
            if ((entry & 1023) == 0)
                cancellationToken.ThrowIfCancellationRequested();
            var value = GetValue(first + entry);
            value.CopyTo(outputPayload[written..]);
            written += value.Length;
            outputValues[entry + 1] = written;
        }
        return batch;
    }

    private ReadOnlySpan<byte> GetValue(int entry)
    {
        var offsets = positions.Memory.Span;
        var position = offsets[entry];
        if (compactPayload is not null)
        {
            var start = entry == 0 ? 0 : offsets[entry - 1];
            return compactPayload.Memory.Span[start..position];
        }
        if (position < 0)
            return ReadOnlySpan<byte>.Empty;
        if (dictionary is not null)
            return dictionary.GetBinaryEntry(position, location);
        var raw = plainPayload.Span[position..];
        return raw.Slice(sizeof(int), BinaryPrimitives.ReadInt32LittleEndian(raw));
    }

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
        var batch = AllocateSlice(column, rows, definitions, sourceOffset, count, bytes, lifetime, validity,
            budget, owners, ref ownerCount, cancellationToken, out var outputValues, out var outputPayload);
        ParquetScanEnumerable.CopyBinaryOffsets(values.Span.Slice(first, entries + 1), outputValues, cancellationToken);
        payload.Span.Slice(firstByte, bytes).CopyTo(outputPayload);
        return batch;
    }

    private static ParquetRepeatedBinaryColumnBatch AllocateSlice(
        ParquetColumn column,
        ReadOnlyMemory<int> rows,
        ReadOnlyMemory<byte> definitions,
        int sourceOffset,
        int count,
        int bytes,
        BatchLifetime lifetime,
        ParquetValidity validity,
        ParquetScanMemoryBudget budget,
        IDisposable[] owners,
        ref int ownerCount,
        CancellationToken cancellationToken,
        out Span<int> outputValues,
        out Span<byte> outputPayload)
    {
        var first = rows.Span[sourceOffset];
        var entries = rows.Span[sourceOffset + count] - first;
        var rowOwner = PooledArrayOwner<int>.Rent(count + 1, budget);
        owners[ownerCount++] = rowOwner;
        var definitionsOwner = PooledArrayOwner<byte>.Rent(entries, budget);
        owners[ownerCount++] = definitionsOwner;
        var valueOwner = PooledArrayOwner<int>.Rent(entries + 1, budget);
        owners[ownerCount++] = valueOwner;
        var payloadOwner = PooledArrayOwner<byte>.Rent(bytes, budget);
        owners[ownerCount++] = payloadOwner;
        ParquetScanEnumerable.CopyBinaryOffsets(rows.Span.Slice(sourceOffset, count + 1), rowOwner.Memory.Span, cancellationToken);
        definitions.Span.Slice(first, entries).CopyTo(definitionsOwner.Memory.Span);
        outputValues = valueOwner.Memory.Span;
        outputPayload = payloadOwner.Memory.Span;
        return new ParquetRepeatedBinaryColumnBatch(lifetime, column, validity, rowOwner.Memory,
            definitionsOwner.Memory, valueOwner.Memory, payloadOwner.Memory);
    }

    internal static RepeatedBinaryPage Decode(
        ValidatedPageHeader header,
        ReadOnlyMemory<byte> decoded,
        int entryCount,
        int maxDefinition,
        int repeatedDefinition,
        bool dictionaryEncoded,
        int ownedPageCapacity,
        ScanDictionaryDecoder dictionary,
        ParquetReaderOptions options,
        ParquetScanMemoryBudget budget,
        ParquetErrorLocation location,
        CancellationToken cancellationToken)
    {
        var payload = decoded.Span;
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
        PooledArrayOwner<int>? positions = null;
        PooledArrayOwner<byte>? compact = null;
        var compactBytes = 0;
        try
        {
            rowOffsets = PooledArrayOwner<int>.Rent(checked(rowCount + 1), budget);
            levelBytes = PooledArrayOwner<byte>.Rent(entryCount, budget);
            positions = PooledArrayOwner<int>.Rent(entryCount, budget);
            var physical = 0;
            var input = payload;
            var row = 0;
            for (var entry = 0; entry < entryCount; entry++)
            {
                if ((entry & 1023) == 0)
                    cancellationToken.ThrowIfCancellationRequested();
                if (reps.Memory.Span[entry] == 0)
                    rowOffsets.Memory.Span[row++] = entry;
                var definition = defs.Memory.Span[entry];
                levelBytes.Memory.Span[entry] = (byte)definition;
                positions.Memory.Span[entry] = definition == maxDefinition ? ReadPosition(ref input, ref physical) : -1;
            }
            rowOffsets.Memory.Span[row] = entryCount;
            if (indices is null && !input.IsEmpty)
                throw new ParquetFormatException("A PLAIN repeated binary page has trailing physical bytes.", location);
            // Release scratch within the ownership guard before publishing the page.
            indices?.Dispose();
            defs.Dispose();
            reps.Dispose();
            if (!dictionaryEncoded && ownedPageCapacity != 0 && compactBytes <= ownedPageCapacity / 2)
            {
                // A compact copy can release the larger opaque page before
                // the other projected columns need their page buffers.
                try { compact = PooledArrayOwner<byte>.Rent(compactBytes, budget); }
                catch (ParquetLimitExceededException) { }
                if (compact is not null)
                {
                    var entries = positions.Memory.Span;
                    var output = compact.Memory.Span;
                    var written = 0;
                    for (var entry = 0; entry < entries.Length; entry++)
                    {
                        if ((entry & 1023) == 0)
                            cancellationToken.ThrowIfCancellationRequested();
                        var position = entries[entry];
                        if (position >= 0)
                        {
                            var raw = decoded.Span[position..];
                            var length = BinaryPrimitives.ReadInt32LittleEndian(raw);
                            raw.Slice(sizeof(int), length).CopyTo(output[written..]);
                            written += length;
                        }
                        entries[entry] = written;
                    }
                }
            }
            return new RepeatedBinaryPage(rowOffsets, levelBytes, positions,
                dictionaryEncoded || compact is not null ? ReadOnlyMemory<byte>.Empty : decoded, compact,
                dictionaryEncoded ? dictionary : null, location);
        }
        catch
        {
            try { rowOffsets?.Dispose(); } catch (Exception) { }
            try { levelBytes?.Dispose(); } catch (Exception) { }
            try { positions?.Dispose(); } catch (Exception) { }
            try { compact?.Dispose(); } catch (Exception) { }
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

        int ReadPosition(ref ReadOnlySpan<byte> input, ref int index)
        {
            if (indices is not null)
            {
                var dictionaryIndex = indices.Memory.Span[index++];
                dictionary.GetBinaryEntry(dictionaryIndex, location);
                return dictionaryIndex;
            }
            var position = decoded.Length - input.Length;
            if (input.Length < sizeof(int))
                throw new ParquetFormatException("A PLAIN repeated BYTE_ARRAY length is truncated.", location);
            var length = BinaryPrimitives.ReadInt32LittleEndian(input);
            input = input[sizeof(int)..];
            if (length < 0 || length > input.Length)
                throw new ParquetFormatException("A PLAIN repeated BYTE_ARRAY length is invalid.", location);
            if (length > options.MaximumBinaryValueBytes)
                throw new ParquetLimitExceededException("A repeated BYTE_ARRAY value exceeds the configured byte limit.", location);
            compactBytes += length;
            input = input[length..];
            return position;
        }
    }

}
