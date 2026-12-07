namespace Lokad.Parquet.Internal;

internal static class SnappyBlockDecoder
{
    public static void Decompress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        CancellationToken cancellationToken)
    {
        static void CopyBackReference(Span<byte> destination, int outputOffset, int distance, int length)
        {
            if (distance == 1)
            {
                destination.Slice(outputOffset, length).Fill(destination[outputOffset - 1]);
            }
            else if (distance >= length)
            {
                destination.Slice(outputOffset - distance, length).CopyTo(destination.Slice(outputOffset, length));
            }
            else
            {
                // Copy only bytes already produced. A copy tag emits at most 64 bytes.
                var produced = 0;
                while (produced < length)
                {
                    var chunk = Math.Min(distance + produced, length - produced);
                    destination.Slice(outputOffset - distance, chunk).CopyTo(destination.Slice(outputOffset + produced, chunk));
                    produced += chunk;
                }
            }
        }

        var sourceOffset = ReadLength(source, destination.Length);
        var outputOffset = 0;
        while (sourceOffset < source.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var operation = ReadOperation(source, ref sourceOffset, outputOffset, destination.Length);
            if (operation.Distance == 0)
                source.Slice(operation.LiteralOffset, operation.Length).CopyTo(destination.Slice(outputOffset, operation.Length));
            else
                CopyBackReference(destination, outputOffset, operation.Distance, operation.Length);
            outputOffset += operation.Length;
        }

        if (outputOffset != destination.Length)
            throw new ParquetFormatException("A Snappy block did not produce its declared output length.");
    }

    // Validate the entire block before publishing partial output, and measure the
    // history actually needed. Each subsequent batch advances the same decoder.
    internal static Window? TryCreateWindow(
        ReadOnlyMemory<byte> source,
        PooledArrayOwner<byte>? sourceOwner,
        int decodedLength,
        int selectedEnd,
        ParquetScanMemoryBudget budget,
        CancellationToken cancellationToken)
    {
        var encoded = source.Span;
        var start = ReadLength(encoded, decodedLength);
        var sourceOffset = start;
        var outputOffset = 0;
        var distance = 0;
        while (sourceOffset < encoded.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var operation = ReadOperation(encoded, ref sourceOffset, outputOffset, decodedLength);
            if (outputOffset < selectedEnd)
                distance = Math.Max(distance, operation.Distance);
            outputOffset += operation.Length;
        }
        if (outputOffset != decodedLength)
            throw new ParquetFormatException("A Snappy block did not produce its declared output length.");

        var historyLength = distance == 0 ? 0 : PooledArrayOwner<byte>.GetRentalLength(distance);
        var retainedBytes = (long)historyLength + (sourceOwner?.Array.Length ?? 0);
        if (retainedBytes >= PooledArrayOwner<byte>.GetRentalLength(decodedLength))
            return null;
        return new Window(source, sourceOwner, start, decodedLength, historyLength, budget);
    }

    internal sealed class Window : IDisposable
    {
        private readonly ReadOnlyMemory<byte> _source;
        private readonly PooledArrayOwner<byte>? _sourceOwner;
        private readonly PooledArrayOwner<byte>? _history;
        private readonly int _decodedLength;
        private int _sourceOffset;
        private int _position;
        private Operation _operation;
        private int _used;

        internal Window(
            ReadOnlyMemory<byte> source,
            PooledArrayOwner<byte>? sourceOwner,
            int sourceOffset,
            int decodedLength,
            int historyLength,
            ParquetScanMemoryBudget budget)
        {
            _source = source;
            _sourceOwner = sourceOwner;
            _sourceOffset = sourceOffset;
            _decodedLength = decodedLength;
            if (historyLength != 0)
                _history = PooledArrayOwner<byte>.Rent(historyLength, budget);
        }

        internal void Read(int offset, Span<byte> destination, CancellationToken cancellationToken)
        {
            if (offset < _position || offset > _decodedLength || destination.Length > _decodedLength - offset)
                throw new InvalidOperationException("The requested Snappy range is outside the remaining window.");
            Advance(offset - _position, Span<byte>.Empty);
            Advance(destination.Length, destination);

            void Advance(int length, Span<byte> output)
            {
                var source = _source.Span;
                var history = _history is null ? Span<byte>.Empty : _history.Memory.Span;
                var mask = history.Length - 1;
                var saveOutput = !output.IsEmpty;
                var written = 0;
                while (written < length)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (_used == _operation.Length)
                    {
                        _operation = ReadOperation(source, ref _sourceOffset, _position, _decodedLength);
                        _used = 0;
                    }
                    var count = Math.Min(64 * 1024, Math.Min(_operation.Length - _used, length - written));
                    if (_operation.Distance == 0)
                    {
                        var literal = source.Slice(_operation.LiteralOffset + _used, count);
                        if (saveOutput)
                            literal.CopyTo(output.Slice(written, count));
                        if (!history.IsEmpty)
                        {
                            var retained = Math.Min(count, history.Length);
                            var start = (_position + count - retained) & mask;
                            var first = Math.Min(retained, history.Length - start);
                            literal.Slice(count - retained, first).CopyTo(history[start..]);
                            literal[(count - retained + first)..].CopyTo(history);
                        }
                        _position += count;
                    }
                    else
                    {
                        for (var index = 0; index < count; index++)
                        {
                            var value = history[(_position - _operation.Distance) & mask];
                            history[_position & mask] = value;
                            _position++;
                            if (saveOutput)
                                output[written + index] = value;
                        }
                    }
                    _used += count;
                    written += count;
                }
            }
        }

        public void Dispose()
        {
            Exception? failure = null;
            OwnerDisposal.Dispose(_history, ref failure);
            OwnerDisposal.Dispose(_sourceOwner, ref failure);
            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }
    }

    private readonly record struct Operation(int LiteralOffset, int Length, int Distance);

    private static Operation ReadOperation(ReadOnlySpan<byte> source, ref int sourceOffset, int outputOffset, int outputLength)
    {
        var tag = source[sourceOffset++];
        int length;
        int distance;
        switch (tag & 3)
        {
            case 0:
                {
                    var lengthCode = tag >> 2;
                    if (lengthCode < 60)
                    {
                        length = lengthCode + 1;
                    }
                    else
                    {
                        var byteCount = lengthCode - 59;
                        RequireSource(source, sourceOffset, byteCount, "A Snappy literal length is truncated.");
                        uint lengthMinusOne = 0;
                        for (var index = 0; index < byteCount; index++)
                            lengthMinusOne |= (uint)source[sourceOffset++] << (8 * index);
                        if (lengthMinusOne >= int.MaxValue)
                            throw new ParquetFormatException("A Snappy literal length is outside the managed output range.");
                        length = (int)lengthMinusOne + 1;
                    }

                    RequireSource(source, sourceOffset, length, "A Snappy literal is truncated.");
                    if (length > outputLength - outputOffset)
                        throw new ParquetFormatException("A Snappy literal exceeds the declared output length.");
                    var literalOffset = sourceOffset;
                    sourceOffset += length;
                    return new Operation(literalOffset, length, 0);
                }
            case 1:
                RequireSource(source, sourceOffset, 1, "A Snappy one-byte copy is truncated.");
                length = 4 + ((tag >> 2) & 7);
                distance = ((tag & 0xE0) << 3) | source[sourceOffset++];
                break;
            case 2:
                RequireSource(source, sourceOffset, 2, "A Snappy two-byte copy is truncated.");
                length = 1 + (tag >> 2);
                distance = source[sourceOffset] | (source[sourceOffset + 1] << 8);
                sourceOffset += 2;
                break;
            default:
                RequireSource(source, sourceOffset, 4, "A Snappy four-byte copy is truncated.");
                length = 1 + (tag >> 2);
                var wideDistance = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(source[sourceOffset..]);
                sourceOffset += 4;
                if (wideDistance > int.MaxValue)
                    throw new ParquetFormatException("A Snappy copy distance is outside the managed output range.");
                distance = (int)wideDistance;
                break;
        }

        if (distance <= 0 || distance > outputOffset)
            throw new ParquetFormatException("A Snappy copy has an invalid backward distance.");
        if (length > outputLength - outputOffset)
            throw new ParquetFormatException("A Snappy copy exceeds the declared output length.");
        return new Operation(0, length, distance);
    }

    private static int ReadLength(ReadOnlySpan<byte> source, int expectedLength)
    {
        uint value = 0;
        for (var shift = 0; shift < 35; shift += 7)
        {
            var offset = shift / 7;
            RequireSource(source, offset, 1, "A Snappy length prefix is truncated.");
            var next = source[offset];
            if (shift == 28 && (next & 0xF0) != 0)
                break;
            value |= (uint)(next & 0x7F) << shift;
            if ((next & 0x80) != 0)
                continue;
            if (value != (uint)expectedLength)
                throw new ParquetFormatException("A Snappy block declares an unexpected output length.");
            return offset + 1;
        }
        throw new ParquetFormatException("A Snappy length prefix overflows.");
    }

    private static void RequireSource(ReadOnlySpan<byte> source, int offset, int length, string message)
    {
        if (length < 0 || offset < 0 || offset > source.Length || length > source.Length - offset)
            throw new ParquetFormatException(message);
    }
}
