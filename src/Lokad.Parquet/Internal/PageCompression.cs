#if NET11_0_OR_GREATER
using System.Buffers;
using System.IO.Compression;
using System.Numerics;
#endif

namespace Lokad.Parquet.Internal;

internal static class PageCompression
{
    internal static bool IsSupported(ParquetCompressionCodec? codec) => codec switch
    {
        ParquetCompressionCodec.Uncompressed or ParquetCompressionCodec.Snappy => true,
#if NET11_0_OR_GREATER
        ParquetCompressionCodec.Zstandard => true,
#endif
        _ => false,
    };

    internal static void DecodeZstandard(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        int maximumPageBytes,
        CancellationToken cancellationToken,
        ParquetErrorLocation location)
    {
#if NET11_0_OR_GREATER
        cancellationToken.ThrowIfCancellationRequested();
        // Bound the runtime decoder's history independently of the untrusted frame header.
        var maximumWindowLog = 1 + BitOperations.Log2((uint)Math.Max(1023, maximumPageBytes - 1));
        using var decoder = new ZstandardDecoder(maximumWindowLog);
        var status = decoder.Decompress(source, destination, out var consumed, out var written);
        cancellationToken.ThrowIfCancellationRequested();
        if (status != OperationStatus.Done || consumed != source.Length || written != destination.Length)
            throw new ParquetFormatException("A Zstandard page does not contain one complete frame of the declared size.", location);
#else
        throw new ParquetUnsupportedFeatureException("The page compression codec is unsupported on this target framework.", location);
#endif
    }
}
