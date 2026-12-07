using System.Buffers.Binary;
#if NET11_0_OR_GREATER
using System.IO.Compression;
#endif

namespace Lokad.Parquet.Tests;

public sealed class ScholarweaveReaderTests
{
    [Theory]
    [InlineData(3, false)]
    [InlineData(4, true)]
    public async Task RepeatedProjectionObeysAggregateBinaryBatchLimit(int maximumBytes, bool fits)
    {
        using var tracker = new PoolTracker();
        var fixture = RepeatedFixture(v2: true, malformed: false, zstandard: false, trailing: false, ["left", "right"], null);
        await using var file = await ParquetFile.OpenAsync((ReadOnlyMemory<byte>)fixture,
            new ParquetReaderOptions { MaximumBinaryBatchBytes = maximumBytes }, CancellationToken.None);
        await using var scan = file.ScanAsync(new(file.Metadata.Schema.Columns)).GetAsyncEnumerator();
        if (!fits)
        {
            await Assert.ThrowsAsync<ParquetLimitExceededException>(async () => await scan.MoveNextAsync());
            return;
        }

        Assert.True(await scan.MoveNextAsync());
        using (var batch = scan.Current)
        {
            Assert.Equal(5, batch.RowCount);
            Assert.Equal(maximumBytes, batch.Columns.Sum(column => Assert.IsType<ParquetRepeatedBinaryColumnBatch>(column).Payload.Length));
        }
        Assert.False(await scan.MoveNextAsync());
    }

    [Theory]
    [InlineData(65536)]
    [InlineData(5)]
    public async Task RepeatedDictionaryMaterializesOnlyTheBatch(int targetRows)
    {
        using var tracker = new PoolTracker();
        var value = new byte[512];
        value[^1] = 1;
        var fixture = RepeatedFixture(v2: true, malformed: false, zstandard: false, trailing: false, ["values"], value);
        await using var file = await ParquetFile.OpenAsync((ReadOnlyMemory<byte>)fixture,
            new ParquetReaderOptions { MaximumScanPooledBytes = 8192 }, CancellationToken.None);
        var scan = new ParquetScanOptions(file.Metadata.Schema.Columns, null, null, targetRows);
        var rows = 0;
        await foreach (var batch in file.ScanAsync(scan))
        {
            using (batch)
            {
                Assert.Equal(rows, batch.RowOffset);
                Assert.InRange(batch.RowCount, 1, targetRows);
                var column = Assert.IsType<ParquetRepeatedBinaryColumnBatch>(Assert.Single(batch.Columns));
                for (var row = 0; row < batch.RowCount; row++)
                {
                    var start = column.ValueOffsets.Span[column.RowOffsets.Span[row]];
                    var end = column.ValueOffsets.Span[column.RowOffsets.Span[row + 1]];
                    var expected = (rows + row) % 5 is 0 or 4 ? value.AsSpan() : ReadOnlySpan<byte>.Empty;
                    Assert.True(column.Payload.Span[start..end].SequenceEqual(expected));
                }
                rows += batch.RowCount;
            }
        }
        Assert.Equal(80, rows);
    }

    [Fact]
    public async Task RepeatedDictionaryRejectsAnInvalidIndexBeforeYielding()
    {
        using var tracker = new PoolTracker();
        var fixture = RepeatedFixture(v2: true, malformed: true, zstandard: false, trailing: false, ["values"], [42]);
        await using var file = await ParquetFile.OpenAsync(fixture);
        await using var scan = file.ScanAsync(new(file.Metadata.Schema.Columns)).GetAsyncEnumerator();
        var error = await Assert.ThrowsAsync<ParquetFormatException>(async () => await scan.MoveNextAsync());
        Assert.Equal(0, error.ColumnOrdinal);
        Assert.Equal(1, error.PageOrdinal);
    }

    [Fact]
    public async Task RepeatedPlainProjectionReleasesOversizedOpaquePageBuffers()
    {
        using var tracker = new PoolTracker();
        var fixture = RepeatedFixture(v2: true, malformed: false, zstandard: false, trailing: false,
            ["a", "b", "c", "d"], null, 128);
        using var source = new MemoryStream(fixture, writable: false);
        await using var file = await ParquetFile.OpenAsync(source, ParquetSourceOwnership.Caller,
            new ParquetReaderOptions { MaximumScanPooledBytes = 55000 }, CancellationToken.None);
        var scan = new ParquetScanOptions(file.Metadata.Schema.Columns, null, null, 5);
        var rows = 0;
        var payloadBytes = 0;
        await foreach (var batch in file.ScanAsync(scan))
        {
            using (batch)
            {
                Assert.Equal(rows, batch.RowOffset);
                rows += batch.RowCount;
                foreach (var column in batch.Columns)
                    payloadBytes += Assert.IsType<ParquetRepeatedBinaryColumnBatch>(column).Payload.Length;
            }
        }
        Assert.Equal(640, rows);
        Assert.Equal(1024, payloadBytes);
    }

    [Fact]
    public async Task LargerInlineStatisticsHeaderLimitIsOptInAndBounded()
    {
        const int maximum = 64 * 1024 * 1024;
        var fixture = ParquetFixtureBuilder.CreateInt32(new() { Values = [42] });
        Assert.Equal(1024 * 1024, ParquetReaderOptions.Default.MaximumPageHeaderBytes);
        await using var file = await ParquetFile.OpenAsync(fixture,
            new ParquetReaderOptions { MaximumPageHeaderBytes = maximum }, CancellationToken.None);
        Assert.Equal(maximum, file.Options.MaximumPageHeaderBytes);
        var exception = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
        {
            await using var _ = await ParquetFile.OpenAsync(fixture,
                new ParquetReaderOptions { MaximumPageHeaderBytes = maximum + 1 }, CancellationToken.None);
        });
        Assert.Equal(nameof(ParquetReaderOptions.MaximumPageHeaderBytes), exception.ParamName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RepeatedBinaryRemainsRowAlignedAndPreservesWireDefinitionLevels(bool v2)
    {
        using var pool = new PoolTracker();
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2, malformed: false, zstandard: false, trailing: false));
        var leaf = Assert.Single(file.Metadata.Schema.Columns);
        Assert.Equal(new[] { "versions", "list", "item", "version" }, leaf.Path);
        var options = new ParquetScanOptions([leaf], rowGroups: null, rowRange: new ParquetRowRange(0, 5), targetBatchRowCount: 2);
        var seen = 0;
        var markers = new List<byte[]>();
        await foreach (var batch in file.ScanAsync(options))
        {
            using (batch)
            {
                var repeated = Assert.IsType<ParquetRepeatedBinaryColumnBatch>(Assert.Single(batch.Columns));
                Assert.Equal(seen, batch.RowOffset);
                for (var row = 0; row < batch.RowCount; row++)
                {
                    var entries = repeated.RowOffsets.Span[row..(row + 2)];
                    var levels = repeated.DefinitionLevels.Span[entries[0]..entries[1]].ToArray();
                    markers.Add(levels);
                    Assert.Equal(levels[0] != 0, repeated.Validity.IsValid(row));
                    for (var entry = entries[0]; entry < entries[1]; entry++)
                    {
                        var start = repeated.ValueOffsets.Span[entry];
                        var end = repeated.ValueOffsets.Span[entry + 1];
                        Assert.True(repeated.Payload.Span[start..end].SequenceEqual(seen == 0 && entry == 0 ? "v1"u8 : []));
                    }
                    seen++;
                }
                Assert.Equal(0, repeated.RowOffsets.Span[0]);
                Assert.Equal(0, repeated.ValueOffsets.Span[0]);
                Assert.Equal(repeated.DefinitionLevels.Length, repeated.RowOffsets.Span[^1]);
                Assert.Equal(repeated.Payload.Length, repeated.ValueOffsets.Span[^1]);
            }
        }
        Assert.Equal(5, seen);
        Assert.Collection(markers, levels => Assert.Equal<byte>([4, 3], levels),
            levels => Assert.Equal<byte>([0], levels), levels => Assert.Equal<byte>([1], levels),
            levels => Assert.Equal<byte>([2], levels), levels => Assert.Equal<byte>([4], levels));
    }

    [Fact]
    public async Task RepeatedBinaryRejectsImpossibleContinuationAndReleasesPool()
    {
        using var pool = new PoolTracker();
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2: false, malformed: true, zstandard: false, trailing: false));
        var exception = await Assert.ThrowsAsync<ParquetFormatException>(async () =>
        {
            await foreach (var batch in file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns)))
                batch.Dispose();
        });
        Assert.Equal(0, exception.RowGroupOrdinal);
        Assert.Equal(0, exception.PageOrdinal);
    }

    [Fact]
    public async Task RepeatedBinaryHonorsCancellation()
    {
        using var pool = new PoolTracker();
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2: false, malformed: false, zstandard: false, trailing: false));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (var batch in file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns), new CancellationToken(true)))
                batch.Dispose();
        });
    }

    [Fact]
    public async Task RepeatedV1RejectsAdditionalDataPagesBeforeYieldingRows()
    {
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2: false, malformed: false, zstandard: false, trailing: true));
        await using var batches = file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns)).GetAsyncEnumerator();
        var exception = await Assert.ThrowsAsync<ParquetUnsupportedFeatureException>(() => batches.MoveNextAsync().AsTask());
        Assert.Equal(0, exception.PageOrdinal);
        Assert.Contains("one data page", exception.Message);
    }

    [Fact]
    public async Task RepeatedV2AdvancesLogicalRowsAcrossDataPages()
    {
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2: true, malformed: false, zstandard: false, trailing: true));
        var offsets = new List<long>();
        await foreach (var batch in file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns)))
        {
            using (batch)
            {
                Assert.Equal(5, batch.RowCount);
                offsets.Add(batch.RowOffset);
            }
        }
        Assert.Equal(new long[] { 0, 5 }, offsets);
    }

#if NET11_0_OR_GREATER
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ZstandardDecodesExactPagesAndRejectsTrailingFrameData(bool v2)
    {
        using var pool = new PoolTracker();
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2, malformed: false, zstandard: true, trailing: false));
        await foreach (var batch in file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns)))
        {
            using (batch)
            {
                var repeated = Assert.IsType<ParquetRepeatedBinaryColumnBatch>(Assert.Single(batch.Columns));
                Assert.Equal(5, repeated.RowCount);
                Assert.True(repeated.Payload.Span.SequenceEqual("v1"u8));
            }
        }
        await using var malformed = await ParquetFile.OpenAsync(RepeatedFixture(v2, malformed: false, zstandard: true, trailing: true));
        var error = await Assert.ThrowsAsync<ParquetFormatException>(async () =>
        {
            await foreach (var batch in malformed.ScanAsync(new ParquetScanOptions(malformed.Metadata.Schema.Columns)))
                batch.Dispose();
        });
        Assert.Equal(0, error.PageOrdinal);
        Assert.Contains("Zstandard", error.Message);
    }
    [Fact]
    public async Task ZstandardPageDecodesAcrossOutputChunks()
    {
        const int blocks = 8192;
        using var tracker = new PoolTracker();
        var fixture = RepeatedFixture(v2: true, malformed: false, zstandard: true, trailing: false,
            ["values"], null, blocks);
        await using var file = await ParquetFile.OpenAsync(fixture);

        await using var scan = file.ScanAsync(new(file.Metadata.Schema.Columns)).GetAsyncEnumerator();
        Assert.True(await scan.MoveNextAsync());
        using (var batch = scan.Current)
        {
            var values = Assert.IsType<ParquetRepeatedBinaryColumnBatch>(Assert.Single(batch.Columns));
            Assert.Equal(5 * blocks, values.RowCount);
            Assert.Equal(2 * blocks, values.Payload.Length);
            for (var index = 0; index < values.Payload.Length; index += 2)
                Assert.True(values.Payload.Span.Slice(index, 2).SequenceEqual("v1"u8));
        }
        Assert.False(await scan.MoveNextAsync());
    }
#else
    [Fact]
    public async Task ZstandardRequiresNet11BeforeReadingPageData()
    {
        await using var file = await ParquetFile.OpenAsync(RepeatedFixture(v2: false, malformed: false, zstandard: true, trailing: false));
        var error = Assert.Throws<ParquetUnsupportedFeatureException>(() =>
            file.ScanAsync(new ParquetScanOptions(file.Metadata.Schema.Columns)).GetAsyncEnumerator());
        Assert.Equal(0, error.RowGroupOrdinal);
        Assert.Null(error.PageOrdinal);
    }
#endif

    [Fact]
    public async Task UnknownAncestorRepetitionIsInspectableAndPreventsScanning()
    {
        var fixture = RepeatedFixture(v2: true, malformed: false, zstandard: false, trailing: false,
            ["values"], null, 1, (ParquetRepetition)42);
        await using var file = await ParquetFile.OpenAsync(fixture);
        var column = Assert.Single(file.Metadata.Schema.Columns);
        Assert.Equal(42, file.Metadata.Schema.Elements[1].RepetitionCode);
        Assert.Null(file.Metadata.Schema.Elements[1].Repetition);
        Assert.False(column.IsReadable);
        Assert.Contains("ancestor", column.UnsupportedReason, StringComparison.Ordinal);

        var exception = Assert.Throws<ParquetUnsupportedFeatureException>(() =>
            file.ScanAsync(new([column])).GetAsyncEnumerator());
        Assert.Equal(column.Ordinal, exception.ColumnOrdinal);
    }

    private static byte[] RepeatedFixture(bool v2, bool malformed, bool zstandard, bool trailing) =>
        RepeatedFixture(v2, malformed, zstandard, trailing, ["versions"], null);

    private static byte[] RepeatedFixture(bool v2, bool malformed, bool zstandard, bool trailing, string[] columns, byte[]? dictionaryValue) =>
        RepeatedFixture(v2, malformed, zstandard, trailing, columns, dictionaryValue, dictionaryValue is null ? 1 : 16);

    private static byte[] RepeatedFixture(bool v2, bool malformed, bool zstandard, bool trailing, string[] columns, byte[]? dictionaryValue, int blocks) =>
        RepeatedFixture(v2, malformed, zstandard, trailing, columns, dictionaryValue, blocks, ParquetRepetition.Optional);

    private static byte[] RepeatedFixture(bool v2, bool malformed, bool zstandard, bool trailing, string[] columns, byte[]? dictionaryValue, int blocks,
        ParquetRepetition outerRepetition)
    {
        byte[] repetitions = [2, 0, 2, 1, 8, 0];
        byte[] definitions = [2, malformed && dictionaryValue is null ? (byte)0 : (byte)4, 2, 3, 2, 0, 2, 1, 2, 2, 2, 4];
        byte[] values = [2, 0, 0, 0, (byte)'v', (byte)'1', 0, 0, 0, 0];
        var dataEncoding = ParquetEncoding.Plain;
        byte[] dictionaryPage = [];
        if (blocks > 1)
        {
            repetitions = Enumerable.Repeat(repetitions, blocks).SelectMany(static level => level).ToArray();
            definitions = Enumerable.Repeat(definitions, blocks).SelectMany(static level => level).ToArray();
            if (dictionaryValue is null)
                values = Enumerable.Repeat(values, blocks).SelectMany(static value => value).ToArray();
        }
        if (dictionaryValue is not null)
        {
            // Two values per block repeat index zero in one width-zero RLE run.
            var run = checked((byte)(4 * blocks));
            values = malformed ? [1, run, 1] : [0, run];
            dataEncoding = ParquetEncoding.RunLengthDictionary;
            dictionaryPage = MakeDictionaryPage(dictionaryValue);
        }
        byte[] levels = v2 ? [.. repetitions, .. definitions] :
            [(byte)repetitions.Length, 0, 0, 0, .. repetitions, (byte)definitions.Length, 0, 0, 0, .. definitions];
        byte[] raw = [.. levels, .. values];
        byte[] stored = raw;
#if NET11_0_OR_GREATER
        if (zstandard)
        {
            var input = v2 ? values : raw;
            var output = new byte[input.Length + 256];
            Assert.True(ZstandardEncoder.TryCompress(input, output, out var written));
            var compressed = trailing ? new byte[written + 1] : new byte[written];
            output.AsSpan(0, written).CopyTo(compressed);
            stored = v2 ? [.. levels, .. compressed] : compressed;
        }
#endif
        var page = new CompactTestWriter();
        short field = 0;
        page.Int32Field(ref field, 1, v2 ? 3 : 0);
        page.Int32Field(ref field, 2, raw.Length);
        page.Int32Field(ref field, 3, stored.Length);
        page.StructField(ref field, v2 ? (short)8 : (short)5, () =>
        {
            short data = 0;
            page.Int32Field(ref data, 1, 6 * blocks);
            if (v2)
            {
                page.Int32Field(ref data, 2, 4 * blocks);
                page.Int32Field(ref data, 3, 5 * blocks);
                page.Int32Field(ref data, 4, (int)dataEncoding);
                page.Int32Field(ref data, 5, definitions.Length);
                page.Int32Field(ref data, 6, repetitions.Length);
                page.BooleanField(ref data, 7, zstandard);
            }
            else
            {
                page.Int32Field(ref data, 2, (int)dataEncoding);
                page.Int32Field(ref data, 3, (int)ParquetEncoding.RunLength);
                page.Int32Field(ref data, 4, (int)ParquetEncoding.RunLength);
            }
            page.Stop();
        });
        page.Stop();
        var header = page.ToArray();
        var copies = trailing && !zstandard ? 2 : 1;
        var uncompressedChunkLength = dictionaryPage.Length + (header.Length + raw.Length) * copies;
        var serializedChunkLength = dictionaryPage.Length + (header.Length + stored.Length) * copies;

        var footer = new CompactTestWriter();
        field = 0;
        footer.Int32Field(ref field, 1, 2);
        footer.ListField(ref field, 2, CompactTestType.Struct, 1 + 4 * columns.Length, () =>
        {
            Element("schema", null, columns.Length);
            foreach (var column in columns)
            {
                Element(column, outerRepetition, 1);
                Element("list", ParquetRepetition.Repeated, 1);
                Element("item", ParquetRepetition.Optional, 1);
                Element("version", ParquetRepetition.Optional, null);
            }
        });
        footer.Int64Field(ref field, 3, 5 * blocks * copies);
        footer.ListField(ref field, 4, CompactTestType.Struct, 1, () =>
        {
            short group = 0;
            footer.ListField(ref group, 1, CompactTestType.Struct, columns.Length, () =>
            {
                for (var index = 0; index < columns.Length; index++)
                {
                    short chunk = 0;
                    footer.Int64Field(ref chunk, 2, 0);
                    footer.StructField(ref chunk, 3, () =>
                    {
                        short metadata = 0;
                        footer.Int32Field(ref metadata, 1, (int)ParquetPhysicalType.ByteArray);
                        footer.Int32ListField(ref metadata, 2, dictionaryPage.Length == 0
                            ? [(int)ParquetEncoding.Plain, (int)ParquetEncoding.RunLength]
                            : [(int)ParquetEncoding.Plain, (int)ParquetEncoding.RunLength, (int)dataEncoding]);
                        footer.StringListField(ref metadata, 3, [columns[index], "list", "item", "version"]);
                        footer.Int32Field(ref metadata, 4, zstandard ? (int)ParquetCompressionCodec.Zstandard : 0);
                        footer.Int64Field(ref metadata, 5, 6 * blocks * copies);
                        footer.Int64Field(ref metadata, 6, uncompressedChunkLength);
                        footer.Int64Field(ref metadata, 7, serializedChunkLength);
                        var chunkStart = 4L + index * serializedChunkLength;
                        footer.Int64Field(ref metadata, 9, chunkStart + dictionaryPage.Length);
                        if (dictionaryPage.Length != 0)
                            footer.Int64Field(ref metadata, 11, chunkStart);
                        footer.Stop();
                    });
                    footer.Stop();
                }
            });
            footer.Int64Field(ref group, 2, uncompressedChunkLength * columns.Length);
            footer.Int64Field(ref group, 3, 5 * blocks * copies);
            footer.Stop();
        });
        footer.Stop();
        var metadataBytes = footer.ToArray();
        var tail = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(tail, metadataBytes.Length);
        using var file = new MemoryStream();
        file.Write("PAR1"u8);
        foreach (var column in columns)
        {
            file.Write(dictionaryPage);
            for (var copy = 0; copy < copies; copy++)
            {
                file.Write(header);
                file.Write(stored);
            }
        }
        file.Write(metadataBytes);
        file.Write(tail);
        file.Write("PAR1"u8);
        return file.ToArray();

        static byte[] MakeDictionaryPage(byte[] value)
        {
            var dictionary = new CompactTestWriter();
            short field = 0;
            dictionary.Int32Field(ref field, 1, 2);
            dictionary.Int32Field(ref field, 2, value.Length + sizeof(int));
            dictionary.Int32Field(ref field, 3, value.Length + sizeof(int));
            dictionary.StructField(ref field, 7, () =>
            {
                short detail = 0;
                dictionary.Int32Field(ref detail, 1, 1);
                dictionary.Int32Field(ref detail, 2, (int)ParquetEncoding.Plain);
                dictionary.Stop();
            });
            dictionary.Stop();
            var length = new byte[sizeof(int)];
            BinaryPrimitives.WriteInt32LittleEndian(length, value.Length);
            return [.. dictionary.ToArray(), .. length, .. value];
        }

        void Element(string name, ParquetRepetition? repetition, int? children)
        {
            short node = 0;
            if (children is null)
                footer.Int32Field(ref node, 1, (int)ParquetPhysicalType.ByteArray);
            if (repetition is { } mode)
                footer.Int32Field(ref node, 3, (int)mode);
            footer.StringField(ref node, 4, name);
            if (children is { } count)
                footer.Int32Field(ref node, 5, count);
            footer.Stop();
        }
    }
}
