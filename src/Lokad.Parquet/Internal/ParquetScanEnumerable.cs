using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Lokad.Parquet.Internal;

internal sealed class ParquetScanEnumerable : IAsyncEnumerable<ParquetBatch>
{
    private readonly ParquetFile _file;
    private readonly ParquetScanOptions _options;
    private readonly CancellationToken _cancellationToken;

    public ParquetScanEnumerable(
        ParquetFile file,
        ParquetScanOptions options,
        CancellationToken cancellationToken)
    {
        _file = file;
        _options = options;
        _cancellationToken = cancellationToken;
    }

    public IAsyncEnumerator<ParquetBatch> GetAsyncEnumerator(CancellationToken cancellationToken)
    {
        var cancellation = new ScanCancellation(_cancellationToken, cancellationToken);
        ScanPlan BuildPlan()
        {
            cancellation.ThrowIfRequested();
            if (_options.Columns.Count == 0)
                throw new ArgumentException("At least one column must be projected.", "options");
            if (_options.Columns.Count != 1)
                throw new ParquetUnsupportedFeatureException("This scan path currently supports one projected column.");
            var column = ValidateProjectedColumn(_file, _options.Columns[0]);
            ValidateTargetBatchRowCount(_file, _options);
            var rowGroups = BuildRowGroups(_file, _options, cancellation);
            PreflightSelectedChunks(_file, rowGroups, [column.Ordinal], cancellation);
            return new ScanPlan(column, rowGroups);
        }

        var plan = BuildPlan();
        // Register before evicting idle caches so a rejected overlap leaves them alone.
        var cursor = new ColumnCursor(
            new ScanCursorServices(_file, _options.TargetBatchRowCount, _file.Options.MaximumBinaryBatchBytes),
            plan.Column,
            plan.RowGroups,
            _cancellationToken,
            cancellationToken,
            ScanLifetimeOwnership.Enumerator);
        try
        {
            Span<int> keepOrdinal = stackalloc int[1];
            keepOrdinal[0] = plan.Column.Ordinal;
            _file.EvictIdleColumnCaches(keepOrdinal);
        }
        catch
        {
            // Best-effort rollback preserves the primary eviction error.
            try { cursor.Dispose(); } catch (Exception) { }
            throw;
        }
        return new Enumerator(cursor);
    }

    internal static void ValidateTargetBatchRowCount(ParquetFile file, ParquetScanOptions options)
    {
        if (options.TargetBatchRowCount <= 0 || options.TargetBatchRowCount > file.Options.MaximumRowsPerBatch)
            throw new ArgumentOutOfRangeException("options", "The target batch size is outside the reader limits.");
    }

    internal static ScanRowGroup[] BuildRowGroups(ParquetFile file, ParquetScanOptions options, ScanCancellation cancellation)
    {
        // Every supplied descriptor and the row range is validated before empty
        // selections take the fast exit below, so an invalid request cannot hide
        // behind an empty selection.
        HashSet<int>? selection = null;
        if (options.RowGroups is not null)
        {
            selection = [];
            foreach (var rowGroup in options.RowGroups)
            {
                cancellation.ThrowIfRequested();
                var ordinal = rowGroup.Ordinal;
                if ((uint)ordinal >= (uint)file.Metadata.RowGroups.Count)
                    throw new ArgumentOutOfRangeException(nameof(options), "A row-group ordinal is outside the file.");
                if (!ReferenceEquals(file.Metadata.RowGroups[ordinal], rowGroup))
                    throw new ArgumentException("A selected row-group descriptor belongs to another file.", nameof(options));
                if (!selection.Add(ordinal))
                    throw new ArgumentException("Duplicate row-group descriptors are not permitted.", nameof(options));
            }
        }

        var range = options.RowRange ?? new ParquetRowRange(0, file.Metadata.RowCount);
        if (range.End > file.Metadata.RowCount)
            throw new ArgumentOutOfRangeException(nameof(options), "The row range lies outside the file.");
        if (selection is not null && selection.Count == 0)
            return [];
        if (range.Count == 0)
            return [];
        // Size the plan to the selection with two cheap metadata passes and no payload I/O.
        var matchCount = 0;
        foreach (var rowGroup in file.Metadata.RowGroups)
        {
            cancellation.ThrowIfRequested();
            if (selection is not null && !selection.Contains(rowGroup.Ordinal))
                continue;
            var start = Math.Max(range.Start, rowGroup.RowOffset);
            var end = Math.Min(range.End, checked(rowGroup.RowOffset + rowGroup.RowCount));
            if (start < end)
                matchCount++;
        }
        if (matchCount == 0)
            return [];
        var plans = new ScanRowGroup[matchCount];
        var planCount = 0;
        foreach (var rowGroup in file.Metadata.RowGroups)
        {
            cancellation.ThrowIfRequested();
            if (selection is not null && !selection.Contains(rowGroup.Ordinal))
                continue;
            var start = Math.Max(range.Start, rowGroup.RowOffset);
            var end = Math.Min(range.End, checked(rowGroup.RowOffset + rowGroup.RowCount));
            if (start < end)
                plans[planCount++] = new ScanRowGroup(rowGroup, start - rowGroup.RowOffset, end - start);
        }
        return plans;
    }

    internal static ParquetColumn ValidateProjectedColumn(ParquetFile file, ParquetColumn selected)
    {
        var ordinal = selected.Ordinal;
        var schema = file.Metadata.Schema.Columns;
        if ((uint)ordinal >= (uint)schema.Count)
            throw new ArgumentOutOfRangeException("options", "A projected column ordinal is outside the schema.");
        var column = schema[ordinal];
        if (!ReferenceEquals(selected, column))
            throw new ArgumentException("A projected column descriptor belongs to another file.", "options");
        if (!column.IsReadable)
            throw new ParquetUnsupportedFeatureException(
                column.UnsupportedReason ?? "The projected column is unsupported.", ParquetErrorLocation.AtColumn(ordinal));
        return column;
    }

    // Reject unsupported selected chunks before registering the scan or reading payloads.
    internal static void PreflightSelectedChunks(ParquetFile file, ScanRowGroup[] rowGroups, ReadOnlySpan<int> ordinalsInProjectionOrder, ScanCancellation cancellation)
    {
        cancellation.ThrowIfRequested();
        foreach (var plan in rowGroups)
        {
            if (plan.Count == 0)
                continue;
            foreach (var ordinal in ordinalsInProjectionOrder)
            {
                cancellation.ThrowIfRequested();
                var chunk = plan.RowGroup.Columns[ordinal];
                if (chunk.ExternalFilePath is not null)
                    throw new ParquetUnsupportedFeatureException(
                        "External column chunks are unsupported.", ParquetErrorLocation.AtRowGroupColumn(plan.RowGroup.Ordinal, ordinal));
                if (chunk.HasCryptoMetadata || chunk.HasEncryptedMetadata || file.Metadata.IsEncrypted)
                    throw new ParquetUnsupportedFeatureException(
                        "Encrypted column chunks are unsupported.", ParquetErrorLocation.AtRowGroupColumn(plan.RowGroup.Ordinal, ordinal));
                if (!PageCompression.IsSupported(chunk.CompressionCodec))
                    throw new ParquetUnsupportedFeatureException(
                        "The column chunk compression codec is unsupported on this target framework.", ParquetErrorLocation.AtRowGroupColumn(plan.RowGroup.Ordinal, ordinal));
            }
        }
    }

    internal static void CopyBinaryOffsets(ReadOnlySpan<int> source, Span<int> destination, CancellationToken cancellationToken)
    {
        var baseOffset = source[0];
        for (var index = 0; index < source.Length; index++)
        {
            if ((index & 1023) == 0)
                cancellationToken.ThrowIfCancellationRequested();
            destination[index] = source[index] - baseOffset;
        }
    }

    private sealed class Enumerator(ColumnCursor cursor) : IAsyncEnumerator<ParquetBatch>
    {
        private ParquetBatch? _current;

        public ParquetBatch Current => _current ??
            throw new InvalidOperationException("The enumerator has no current batch.");

        public async ValueTask<bool> MoveNextAsync()
        {
            var moving = cursor.MoveNextAsync();
            var moved = moving.IsCompletedSuccessfully
                ? moving.Result
                : await moving.ConfigureAwait(false);
            if (!moved)
            {
                _current = null;
                return false;
            }
            var decoded = cursor.Current;
            ParquetColumnBatch[] columns = [decoded.Column];
            _current = new ParquetBatch(
                decoded.RowOffset,
                decoded.RowGroupOrdinal,
                decoded.RowOffsetInGroup,
                decoded.RowCount,
                columns,
                decoded.Lifetime,
                decoded.Owners);
            return true;
        }

        public ValueTask DisposeAsync()
        {
            cursor.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // Concrete internal cursor: disposal is synchronous, so coordinators release it directly without blocking fallback waits.
    internal sealed class ColumnCursor : IDisposable
    {
        // One explicit checked page plan per page: PreflightPageHeader validates the
        // header once and records the classification, so post-payload dispatch consumes
        // checked values instead of re-deriving and re-validating them. Raw wire codes
        // stay raw; resolved schema kinds are non-nullable after the support check.
        private readonly record struct CheckedPagePlan(
            ValidatedPageType PageType,
            int ValueCount,
            int EncodingCode,
            bool DictionaryEncoded,
            ParquetPhysicalType PhysicalType,
            ParquetRepetition Repetition,
            ParquetCompressionCodec? CompressionCodec);

        private readonly ParquetFile _file;
        private readonly int _targetBatchRowCount;
        private readonly ScanRowGroup[] _rowGroups;
        private readonly ParquetColumn _column;
        private readonly CancellationTokenSource? _userLinkedCancellation;
        private readonly CancellationTokenSource? _linkedCancellation;
        private readonly CancellationToken _cancellationToken;
        private readonly ParquetScanMemoryBudget _memoryBudget;
        private readonly long _targetBinaryBatchBytes;
        private readonly PooledArrayOwnerCache<byte> _pagePayloadCache;
        private readonly ScanLifetimeOwnership _lifetimeOwnership;
        private readonly int _repeatedDefinition;
        private readonly int _outerDefinition;

        private int _planIndex = -1;
        private ScanRowGroup _plan;
        private long _pageOffset;
        // Where data pages must start: the advertised data offset, or the end
        // of an admitted leading dictionary page when none was advertised.
        private long _expectedDataPageOffset;
        private long _chunkEnd;
        private long _rowsSeenInGroup;
        private long _entriesSeenInGroup;
        private long _accumulatedUncompressedBytes;
        private int _pageOrdinal;
        private long _batchPageOffset;
        // Fixed-width raw payload lease: an owned pool buffer or borrowed immutable memory. Kind distinguishes empty borrowed from none.
        private PagePayloadLease _pagePayloadLease;
        private SnappyBlockDecoder.Window? _pageSnappy;
        private PooledValueLease _pageValues;
        // Explicit validity: None means no page loaded, AllValid means implicitly all-valid, Explicit holds the bitmap.
        private PageValidityState _pageValidity;
        private PooledArrayOwner<int>? _pageBinaryOffsets;
        private PooledArrayOwner<byte>? _pageBinaryPayload;
        private PooledArrayOwner<int>? _pageDictionaryIndices;
        private RepeatedBinaryPage? _pageRepeatedBinary;
        private PooledArrayOwner<byte>? _pageFixedPayload;
        private int _pageFixedWidth;
        private int _pagePayloadSliceRows;
        private readonly ScanDictionaryDecoder _dictionaryDecoder;
        private bool _seenDataPage;
        private int _pageValueCount;
        private int _pageValueIndex;
        private long _pageRowOffset;
        private DecodedColumnBatch? _current;
        private bool _terminated;
        private bool _fileDisposed;
        private bool _disposed;


        public ColumnCursor(
            ScanCursorServices services,
            ParquetColumn column,
            ScanRowGroup[] rowGroups,
            CancellationToken scanCancellation,
            CancellationToken enumerationCancellation,
            ScanLifetimeOwnership lifetimeOwnership)
        {
            void OnFileDisposed()
            {
                _fileDisposed = true;
                Terminate(fileDisposing: true);
            }

            _file = services.File;
            _targetBatchRowCount = services.TargetBatchRowCount;
            _memoryBudget = services.File.ScanMemoryBudget;
            _targetBinaryBatchBytes = services.TargetBinaryBatchBytes;
            _pagePayloadCache = services.File.PagePayloadCache;
            _lifetimeOwnership = lifetimeOwnership;
            _column = column;
            if (column.SchemaElement.MaximumRepetitionLevel == 1)
            {
                var element = column.SchemaElement;
                var elements = services.File.Metadata.Schema.Elements;
                while (element.ParentOrdinal is int parent && parent != 0)
                {
                    if (element.Repetition == ParquetRepetition.Repeated)
                        _repeatedDefinition = element.MaximumDefinitionLevel;
                    element = elements[parent];
                }
                if (element.Repetition == ParquetRepetition.Repeated)
                    _repeatedDefinition = element.MaximumDefinitionLevel;
                if (element.Repetition == ParquetRepetition.Optional)
                    _outerDefinition = element.MaximumDefinitionLevel;
            }
            _dictionaryDecoder = new ScanDictionaryDecoder(column, services.File.CacheProvider);
            _rowGroups = rowGroups;
            if (lifetimeOwnership == ScanLifetimeOwnership.Coordinator)
            {
                _userLinkedCancellation = null;
                _linkedCancellation = null;
                _cancellationToken = scanCancellation;
            }
            else
            {
                (_cancellationToken, _linkedCancellation, _userLinkedCancellation) = ScanCancellation.Compose(
                    scanCancellation,
                    enumerationCancellation,
                    _file.DisposalToken);
            }
            try
            {
                if (lifetimeOwnership == ScanLifetimeOwnership.Enumerator)
                    _file.RegisterScan(OnFileDisposed);
            }
            catch
            {
                // Best-effort rollback preserves the primary construction error.
                try { _linkedCancellation?.Dispose(); } catch (Exception) { }
                try { _userLinkedCancellation?.Dispose(); } catch (Exception) { }
                throw;
            }
        }

        public DecodedColumnBatch Current => _current ?? throw new InvalidOperationException("The enumerator has no current batch.");

        public async ValueTask<bool> MoveNextAsync()
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ObjectDisposedException.ThrowIf(_fileDisposed || _file.IsDisposed, _file);
            if (_terminated)
                return false;
            if (_current is not null && !_current.IsDisposed)
                throw new InvalidOperationException("Dispose the current Parquet batch before advancing the enumerator.");
            _current = null;

            if (_lifetimeOwnership == ScanLifetimeOwnership.Enumerator)
                _file.EnterScanOperation();
            try
            {
                _cancellationToken.ThrowIfCancellationRequested();
                while (true)
                {
                    if ((_pagePayloadLease.HasPayload || _pageSnappy is not null || _pageValues.HasValues ||
                        _pageBinaryOffsets is not null || _pageDictionaryIndices is not null ||
                        _pageFixedPayload is not null || _pageRepeatedBinary is not null) &&
                        TryCreateBatchFromPage(out var batch))
                    {
                        // Pre-publication boundary: a token cancelled during decoding must
                        // surface instead of yielding a batch. The built batch is released
                        // best-effort so the cancellation stays the primary error.
                        try
                        {
                            _cancellationToken.ThrowIfCancellationRequested();
                        }
                        catch
                        {
                            try { batch.Dispose(); } catch (Exception) { }
                            throw;
                        }

                        _current = batch;
                        return true;
                    }

                    DisposePage();
                    if (_planIndex < 0 || _rowsSeenInGroup >= _plan.RowGroup.RowCount)
                    {
                        if (_planIndex >= 0 && _pageOffset != _chunkEnd)
                            throw new ParquetFormatException("A column chunk contains trailing pages or bytes after its declared rows.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                        if (_planIndex >= 0 && _accumulatedUncompressedBytes != _plan.RowGroup.Columns[_column.Ordinal].TotalUncompressedSize)
                            throw new ParquetFormatException("Decoded page sizes do not match the column-chunk uncompressed total.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                        if (_planIndex >= 0 && _repeatedDefinition != 0 &&
                            _entriesSeenInGroup != _plan.RowGroup.Columns[_column.Ordinal].ValueCount)
                            throw PageFormat("Repeated page entry counts do not match their column chunk.");

                        if (!MoveToNextRowGroup())
                        {
                            Terminate(fileDisposing: false);
                            return false;
                        }
                    }

                    try
                    {
                        await LoadNextPageAsync().ConfigureAwait(false);
                    }
                    catch (ParquetLimitExceededException exception) when (exception.ColumnOrdinal is null)
                    {
                        throw new ParquetLimitExceededException($"Loading a page failed. {exception.Message}", exception, CurrentPageLocation());
                    }
                }
            }
            catch (OperationCanceledException) when (_file.IsDisposed)
            {
                // Best-effort termination preserves the primary cancellation for
                // conversion into a file-disposal error below.
                try { Terminate(fileDisposing: false); } catch (Exception) { }
                throw new ObjectDisposedException(nameof(ParquetFile));
            }
            catch
            {
                // Best-effort termination preserves the primary scan error.
                try { Terminate(fileDisposing: false); } catch (Exception) { }
                throw;
            }
            finally
            {
                if (_lifetimeOwnership == ScanLifetimeOwnership.Enumerator)
                    _file.ExitScanOperation();
            }

            bool MoveToNextRowGroup()
            {
                _dictionaryDecoder.Reset();
                while (++_planIndex < _rowGroups.Length)
                {
                    _plan = _rowGroups[_planIndex];
                    if (_plan.Count == 0)
                        continue;
                    var chunk = _plan.RowGroup.Columns[_column.Ordinal];

                    _pageOffset = chunk.DictionaryPageOffset.HasValue
                        ? Math.Min(chunk.DictionaryPageOffset.Value, chunk.DataPageOffset)
                        : chunk.DataPageOffset;
                    _expectedDataPageOffset = chunk.DataPageOffset;
                    _chunkEnd = checked(_pageOffset + chunk.TotalCompressedSize);
                    _rowsSeenInGroup = 0;
                    _entriesSeenInGroup = 0;
                    _accumulatedUncompressedBytes = 0;
                    _pageOrdinal = 0;
                    _seenDataPage = false;
                    return true;
                }
                return false;
            }

            void AccumulateUncompressed(ValidatedPageHeader accumulatedHeader, int accumulatedHeaderByteCount)
            {
                long pageUncompressed;
                try
                {
                    pageUncompressed = checked((long)accumulatedHeaderByteCount + accumulatedHeader.UncompressedSize);
                    _accumulatedUncompressedBytes = checked(_accumulatedUncompressedBytes + pageUncompressed);
                }
                catch (OverflowException exception)
                {
                    throw new ParquetFormatException("Column-chunk uncompressed sizes overflow.", exception, ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                }
                if (_accumulatedUncompressedBytes > _plan.RowGroup.Columns[_column.Ordinal].TotalUncompressedSize)
                    throw new ParquetFormatException("Decoded pages exceed the column-chunk uncompressed total.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
            }

            CheckedPagePlan PreflightPageHeader(ValidatedPageHeader preflightHeader, int preflightHeaderByteCount)
            {
                if (preflightHeader.PageType is not ValidatedPageType.DataV1 and not ValidatedPageType.Dictionary and not ValidatedPageType.DataV2)
                    throw new ParquetUnsupportedFeatureException("This scan path requires Data Page V1 or V2.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                var preflightPhysicalType = _column.SchemaElement.PhysicalType;
                if (preflightPhysicalType is not ParquetPhysicalType.Boolean and
                    not ParquetPhysicalType.Int32 and
                    not ParquetPhysicalType.Int64 and
                    not ParquetPhysicalType.Float and
                    not ParquetPhysicalType.Double and
                    not ParquetPhysicalType.ByteArray and
                    not ParquetPhysicalType.FixedLengthByteArray ||
                    _column.SchemaElement.Repetition is not ParquetRepetition.Required and not ParquetRepetition.Optional)
                    throw new ParquetUnsupportedFeatureException("This scan path currently supports only required or optional flat Core 0.1 leaves.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                var physicalType = preflightPhysicalType.Value;
                var repetition = _column.SchemaElement.Repetition.Value;
                var preflightCodec = _plan.RowGroup.Columns[_column.Ordinal].CompressionCodec;
                var preflightChunk = _plan.RowGroup.Columns[_column.Ordinal];
                var preflightDictionaryOffset = preflightChunk.DictionaryPageOffset;
                var preflightDataOffset = preflightChunk.DataPageOffset;
                if (preflightHeader.PageType == ValidatedPageType.Dictionary)
                {
                    if (_seenDataPage || _dictionaryDecoder.HasDictionary)
                        throw PageFormat("A dictionary page is duplicated or appears after data pages.");
                    if (preflightDictionaryOffset.HasValue)
                    {
                        if (_pageOffset != preflightDictionaryOffset.Value)
                            throw PageFormat("A dictionary-page offset does not match its advertised position.");
                    }
                    else if (_pageOffset != preflightDataOffset)
                        throw PageFormat("A dictionary-page offset does not match its advertised position.");
                    else
                    {
                        // Tolerated producer shape (observed in Parquet.NET output):
                        // no dictionary offset is advertised, but the leading page
                        // at the data offset is a dictionary page. Only this exact
                        // position qualifies; encoding, size, and payload checks
                        // below still apply, and data pages must follow at the
                        // computed end.
                        _expectedDataPageOffset = checked(_pageOffset + preflightHeaderByteCount + preflightHeader.CompressedSize);
                    }
                    if (preflightHeader.Dictionary.EncodingCode is not (int)ParquetEncoding.Plain and
                        not (int)ParquetEncoding.PlainDictionary)
                        throw new ParquetUnsupportedFeatureException("Dictionary values require the PLAIN or legacy PLAIN_DICTIONARY marker.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    if (preflightHeader.Dictionary.ValueCount > _file.Options.MaximumDictionaryEntries ||
                        preflightHeader.UncompressedSize > _file.Options.MaximumDictionaryBytes)
                        throw new ParquetLimitExceededException("A dictionary exceeds the configured entry or byte limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    AccumulateUncompressed(preflightHeader, preflightHeaderByteCount);
                    return new CheckedPagePlan(
                        ValidatedPageType.Dictionary,
                        0,
                        preflightHeader.Dictionary.EncodingCode,
                        false,
                        physicalType,
                        repetition,
                        preflightCodec);
                }
                var preflightValueCount = preflightHeader.PageType switch
                {
                    ValidatedPageType.DataV1 => preflightHeader.DataV1.ValueCount,
                    ValidatedPageType.DataV2 => preflightHeader.DataV2.ValueCount,
                    _ => throw new InvalidOperationException("A validated data page has no data header."),
                };
                var preflightEncodingCode = preflightHeader.PageType switch
                {
                    ValidatedPageType.DataV1 => preflightHeader.DataV1.EncodingCode,
                    ValidatedPageType.DataV2 => preflightHeader.DataV2.EncodingCode,
                    _ => throw new InvalidOperationException("A validated data page has no data header."),
                };
                if (preflightEncodingCode is not (int)ParquetEncoding.Plain and
                    not (int)ParquetEncoding.PlainDictionary and
                    not (int)ParquetEncoding.RunLengthDictionary)
                    throw new ParquetUnsupportedFeatureException("The data-page value encoding is unsupported.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                if (preflightValueCount > _file.Options.MaximumValuesPerPage)
                    throw new ParquetLimitExceededException("A data page exceeds the configured value-count limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                if (_repeatedDefinition != 0 && preflightValueCount > preflightChunk.ValueCount - _entriesSeenInGroup)
                    throw PageFormat("Repeated data pages contain more entries than the column chunk declares.");
                if (_repeatedDefinition == 0 && preflightValueCount > _plan.RowGroup.RowCount - _rowsSeenInGroup)
                    throw new ParquetFormatException(
                        "Data pages contain more rows than the row group declares.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                if (!_seenDataPage && !_dictionaryDecoder.HasDictionary && preflightDictionaryOffset.HasValue)
                {
                    if (_pageOffset == preflightDictionaryOffset.Value)
                        throw PageFormat("A data page occupies the advertised dictionary-page offset.");
                    if (preflightDictionaryOffset.Value > _pageOffset)
                        throw PageFormat("A dictionary-page offset lies after data pages.");
                }
                if (_dictionaryDecoder.HasDictionary && !_seenDataPage && _pageOffset != _expectedDataPageOffset)
                    throw PageFormat("A data-page offset does not match its advertised position.");
                var preflightDictionaryEncoded = preflightEncodingCode is (int)ParquetEncoding.PlainDictionary or
                    (int)ParquetEncoding.RunLengthDictionary;
                if (preflightDictionaryEncoded && !_dictionaryDecoder.HasDictionary)
                    throw PageFormat("A dictionary-encoded data page has no preceding dictionary page.");
                if (_repeatedDefinition == 0 && _column.SchemaElement.Repetition == ParquetRepetition.Optional &&
                    preflightHeader.PageType == ValidatedPageType.DataV1 &&
                    preflightHeader.DataV1.DefinitionEncodingCode != (int)ParquetEncoding.RunLength)
                {
                    if (preflightDictionaryEncoded ||
                        preflightPhysicalType == ParquetPhysicalType.ByteArray ||
                        preflightPhysicalType == ParquetPhysicalType.FixedLengthByteArray)
                        throw new ParquetUnsupportedFeatureException("Optional definition levels require V1 RLE/bit-packed hybrid encoding.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    throw new ParquetUnsupportedFeatureException("Optional definition levels require RLE/bit-packed hybrid encoding.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                }
                if (preflightHeader.PageType == ValidatedPageType.DataV2)
                {
                    var preflightV2 = preflightHeader.DataV2;
                    if (_repeatedDefinition != 0)
                    {
                        if (preflightV2.RowCount > _plan.RowGroup.RowCount - _rowsSeenInGroup)
                            throw PageFormat("A repeated V2 page exceeds the row group row count.");
                    }
                    else if (_column.SchemaElement.Repetition == ParquetRepetition.Required)
                    {
                        DefinitionLevelCodec.ValidateRequiredV2(preflightV2, preflightValueCount, CurrentPageLocation());
                    }
                    else if (preflightV2.RowCount != preflightValueCount || preflightV2.RepetitionLevelsByteLength != 0)
                    {
                        if (preflightDictionaryEncoded ||
                            preflightPhysicalType == ParquetPhysicalType.ByteArray ||
                            preflightPhysicalType == ParquetPhysicalType.FixedLengthByteArray)
                            throw PageFormat("A flat optional V2 page has inconsistent row or repetition fields.");
                        if (preflightV2.RowCount != preflightValueCount)
                            throw PageFormat("A flat V2 page has different row and value counts.");
                        throw PageFormat("A flat V2 page contains repetition-level bytes.");
                    }
                    if (V2ValueSectionIsUncompressed(preflightHeader, preflightCodec, out _))
                    {
                        if (preflightHeader.CompressedSize != preflightHeader.UncompressedSize)
                            throw PageFormat("An uncompressed V2 value section has inconsistent sizes.");
                    }
                }
                else
                {
                    if (preflightCodec == ParquetCompressionCodec.Uncompressed &&
                        preflightHeader.UncompressedSize != preflightHeader.CompressedSize)
                        throw new ParquetFormatException(
                            "An uncompressed page declares different compressed and uncompressed sizes.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                }
                AccumulateUncompressed(preflightHeader, preflightHeaderByteCount);
                return new CheckedPagePlan(
                    preflightHeader.PageType,
                    preflightValueCount,
                    preflightEncodingCode,
                    preflightDictionaryEncoded,
                    physicalType,
                    repetition,
                    preflightCodec);
            }

            async ValueTask LoadNextPageAsync()
            {
                if (_pageOffset >= _chunkEnd)
                    throw new ParquetFormatException(
                        "A column chunk ended before its declared row count.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                if (_pageOrdinal >= _file.Options.MaximumPagesPerColumnChunk)
                    throw new ParquetLimitExceededException("A column chunk exceeds the configured page-count limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));


                var parsed = await ScanPageReader.ReadPageHeaderAsync(_file.Source, _file.Options, _pagePayloadCache, _cancellationToken, _pageOffset, _chunkEnd, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal).ConfigureAwait(false);
                _cancellationToken.ThrowIfCancellationRequested();
                var header = parsed.Header;
                var payloadOffset = checked(_pageOffset + parsed.HeaderByteCount);
                var nextPageOffset = checked(payloadOffset + header.CompressedSize);
                if (nextPageOffset > _chunkEnd)
                    throw new ParquetFormatException(
                        "A page payload exceeds its enclosing column chunk.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                var plan = PreflightPageHeader(header, parsed.HeaderByteCount);

                var pageValueCount = plan.ValueCount;
                if (_repeatedDefinition != 0 && header.PageType == ValidatedPageType.DataV1 && nextPageOffset != _chunkEnd)
                    throw new ParquetUnsupportedFeatureException(
                        "Repeated Data Page V1 requires one data page per column chunk.", CurrentPageLocation());
                var selectedStart = _plan.StartInGroup;
                var selectedEnd = checked(selectedStart + _plan.Count);
                var pageStartInGroup = _rowsSeenInGroup;
                var pageEndInGroup = checked(pageStartInGroup + (long)pageValueCount);
                var overlapStart = Math.Max(pageStartInGroup, selectedStart);
                var overlapEnd = Math.Min(pageEndInGroup, selectedEnd);
                if ((header.PageType is ValidatedPageType.DataV1 or ValidatedPageType.DataV2) &&
                    _repeatedDefinition == 0 &&
                    overlapEnd <= overlapStart)
                {
                    _seenDataPage = true;
                    _pageValueCount = 0;
                    _pageValueIndex = 0;
                    _pageRowOffset = _rowsSeenInGroup;
                    _rowsSeenInGroup = pageEndInGroup;
                    _pageOffset = nextPageOffset;
                    _pageOrdinal++;
                    return;
                }
                var sliceEncodingCode = header.PageType switch
                {
                    ValidatedPageType.DataV1 => header.DataV1.EncodingCode,
                    ValidatedPageType.DataV2 => header.DataV2.EncodingCode,
                    _ => -1,
                };
                var sliceByteWidth = _column.SchemaElement.PhysicalType switch
                {
                    ParquetPhysicalType.Int32 or ParquetPhysicalType.Float => sizeof(int),
                    ParquetPhysicalType.Int64 or ParquetPhysicalType.Double => sizeof(long),
                    ParquetPhysicalType.FixedLengthByteArray => _column.SchemaElement.TypeLength ?? 0,
                    _ => 0,
                };
                var sliceCodec = _plan.RowGroup.Columns[_column.Ordinal].CompressionCodec;
                var partialPage = overlapStart > pageStartInGroup || overlapEnd < pageEndInGroup;
                var sliceCandidate = partialPage &&
                    _column.SchemaElement.Repetition == ParquetRepetition.Required &&
                    sliceEncodingCode == (int)ParquetEncoding.Plain &&
                    sliceByteWidth > 0 &&
                    sliceCodec == ParquetCompressionCodec.Uncompressed;
                var sliceValueOffset = sliceCandidate && header.PageType == ValidatedPageType.DataV2
                    ? DefinitionLevelCodec.GetV2LevelByteCount(header.DataV2, CurrentPageLocation())
                    : 0;
                var sliceEligible = sliceCandidate &&
                    (header.PageType != ValidatedPageType.DataV2 || sliceValueOffset == 0);
                var sliceStartRow = sliceEligible ? checked((int)(overlapStart - pageStartInGroup)) : 0;
                var sliceRowCount = sliceEligible ? checked((int)(overlapEnd - overlapStart)) : 0;
                if (sliceEligible && _column.SchemaElement.PhysicalType == ParquetPhysicalType.FixedLengthByteArray)
                {
                    // Bounded slice reads never observe the whole page, so the
                    // original header/count/size validation happens here: a
                    // truncated declaration must report malformed instead of a
                    // short read or an argument error during slicing.
                    var slicedWidth = _column.SchemaElement.TypeLength ?? 0;
                    if (slicedWidth <= 0)
                        throw PageFormat("A FIXED_LEN_BYTE_ARRAY column has an invalid width.");
                    if (slicedWidth > _file.Options.MaximumBinaryValueBytes)
                        throw new ParquetLimitExceededException("A FIXED_LEN_BYTE_ARRAY value exceeds the configured byte limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    if (header.CompressedSize != checked((long)pageValueCount * slicedWidth))
                        throw PageFormat("A PLAIN FIXED_LEN_BYTE_ARRAY payload length is inconsistent.");
                }

                PooledArrayOwner<byte>? compressedPayload = null;
                PooledArrayOwner<byte>? decodedPayload = null;
                Exception? loadFailure = null;
                try
                {
                    var codec = plan.CompressionCodec;
                    var decodedPage = await DecodePagePayloadAsync(
                        header,
                        plan,
                        payloadOffset,
                        sliceEligible,
                        sliceStartRow,
                        sliceRowCount,
                        sliceByteWidth).ConfigureAwait(false);
                    compressedPayload = decodedPage.Compressed;
                    decodedPayload = decodedPage.DecodedOwned;
                    _pageSnappy = decodedPage.Snappy;
                    ReadOnlyMemory<byte> decodedMemory = decodedPage.Decoded;
                    var slicedPage = decodedPage.SlicedPage;
                    if (slicedPage)
                        _pagePayloadSliceRows = sliceStartRow;
                    if (plan.PageType == ValidatedPageType.Dictionary)
                    {
                        _dictionaryDecoder.DecodePage(decodedMemory.Span, header.Dictionary.ValueCount, plan.PhysicalType, _file.Options, _memoryBudget, CurrentPageLocation(), _cancellationToken);
                        _pageOffset = nextPageOffset;
                        _pageOrdinal++;
                    }
                    else
                    {
                        _seenDataPage = true;
                        var valueCount = plan.ValueCount;
                        var rowCount = valueCount;
                        var batchRowStart = 0;
                        var batchRowCount = valueCount;
                        if (_repeatedDefinition != 0)
                        {
                            _pageRepeatedBinary = RepeatedBinaryPage.Decode(header, decodedMemory, valueCount,
                                _column.SchemaElement.MaximumDefinitionLevel, _repeatedDefinition, plan.DictionaryEncoded,
                                decodedPayload?.Array.Length ?? 0, _dictionaryDecoder, _file.Options, _memoryBudget,
                                CurrentPageLocation(), _cancellationToken);
                            if (_pageRepeatedBinary.RetainsPlainPayload && decodedPayload is not null)
                            {
                                // Plain value positions refer into this page's serialized bytes.
                                _pagePayloadLease.SetOwned(decodedPayload);
                                decodedPayload = null;
                            }
                            rowCount = _pageRepeatedBinary.Rows.Length - 1;
                            batchRowCount = rowCount;
                            if (rowCount > _plan.RowGroup.RowCount - _rowsSeenInGroup)
                                throw PageFormat("Repeated data pages contain more rows than the row group declares.");
                            _entriesSeenInGroup += valueCount;
                        }
                        else if (_pageSnappy is not null)
                        {
                            _pageValidity.SetAllValid();
                        }
                        else if (plan.DictionaryEncoded)
                        {
                            _dictionaryDecoder.DecodeDataPage(header, decodedMemory.Span, valueCount, plan.PhysicalType, _memoryBudget, ref _pageValues, ref _pageValidity, ref _pageDictionaryIndices, CurrentPageLocation(), _cancellationToken);
                        }
                        else if (plan.PhysicalType == ParquetPhysicalType.ByteArray)
                        {
                            batchRowStart = checked((int)(overlapStart - pageStartInGroup));
                            batchRowCount = checked((int)(overlapEnd - overlapStart));
                            DecodeBinaryPage(header, decodedMemory.Span, valueCount, batchRowStart, batchRowCount);
                        }
                        else if (plan.PhysicalType == ParquetPhysicalType.FixedLengthByteArray)
                        {
                            if (slicedPage)
                            {
                                DecodeSlicedFixedLengthByteArrayPage(decodedMemory.Span, sliceRowCount, _column.SchemaElement.TypeLength ?? 0);
                                batchRowStart = sliceStartRow;
                                batchRowCount = sliceRowCount;
                            }
                            else
                            {
                                DecodeFixedLengthByteArrayPage(header, decodedMemory.Span, valueCount);
                            }
                        }
                        else if (plan.Repetition == ParquetRepetition.Required)
                        {
                            var valueOffset = header.PageType == ValidatedPageType.DataV2 ? DefinitionLevelCodec.GetV2LevelByteCount(header.DataV2, CurrentPageLocation()) : 0;
                            var expectedBytes = PlainDecoder.GetPlainByteCount(plan.PhysicalType, valueCount, CurrentPageLocation());
                            var storedValuesLength = codec == ParquetCompressionCodec.Uncompressed ? header.CompressedSize : decodedMemory.Length;
                            if (storedValuesLength - valueOffset != expectedBytes)
                                throw new ParquetFormatException(
                                    "A PLAIN fixed-width page payload length does not match its value count.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                            if (plan.PhysicalType == ParquetPhysicalType.Boolean)
                            {
                                DecodeRequiredBooleanPage(decodedMemory.Span[valueOffset..], valueCount);
                            }
                            else
                            {
                                if (valueOffset == 0)
                                {
                                    if (decodedPayload is null)
                                    {
                                        _pagePayloadLease.SetBorrowed(decodedMemory);
                                        _pageValidity.SetAllValid();
                                    }
                                    else
                                    {
                                        _pagePayloadLease.SetOwned(decodedPayload);
                                        decodedPayload = null;
                                        _pageValidity.SetAllValid();
                                    }
                                }
                                else
                                {
                                    var valuesOnly = PooledArrayOwner<byte>.Rent(expectedBytes, _memoryBudget);
                                    decodedMemory.Span[valueOffset..].CopyTo(valuesOnly.Memory.Span);
                                    _pagePayloadLease.SetOwned(valuesOnly);
                                    _pageValidity.SetAllValid();
                                }
                            }
                        }
                        else
                        {
                            if (header.PageType == ValidatedPageType.DataV1)
                            {
                                DecodeOptionalPrimitivePageV1(decodedMemory.Span, valueCount, plan.PhysicalType);
                            }
                            else
                            {
                                var v2 = header.DataV2;
                                DecodeOptionalPrimitivePage(
                                    decodedMemory.Span,
                                    valueCount,
                                    plan.PhysicalType,
                                    0,
                                    v2.DefinitionLevelsByteLength,
                                    v2.DefinitionLevelsByteLength,
                                    v2.NullCount);
                            }
                        }

                        // Binary page slices use selection-relative buffers while
                        // the group cursor still accounts for the complete page.
                        _pageValueCount = batchRowCount;
                        _pageValueIndex = 0;
                        _pageRowOffset = checked(_rowsSeenInGroup + batchRowStart);
                        _batchPageOffset = _pageOffset;
                        _rowsSeenInGroup = checked(_rowsSeenInGroup + rowCount);
                        _pageOffset = nextPageOffset;
                        _pageOrdinal++;
                    }
                }
                catch (Exception exception)
                {
                    loadFailure = exception;
                }
                try { decodedPayload?.Dispose(); } catch (Exception exception) when (loadFailure is null) { loadFailure = exception; } catch (Exception) { }
                try { compressedPayload?.Dispose(); } catch (Exception exception) when (loadFailure is null) { loadFailure = exception; } catch (Exception) { }
                if (loadFailure is not null)
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(loadFailure).Throw();
            }

            bool TryCreateBatchFromPage([NotNullWhen(true)] out DecodedColumnBatch? batch)
            {
                var pageEnd = checked(_pageRowOffset + _pageValueCount);
                var selectedStart = _plan.StartInGroup;
                var selectedEnd = checked(selectedStart + _plan.Count);
                var candidate = Math.Max(checked(_pageRowOffset + _pageValueIndex), selectedStart);
                if (candidate >= pageEnd || candidate >= selectedEnd)
                {
                    _pageValueIndex = _pageValueCount;
                    batch = null;
                    return false;
                }

                var available = Math.Min(pageEnd, selectedEnd) - candidate;
                var count = checked((int)Math.Min(available, _targetBatchRowCount));
                var sourceIndex = checked((int)(candidate - _pageRowOffset));
                while (true)
                {
                    var emittedCount = count;
                    try
                    {
                        batch = _column.SchemaElement.PhysicalType switch
                        {
                            ParquetPhysicalType.Boolean => CreatePrimitiveBatch<bool>(
                                candidate, sourceIndex, count, 0, null),
                            ParquetPhysicalType.Int32 => CreatePrimitiveBatch<int>(
                                candidate, sourceIndex, count, sizeof(int), PlainDecoder.DecodeInt32),
                            ParquetPhysicalType.Int64 => CreatePrimitiveBatch<long>(
                                candidate, sourceIndex, count, sizeof(long), PlainDecoder.DecodeInt64),
                            ParquetPhysicalType.Float => CreatePrimitiveBatch<float>(
                                candidate, sourceIndex, count, sizeof(float), PlainDecoder.DecodeFloat),
                            ParquetPhysicalType.Double => CreatePrimitiveBatch<double>(
                                candidate, sourceIndex, count, sizeof(double), PlainDecoder.DecodeDouble),
                            ParquetPhysicalType.ByteArray when _pageRepeatedBinary is not null =>
                                CreateRepeatedBinaryBatch(_pageRepeatedBinary, candidate, sourceIndex, ref emittedCount),
                            ParquetPhysicalType.ByteArray => CreateBinaryBatch(
                                candidate, sourceIndex, ref emittedCount),
                            ParquetPhysicalType.FixedLengthByteArray => CreateFixedLengthByteArrayBatch(
                                candidate, sourceIndex, ref emittedCount),
                            _ => throw new ParquetUnsupportedFeatureException(
                                "The projected physical type is not available in the Core 0.1 scan path.", ParquetErrorLocation.AtRowGroupColumn(_plan.RowGroup.Ordinal, _column.Ordinal)),
                        };
                        _pageValueIndex = checked(sourceIndex + emittedCount);
                        return true;
                    }
                    catch (ParquetLimitExceededException) when (count > 1)
                    {
                        count = (count + 1) >> 1;
                    }
                    catch (ParquetLimitExceededException exception) when (exception.ColumnOrdinal is null)
                    {
                        throw new ParquetLimitExceededException($"Materializing a column batch failed. {exception.Message}", exception,
                            ParquetErrorLocation.AtPage(_batchPageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal - 1));
                    }
                }
            }

            DecodedColumnBatch CreateRepeatedBinaryBatch(RepeatedBinaryPage page, long candidate, int sourceIndex, ref int count)
            {
                var lifetime = new BatchLifetime();
                var maximumBytes = _file.Options.MaximumBinaryBatchBytes;
                var targetBytes = Math.Min(maximumBytes, _targetBinaryBatchBytes);
                var payloadBytes = page.FitBatch(sourceIndex, ref count, maximumBytes, targetBytes, _cancellationToken);
                var rowOffsets = page.Rows.Span;
                var levels = page.Definitions.Span;
                var owners = new IDisposable[5];
                var ownerCount = 0;
                try
                {
                    ReadOnlyMemory<byte> rowValidity = ReadOnlyMemory<byte>.Empty;
                    if (_outerDefinition != 0)
                    {
                        for (var index = 0; index < count; index++)
                        {
                            if ((index & 1023) == 0)
                                _cancellationToken.ThrowIfCancellationRequested();
                            if (levels[rowOffsets[sourceIndex + index]] >= _outerDefinition)
                                continue;
                            var bitmap = PooledArrayOwner<byte>.Rent((count + 7) / 8, _memoryBudget);
                            owners[ownerCount++] = bitmap;
                            bitmap.Memory.Span.Clear();
                            for (var row = 0; row < count; row++)
                            {
                                if ((row & 1023) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                if (levels[rowOffsets[sourceIndex + row]] >= _outerDefinition)
                                    bitmap.Memory.Span[row >> 3] |= (byte)(1 << (row & 7));
                            }
                            rowValidity = bitmap.Memory;
                            break;
                        }
                    }
                    var validity = new ParquetValidity(lifetime, count, rowValidity, rowValidity.IsEmpty);
                    var column = page.MaterializeSlice(_column, sourceIndex, count, payloadBytes,
                        lifetime, validity, _memoryBudget, owners, ref ownerCount, _cancellationToken);
                    return new DecodedColumnBatch(checked(_plan.RowGroup.RowOffset + candidate), _plan.RowGroup.Ordinal,
                        candidate, count, column, lifetime, owners);
                }
                catch
                {
                    try { OwnerDisposal.DisposeAll(owners); } catch (Exception) { }
                    throw;
                }
            }

            DecodedColumnBatch CreatePrimitiveBatch<T>(
            long candidate,
            int sourceIndex,
            int count,
            int byteWidth,
            PlainPageDecode<T>? decoder)
            where T : unmanaged
            {
                if (sourceIndex == 0 && count == _pageValueCount &&
                    _pageValues.TryTake<T>(out var pageOwner) && pageOwner is not null)
                {
                    var lifetime = new BatchLifetime();
                    var takenValidity = _pageValidity.Take();
                    var validity = new ParquetValidity(
                        lifetime,
                        count,
                        takenValidity is null ? ReadOnlyMemory<byte>.Empty : takenValidity.Memory,
                        takenValidity is null);
                    var values = new ParquetPrimitiveColumnBatch<T>(
                        lifetime,
                        _column,
                        pageOwner.Memory,
                        validity);
                    IDisposable[] owners = takenValidity is null ? [pageOwner] : [pageOwner, takenValidity];
                    var transferredBatch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        values,
                        lifetime,
                        owners);
                    return transferredBatch;
                }

                PooledArrayOwner<T>? owner = _file.RentColumnValues<T>(_column, count);
                PooledArrayOwner<byte>? validityOwner = null;
                try
                {
                    var output = owner.Memory.Span;
                    ReadOnlyMemory<byte> validityBits;
                    bool allValid;
                    if (_pageValues.TryGetValues<T>(out var pageValues) && pageValues is not null)
                    {
                        pageValues.AsSpan(sourceIndex, count).CopyTo(output);
                        validityOwner = CreateBatchValidity(
                            sourceIndex,
                            count,
                            out validityBits,
                            out allValid);
                    }
                    else
                    {
                        if (decoder is null || byteWidth <= 0)
                            throw new InvalidOperationException("The decoded page representation does not match its physical type.");
                        var byteCount = checked(count * byteWidth);
                        if (_pageSnappy is { } snappy)
                        {
                            // The output rent above is the only allocation that can
                            // trigger a smaller retry, before the window advances.
                            Span<byte> scratch = stackalloc byte[256];
                            var decoded = 0;
                            while (decoded < count)
                            {
                                var chunk = Math.Min(count - decoded, scratch.Length / byteWidth);
                                var input = scratch[..(chunk * byteWidth)];
                                snappy.Read(checked((sourceIndex + decoded) * byteWidth), input, _cancellationToken);
                                decoder(input, output.Slice(decoded, chunk), _cancellationToken);
                                decoded += chunk;
                            }
                            if (sourceIndex + count == _pageValueCount || candidate + count == _plan.StartInGroup + _plan.Count)
                            {
                                _pageSnappy = null;
                                snappy.Dispose();
                            }
                        }
                        else
                        {
                            var input = _pagePayloadLease.Span;
                            if (!_pagePayloadLease.HasPayload || input.IsEmpty)
                                throw new InvalidOperationException("A decoded fixed-width page has no payload.");
                            decoder(
                                input.Slice(checked((sourceIndex - _pagePayloadSliceRows) * byteWidth), byteCount),
                                output,
                                _cancellationToken);
                            if (sourceIndex == 0 && count == _pageValueCount)
                                _pagePayloadLease.Dispose();
                        }
                        validityBits = ReadOnlyMemory<byte>.Empty;
                        allValid = true;
                    }

                    var lifetime = new BatchLifetime();
                    var validity = new ParquetValidity(lifetime, count, validityBits, allValid);
                    var values = new ParquetPrimitiveColumnBatch<T>(lifetime, _column, owner.Memory, validity);
                    IDisposable[] owners = validityOwner is null ? [owner] : [owner, validityOwner];
                    var batch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        values,
                        lifetime,
                        owners);
                    owner = null;
                    validityOwner = null;
                    return batch;
                }
                catch
                {
                    // Best-effort rollback preserves the primary error.
                    try { owner?.Dispose(); } catch (Exception) { }
                    try { validityOwner?.Dispose(); } catch (Exception) { }
                    throw;
                }
            }

            DecodedColumnBatch CreateBinaryBatch(long candidate, int sourceIndex, ref int count)
            {
                var location = ParquetErrorLocation.AtRowGroupColumnPage(_plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal - 1);
                ReadOnlySpan<int> sourceOffsets = default;
                ReadOnlySpan<int> dictionaryIndices = default;
                ReadOnlySpan<int> dictionaryOffsets = default;
                ReadOnlySpan<byte> dictionaryPayload = default;
                var baseOffset = 0;
                int payloadLength;
                if (_pageDictionaryIndices is { } indices)
                {
                    dictionaryIndices = indices.Memory.Span.Slice(sourceIndex, count);
                    _dictionaryDecoder.GetBinaryDictionary(out dictionaryOffsets, out dictionaryPayload);
                    var maximum = _file.Options.MaximumBinaryBatchBytes;
                    var target = Math.Min(maximum, _targetBinaryBatchBytes);
                    var first = dictionaryIndices[0];
                    payloadLength = first < 0 ? 0 : dictionaryOffsets[first + 1] - dictionaryOffsets[first];
                    if (payloadLength > maximum)
                        throw new ParquetLimitExceededException("One binary value exceeds the configured batch payload limit.", location);
                    var fit = 1;
                    while (fit < dictionaryIndices.Length)
                    {
                        if ((fit & 1023) == 0)
                            _cancellationToken.ThrowIfCancellationRequested();
                        var index = dictionaryIndices[fit];
                        var valueLength = index < 0 ? 0 : dictionaryOffsets[index + 1] - dictionaryOffsets[index];
                        if (valueLength > target - payloadLength)
                            break;
                        payloadLength += valueLength;
                        fit++;
                    }
                    count = fit;
                }
                else
                {
                    sourceOffsets = (_pageBinaryOffsets ??
                        throw new InvalidOperationException("A decoded BYTE_ARRAY page has no offsets.")).Memory.Span;
                    baseOffset = sourceOffsets[sourceIndex];
                    var low = 0;
                    var high = count;
                    while (low < high)
                    {
                        var middle = low + ((high - low + 1) >> 1);
                        if (sourceOffsets[sourceIndex + middle] - baseOffset <= _file.Options.MaximumBinaryBatchBytes)
                            low = middle;
                        else
                            high = middle - 1;
                    }
                    count = low;
                    payloadLength = sourceOffsets[sourceIndex + count] - baseOffset;
                }
                if (count == 0)
                    throw new ParquetLimitExceededException("One binary value exceeds the configured batch payload limit.", location);

                // A complete page transfers decoded storage into the batch without copying;
                // partial selections use the copy path below.
                if (sourceIndex == 0 && count == _pageValueCount && _pageBinaryOffsets is not null)
                {
                    var transferredLifetime = new BatchLifetime();
                    var takenBinaryValidity = _pageValidity.Take();
                    var transferredValidity = new ParquetValidity(
                        transferredLifetime,
                        count,
                        takenBinaryValidity is null ? ReadOnlyMemory<byte>.Empty : takenBinaryValidity.Memory,
                        takenBinaryValidity is null);
                    var transferredValues = new ParquetBinaryColumnBatch(
                        transferredLifetime,
                        _column,
                        count,
                        _pageBinaryPayload?.Memory ?? ReadOnlyMemory<byte>.Empty,
                        _pageBinaryOffsets.Memory,
                        transferredValidity);
                    var transferredOwnerCount = 1 + (_pageBinaryPayload is not null ? 1 : 0) + (takenBinaryValidity is not null ? 1 : 0);
                    var transferredOwners = new IDisposable[transferredOwnerCount];
                    transferredOwners[0] = _pageBinaryOffsets;
                    var transferredOwnerIndex = 1;
                    if (_pageBinaryPayload is not null)
                        transferredOwners[transferredOwnerIndex++] = _pageBinaryPayload;
                    if (takenBinaryValidity is not null)
                        transferredOwners[transferredOwnerIndex++] = takenBinaryValidity;
                    var transferredBatch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        transferredValues,
                        transferredLifetime,
                        transferredOwners);
                    _pageBinaryOffsets = null;
                    _pageBinaryPayload = null;
                    return transferredBatch;
                }

                PooledArrayOwner<int>? offsets = null;
                PooledArrayOwner<byte>? payload = null;
                PooledArrayOwner<byte>? validityOwner = null;
                try
                {
                    offsets = PooledArrayOwner<int>.Rent(checked(count + 1), _memoryBudget);
                    payload = payloadLength == 0
                        ? null
                        : PooledArrayOwner<byte>.Rent(payloadLength, _memoryBudget);
                    if (dictionaryIndices.IsEmpty)
                    {
                        CopyBinaryOffsets(sourceOffsets.Slice(sourceIndex, count + 1), offsets.Memory.Span, _cancellationToken);
                        if (payload is not null)
                            (_pageBinaryPayload ??
                                throw new InvalidOperationException("A decoded BYTE_ARRAY page has no payload."))
                            .Memory.Span.Slice(baseOffset, payloadLength).CopyTo(payload.Memory.Span);
                    }
                    else
                    {
                        var outputOffsets = offsets.Memory.Span;
                        var output = payload is null ? Span<byte>.Empty : payload.Memory.Span;
                        var written = 0;
                        outputOffsets[0] = 0;
                        for (var row = 0; row < count; row++)
                        {
                            if ((row & 1023) == 0)
                                _cancellationToken.ThrowIfCancellationRequested();
                            var index = dictionaryIndices[row];
                            if (index >= 0)
                            {
                                var value = dictionaryPayload[dictionaryOffsets[index]..dictionaryOffsets[index + 1]];
                                value.CopyTo(output[written..]);
                                written += value.Length;
                            }
                            outputOffsets[row + 1] = written;
                        }
                    }
                    validityOwner = CreateBatchValidity(sourceIndex, count, out var validityBits, out var allValid);

                    var lifetime = new BatchLifetime();
                    var validity = new ParquetValidity(lifetime, count, validityBits, allValid);
                    var values = new ParquetBinaryColumnBatch(
                        lifetime,
                        _column,
                        count,
                        payload?.Memory ?? ReadOnlyMemory<byte>.Empty,
                        offsets.Memory,
                        validity);
                    var ownerCount = 1 + (payload is not null ? 1 : 0) + (validityOwner is not null ? 1 : 0);
                    var owners = new IDisposable[ownerCount];
                    owners[0] = offsets;
                    var ownerIndex = 1;
                    if (payload is not null)
                        owners[ownerIndex++] = payload;
                    if (validityOwner is not null)
                        owners[ownerIndex++] = validityOwner;
                    var batch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        values,
                        lifetime,
                        owners);
                    offsets = null;
                    payload = null;
                    validityOwner = null;
                    return batch;
                }
                catch
                {
                    // Best-effort rollback preserves the primary error.
                    try { offsets?.Dispose(); } catch (Exception) { }
                    try { payload?.Dispose(); } catch (Exception) { }
                    try { validityOwner?.Dispose(); } catch (Exception) { }
                    throw;
                }
            }

            DecodedColumnBatch CreateFixedLengthByteArrayBatch(long candidate, int sourceIndex, ref int count)
            {
                var indices = _pageDictionaryIndices;
                var width = indices is null ? _pageFixedWidth : _dictionaryDecoder.FixedWidth;
                if (width <= 0)
                    throw new InvalidOperationException("A decoded FIXED_LEN_BYTE_ARRAY page has an invalid width.");
                if (width > _file.Options.MaximumBinaryValueBytes)
                    throw new ParquetLimitExceededException("A FIXED_LEN_BYTE_ARRAY value exceeds the configured byte limit.", ParquetErrorLocation.AtRowGroupColumnPage(_plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal - 1));
                if (indices is not null)
                    count = (int)Math.Min(count, Math.Max(1L, _targetBinaryBatchBytes / width));
                var requestedByteCount = checked((long)count * width);
                if (requestedByteCount > _file.Options.MaximumBinaryBatchBytes || requestedByteCount > int.MaxValue)
                    throw new ParquetLimitExceededException("A FIXED_LEN_BYTE_ARRAY batch exceeds the configured binary batch limit.", ParquetErrorLocation.AtRowGroupColumnPage(_plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal - 1));
                // A complete page transfers decoded storage into the batch without copying;
                // partial selections use the copy path below.
                if (sourceIndex == 0 && count == _pageValueCount && _pageFixedPayload is not null)
                {
                    var transferredLifetime = new BatchLifetime();
                    var takenFixedValidity = _pageValidity.Take();
                    var transferredValidity = new ParquetValidity(
                        transferredLifetime,
                        count,
                        takenFixedValidity is null ? ReadOnlyMemory<byte>.Empty : takenFixedValidity.Memory,
                        takenFixedValidity is null);
                    var transferredValues = new ParquetFixedLengthByteArrayColumnBatch(
                        transferredLifetime,
                        _column,
                        count,
                        width,
                        _pageFixedPayload.Memory,
                        transferredValidity);
                    IDisposable[] transferredOwners = takenFixedValidity is null
                        ? [_pageFixedPayload]
                        : [_pageFixedPayload, takenFixedValidity];
                    var transferredBatch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        transferredValues,
                        transferredLifetime,
                        transferredOwners);
                    _pageFixedPayload = null;
                    return transferredBatch;
                }

                var byteCount = (int)requestedByteCount;
                PooledArrayOwner<byte>? payload = PooledArrayOwner<byte>.Rent(byteCount, _memoryBudget); // requestedByteCount already bounds this rent.
                PooledArrayOwner<byte>? validityOwner = null;
                try
                {
                    var destination = payload.Memory.Span;
                    if (indices is null)
                    {
                        (_pageFixedPayload ??
                            throw new InvalidOperationException("A decoded FIXED_LEN_BYTE_ARRAY page has no payload."))
                            .Memory.Span.Slice(checked(sourceIndex * width), byteCount)
                            .CopyTo(destination);
                    }
                    else
                    {
                        var dictionary = _dictionaryDecoder.FixedPayload;
                        var rows = indices.Memory.Span.Slice(sourceIndex, count);
                        for (var row = 0; row < rows.Length; row++)
                        {
                            if ((row & 1023) == 0)
                                _cancellationToken.ThrowIfCancellationRequested();
                            var slot = destination.Slice(row * width, width);
                            if (rows[row] < 0)
                                slot.Clear();
                            else
                                dictionary.Slice(rows[row] * width, width).CopyTo(slot);
                        }
                    }
                    validityOwner = CreateBatchValidity(sourceIndex, count, out var validityBits, out var allValid);
                    var lifetime = new BatchLifetime();
                    var validity = new ParquetValidity(lifetime, count, validityBits, allValid);
                    var values = new ParquetFixedLengthByteArrayColumnBatch(
                        lifetime,
                        _column,
                        count,
                        width,
                        payload.Memory,
                        validity);
                    IDisposable[] owners = validityOwner is null ? [payload] : [payload, validityOwner];
                    var batch = new DecodedColumnBatch(
                        checked(_plan.RowGroup.RowOffset + candidate),
                        _plan.RowGroup.Ordinal,
                        candidate,
                        count,
                        values,
                        lifetime,
                        owners);
                    payload = null;
                    validityOwner = null;
                    return batch;
                }
                catch
                {
                    // Best-effort rollback preserves the primary error.
                    try { payload?.Dispose(); } catch (Exception) { }
                    try { validityOwner?.Dispose(); } catch (Exception) { }
                    throw;
                }
            }

            PooledArrayOwner<byte>? CreateBatchValidity(
            int sourceIndex,
            int count,
            out ReadOnlyMemory<byte> bits,
            out bool allValid)
            {
                if (_column.SchemaElement.Repetition == ParquetRepetition.Required)
                {
                    bits = ReadOnlyMemory<byte>.Empty;
                    allValid = true;
                    return null;
                }

                // AllValid means the page was loaded with implicitly all-valid rows (for example the specialized optional INT32 path drops its bitmap).
                if (_pageValidity.Kind == PageValidityKind.AllValid)
                {
                    bits = ReadOnlyMemory<byte>.Empty;
                    allValid = true;
                    return null;
                }

                if (_pageValidity.Kind != PageValidityKind.Explicit)
                    throw new InvalidOperationException("No page validity is loaded.");
                return ValidityBitmap.CopySlice(
                    _pageValidity.Bits,
                    sourceIndex,
                    count,
                    _memoryBudget,
                    _cancellationToken,
                    out bits,
                    out allValid);
            }

            void DecodeBinaryPage(ValidatedPageHeader header, ReadOnlySpan<byte> payload, int rowCount, int selectedStart, int selectedCount)
            {
                PooledArrayOwner<byte>? validitySection = null;
                Exception? validityFailure = null;
                try
                {
                    int physicalOffset;
                    if (_column.SchemaElement.Repetition == ParquetRepetition.Required)
                    {
                        if (header.PageType == ValidatedPageType.DataV2)
                            DefinitionLevelCodec.ValidateRequiredV2(header.DataV2, rowCount, CurrentPageLocation());
                        physicalOffset = 0;
                    }
                    else
                    {
                        int levelOffset;
                        int levelByteCount;
                        int? expectedNullCount;
                        if (header.PageType == ValidatedPageType.DataV1)
                        {
                            if (header.DataV1.DefinitionEncodingCode != (int)ParquetEncoding.RunLength)
                                throw new ParquetUnsupportedFeatureException("Optional definition levels require V1 RLE/bit-packed hybrid encoding.", CurrentPageLocation());
                            var section = DefinitionLevelCodec.SplitOptionalV1Section(payload, CurrentPageLocation());
                            levelOffset = section.LevelOffset;
                            levelByteCount = section.LevelByteCount;
                            physicalOffset = section.PhysicalOffset;
                            expectedNullCount = null;
                        }
                        else
                        {
                            if (header.PageType != ValidatedPageType.DataV2)
                                throw new InvalidOperationException("A validated V2 page has no V2 header.");
                            var v2 = header.DataV2;
                            if (v2.RowCount != rowCount || v2.RepetitionLevelsByteLength != 0)
                                throw new ParquetFormatException("A flat optional V2 page has inconsistent row or repetition fields.", CurrentPageLocation());
                            levelOffset = 0;
                            levelByteCount = v2.DefinitionLevelsByteLength;
                            physicalOffset = levelByteCount;
                            expectedNullCount = v2.NullCount;
                        }

                        DecodedBitmapSection binarySection;
                        try
                        {
                            binarySection = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                CurrentPageLocation());
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, CurrentPageLocation());
                        }

                        validitySection = binarySection.Validity;
                        physicalOffset = binarySection.PhysicalOffset;
                    }

                    ReadOnlySpan<byte> validityBits = validitySection is null ? ReadOnlySpan<byte>.Empty : validitySection.Memory.Span;
                    var offsetBytes = checked((selectedCount + 1L) * sizeof(int));
                    if (offsetBytes > _file.Options.MaximumScanPooledBytes)
                        throw new ParquetLimitExceededException("A BYTE_ARRAY page's offsets exceed the configured scan-memory limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                    PooledArrayOwner<int>? offsets = PooledArrayOwner<int>.Rent(checked(selectedCount + 1), _memoryBudget);
                    PooledArrayOwner<byte>? data = null;
                    try
                    {
                        var outputOffsets = offsets.Memory.Span;
                        outputOffsets[0] = 0;
                        var inputOffset = physicalOffset;
                        var selectedEnd = checked(selectedStart + selectedCount);
                        SkipValues(payload, validityBits, 0, selectedStart, ref inputOffset);
                        var copyStart = inputOffset;
                        var aggregateLength = 0;
                        for (var row = selectedStart; row < selectedEnd; row++)
                        {
                            if ((row & 1023) == 0)
                                _cancellationToken.ThrowIfCancellationRequested();
                            if (HasValue(validityBits, row))
                                aggregateLength += ReadValueLength(payload, ref inputOffset);
                            outputOffsets[row - selectedStart + 1] = aggregateLength;
                        }
                        SkipValues(payload, validityBits, selectedEnd, rowCount, ref inputOffset);
                        if (inputOffset != payload.Length)
                            throw PageFormat("A PLAIN BYTE_ARRAY page has trailing physical bytes.");
                        if (offsetBytes + aggregateLength > _file.Options.MaximumScanPooledBytes)
                            throw new ParquetLimitExceededException("A BYTE_ARRAY page exceeds the configured scan-memory limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));


                        if (aggregateLength != 0)
                            data = PooledArrayOwner<byte>.Rent(aggregateLength, _memoryBudget);
                        inputOffset = copyStart;
                        var outputOffset = 0;
                        for (var row = selectedStart; row < selectedEnd; row++)
                        {
                            if ((row & 1023) == 0)
                                _cancellationToken.ThrowIfCancellationRequested();
                            if (!HasValue(validityBits, row))
                                continue;
                            var length = BinaryPrimitives.ReadInt32LittleEndian(payload[inputOffset..]);
                            inputOffset += sizeof(int);
                            if (length != 0)
                                payload.Slice(inputOffset, length).CopyTo(
                                    (data ?? throw new InvalidOperationException("A non-empty BYTE_ARRAY page has no payload buffer."))
                                    .Memory.Span[outputOffset..]);
                            inputOffset += length;
                            outputOffset += length;
                        }
                        if (validitySection is not null && selectedCount != rowCount)
                        {
                            _pageValidity.SetFromNullable(ValidityBitmap.CopySlice(validitySection.Memory,
                                selectedStart, selectedCount, _memoryBudget, _cancellationToken, out _, out _));
                        }
                        else
                        {
                            _pageValidity.SetFromNullable(validitySection);
                            validitySection = null;
                        }
                        _pageBinaryOffsets = offsets;
                        _pageBinaryPayload = data;
                        offsets = null;
                        data = null;
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { offsets?.Dispose(); } catch (Exception) { }
                        try { data?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                }
                catch (Exception exception)
                {
                    validityFailure = exception;
                }
                try { validitySection?.Dispose(); } catch (Exception exception) when (validityFailure is null) { validityFailure = exception; } catch (Exception) { }
                if (validityFailure is not null)
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(validityFailure).Throw();

                static bool HasValue(ReadOnlySpan<byte> bits, int row) =>
                    bits.IsEmpty || (bits[row >> 3] & (1 << (row & 7))) != 0;

                void SkipValues(ReadOnlySpan<byte> data, ReadOnlySpan<byte> bits, int start, int end, ref int offset)
                {
                    for (var row = start; row < end; row++)
                    {
                        if ((row & 1023) == 0)
                            _cancellationToken.ThrowIfCancellationRequested();
                        if (HasValue(bits, row))
                            ReadValueLength(data, ref offset);
                    }
                }

                int ReadValueLength(ReadOnlySpan<byte> data, ref int offset)
                {
                    if (data.Length - offset < sizeof(int))
                        throw PageFormat("A PLAIN BYTE_ARRAY length is truncated.");
                    var length = BinaryPrimitives.ReadInt32LittleEndian(data[offset..]);
                    offset += sizeof(int);
                    if (length < 0 || length > data.Length - offset)
                        throw PageFormat("A PLAIN BYTE_ARRAY length is invalid.");
                    if (length > _file.Options.MaximumBinaryValueBytes)
                        throw new ParquetLimitExceededException("A BYTE_ARRAY value exceeds the configured byte limit.", CurrentPageLocation());
                    offset += length;
                    return length;
                }
            }

            void DecodeFixedLengthByteArrayPage(ValidatedPageHeader header, ReadOnlySpan<byte> payload, int rowCount)
            {
                var width = _column.SchemaElement.TypeLength ?? 0;
                if (width <= 0)
                    throw PageFormat("A FIXED_LEN_BYTE_ARRAY column has an invalid width.");
                if (width > _file.Options.MaximumBinaryValueBytes)
                    throw new ParquetLimitExceededException("A FIXED_LEN_BYTE_ARRAY value exceeds the configured byte limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                PooledArrayOwner<byte>? validitySection = null;
                Exception? validityFailure = null;
                try
                {
                    int physicalOffset;
                    int physicalCount;
                    if (_column.SchemaElement.Repetition == ParquetRepetition.Required)
                    {
                        if (header.PageType == ValidatedPageType.DataV2)
                            DefinitionLevelCodec.ValidateRequiredV2(header.DataV2, rowCount, CurrentPageLocation());
                        physicalOffset = 0;
                        physicalCount = rowCount;
                    }
                    else
                    {
                        int levelOffset;
                        int levelByteCount;
                        int? expectedNullCount;
                        if (header.PageType == ValidatedPageType.DataV1)
                        {
                            if (header.DataV1.DefinitionEncodingCode != (int)ParquetEncoding.RunLength)
                                throw new ParquetUnsupportedFeatureException("Optional definition levels require V1 RLE/bit-packed hybrid encoding.", CurrentPageLocation());
                            var section = DefinitionLevelCodec.SplitOptionalV1Section(payload, CurrentPageLocation());
                            levelOffset = section.LevelOffset;
                            levelByteCount = section.LevelByteCount;
                            physicalOffset = section.PhysicalOffset;
                            expectedNullCount = null;
                        }
                        else
                        {
                            if (header.PageType != ValidatedPageType.DataV2)
                                throw new InvalidOperationException("A validated V2 page has no V2 header.");
                            var v2 = header.DataV2;
                            if (v2.RowCount != rowCount || v2.RepetitionLevelsByteLength != 0)
                                throw new ParquetFormatException("A flat optional V2 page has inconsistent row or repetition fields.", CurrentPageLocation());
                            levelOffset = 0;
                            levelByteCount = v2.DefinitionLevelsByteLength;
                            physicalOffset = levelByteCount;
                            expectedNullCount = v2.NullCount;
                        }

                        DecodedBitmapSection fixedSection;
                        try
                        {
                            fixedSection = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                CurrentPageLocation());
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, CurrentPageLocation());
                        }

                        validitySection = fixedSection.Validity;
                        physicalOffset = fixedSection.PhysicalOffset;
                        physicalCount = fixedSection.ValidCount;
                    }
                    var physicalBytesAvailable = payload.Length - physicalOffset;
                    if (physicalCount > physicalBytesAvailable / width || physicalCount * width != physicalBytesAvailable)
                        throw PageFormat("A PLAIN FIXED_LEN_BYTE_ARRAY payload length is inconsistent.");
                    DecodeFixedLengthByteArrayValues(payload, physicalOffset, rowCount, width, validitySection);
                    validitySection = null;
                }
                catch (Exception exception)
                {
                    validityFailure = exception;
                }
                try { validitySection?.Dispose(); } catch (Exception exception) when (validityFailure is null) { validityFailure = exception; } catch (Exception) { }
                if (validityFailure is not null)
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(validityFailure).Throw();
            }

            void DecodeSlicedFixedLengthByteArrayPage(ReadOnlySpan<byte> payload, int rowCount, int width)
            {
                // The caller validated the width, the full V2 row fields, and the full
                // declared page size before the bounded slice read: the slice holds
                // exactly rowCount required values with no level section.
                if (width <= 0)
                    throw PageFormat("A FIXED_LEN_BYTE_ARRAY column has an invalid width.");
                if (checked((long)rowCount * width) != payload.Length)
                    throw PageFormat("A PLAIN FIXED_LEN_BYTE_ARRAY payload length is inconsistent.");
                DecodeFixedLengthByteArrayValues(payload, 0, rowCount, width, null);
            }

            void DecodeFixedLengthByteArrayValues(ReadOnlySpan<byte> payload, int physicalOffset, int rowCount, int width, PooledArrayOwner<byte>? validity)
            {
                ReadOnlySpan<byte> validityBits = validity is null ? ReadOnlySpan<byte>.Empty : validity.Memory.Span;
                PooledArrayOwner<byte>? values = null;
                try
                {
                    var rowByteCount = checked((long)rowCount * width);
                    if (rowByteCount > int.MaxValue || rowByteCount > _file.Options.MaximumScanPooledBytes)
                        throw new ParquetLimitExceededException("A FIXED_LEN_BYTE_ARRAY page exceeds the configured scan-memory limit.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    values = PooledArrayOwner<byte>.Rent((int)rowByteCount, _memoryBudget);
                    values.Memory.Span.Clear();
                    var physicalIndex = 0;
                    for (var row = 0; row < rowCount; row++)
                    {
                        if ((row & 1023) == 0)
                            _cancellationToken.ThrowIfCancellationRequested();
                        if (!validityBits.IsEmpty && (validityBits[row >> 3] & (1 << (row & 7))) == 0)
                            continue;
                        payload.Slice(physicalOffset + physicalIndex * width, width)
                            .CopyTo(values.Memory.Span.Slice(row * width, width));
                        physicalIndex++;
                    }
                    _pageFixedPayload = values;
                    _pageFixedWidth = width;
                    _pageValidity.SetFromNullable(validity);
                    values = null;
                    validity = null;
                }
                catch
                {
                    // Best-effort rollback preserves the primary page error.
                    try { values?.Dispose(); } catch (Exception) { }
                    try { validity?.Dispose(); } catch (Exception) { }
                    throw;
                }
            }

            void DecodeOptionalPrimitivePageV1(ReadOnlySpan<byte> payload, int rowCount, ParquetPhysicalType physicalType)
            {
                var section = DefinitionLevelCodec.SplitOptionalV1Section(payload, CurrentPageLocation());
                DecodeOptionalPrimitivePage(
                    payload,
                    rowCount,
                    physicalType,
                    section.LevelOffset,
                    section.LevelByteCount,
                    section.PhysicalOffset,
                    null);
            }

            void DecodeOptionalPrimitivePage(
            ReadOnlySpan<byte> payload,
            int rowCount,
            ParquetPhysicalType physicalType,
            int levelOffset,
            int levelByteCount,
            int physicalOffset,
            int? expectedNullCount)
            {
                if (levelOffset < 0 || levelByteCount < 0 || physicalOffset < 0 ||
                    levelOffset > payload.Length || levelByteCount > payload.Length - levelOffset ||
                    physicalOffset > payload.Length)
                    throw PageFormat("An optional page has invalid level or value boundaries.");

                if (physicalType == ParquetPhysicalType.Int32)
                {
                    PooledArrayOwner<int>? rowValues = null;
                    PooledArrayOwner<byte>? validity = null;
                    try
                    {
                        rowValues = _file.RentColumnValues<int>(_column, rowCount);
                        var int32Location = CurrentPageLocation();
                        DecodedBitmapSection int32Section;
                        try
                        {
                            int32Section = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                int32Location);
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, int32Location);
                        }

                        validity = int32Section.Validity;
                        var validCount = int32Section.ValidCount;
                        var int32PhysicalByteCount = payload.Length - int32Section.PhysicalOffset;
                        if ((int32PhysicalByteCount & (sizeof(int) - 1)) != 0 ||
                            int32PhysicalByteCount / sizeof(int) != validCount)
                            throw PageFormat("An optional fixed-width page has an inconsistent physical-value length.");
                        var int32PhysicalPayload = payload.Slice(physicalOffset, int32PhysicalByteCount);
                        var physicalByteOffset = 0;
                        var int32Output = rowValues.Memory.Span;
                        if (validCount == rowCount)
                        {
                            PlainDecoder.DecodeInt32(int32PhysicalPayload, int32Output, _cancellationToken);
                            physicalByteOffset = int32PhysicalPayload.Length;
                        }
                        else
                        {
                            int32Output.Clear();
                            var validityBytes = (validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.")).Memory.Span;
                            for (var byteIndex = 0; byteIndex < validityBytes.Length; byteIndex++)
                            {
                                if ((byteIndex & 511) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                var remainingBits = (uint)validityBytes[byteIndex];
                                while (remainingBits != 0)
                                {
                                    var bitIndex = BitOperations.TrailingZeroCount(remainingBits);
                                    int32Output[(byteIndex << 3) + bitIndex] =
                                        BinaryPrimitives.ReadInt32LittleEndian(
                                            int32PhysicalPayload.Slice(physicalByteOffset, sizeof(int)));
                                    physicalByteOffset += sizeof(int);
                                    remainingBits &= remainingBits - 1;
                                }
                            }
                        }
                        if (physicalByteOffset != int32PhysicalPayload.Length)
                            throw PageFormat("Definition levels do not match the physical-value count.");

                        _pageValues.Set(rowValues);
                        rowValues = null;
                        if (validCount == rowCount)
                        {
                            // The shared section released the all-valid bitmap.
                            _pageValidity.SetAllValid();
                        }
                        else
                        {
                            validity = validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.");
                            _pageValidity.SetExplicit(validity);
                            validity = null;
                        }
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { rowValues?.Dispose(); } catch (Exception) { }
                        try { validity?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                    return;
                }

                void DecodeOptionalBooleanBitmapPage(
                ReadOnlySpan<byte> payload,
                int rowCount,
                int levelOffset,
                int levelByteCount,
                int physicalOffset,
                int? expectedNullCount)
                {
                    PooledArrayOwner<bool>? rowValues = null;
                    PooledArrayOwner<byte>? validity = null;
                    try
                    {
                        rowValues = _file.RentColumnValues<bool>(_column, rowCount);
                        var booleanLocation = CurrentPageLocation();
                        DecodedBitmapSection booleanSection;
                        try
                        {
                            booleanSection = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                booleanLocation);
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, booleanLocation);
                        }

                        validity = booleanSection.Validity;
                        var validCount = booleanSection.ValidCount;
                        var booleanPhysicalByteCount = checked((validCount + 7) / 8);
                        if (booleanPhysicalByteCount != payload.Length - physicalOffset)
                            throw PageFormat("An optional fixed-width page has an inconsistent physical-value length.");
                        var booleanPhysicalPayload = payload.Slice(physicalOffset, booleanPhysicalByteCount);
                        var booleanOutput = rowValues.Memory.Span;
                        if (validCount == rowCount)
                        {
                            PlainDecoder.DecodeBoolean(booleanPhysicalPayload, booleanOutput, _cancellationToken);
                        }
                        else
                        {
                            booleanOutput.Clear();
                            var validityBytes = (validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.")).Memory.Span;
                            var physicalBitIndex = 0;
                            for (var byteIndex = 0; byteIndex < validityBytes.Length; byteIndex++)
                            {
                                if ((byteIndex & 511) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                var remainingBits = (uint)validityBytes[byteIndex];
                                while (remainingBits != 0)
                                {
                                    var bitIndex = BitOperations.TrailingZeroCount(remainingBits);
                                    booleanOutput[(byteIndex << 3) + bitIndex] =
                                        (booleanPhysicalPayload[physicalBitIndex >> 3] & (1 << (physicalBitIndex & 7))) != 0;
                                    physicalBitIndex++;
                                    remainingBits &= remainingBits - 1;
                                }
                            }
                        }

                        _pageValues.Set(rowValues);
                        rowValues = null;
                        if (validCount == rowCount)
                        {
                            // The shared section released the all-valid bitmap.
                            _pageValidity.SetAllValid();
                        }
                        else
                        {
                            validity = validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.");
                            _pageValidity.SetExplicit(validity);
                            validity = null;
                        }
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { rowValues?.Dispose(); } catch (Exception) { }
                        try { validity?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                }

                void DecodeOptionalInt64BitmapPage(
                ReadOnlySpan<byte> payload,
                int rowCount,
                int levelOffset,
                int levelByteCount,
                int physicalOffset,
                int? expectedNullCount)
                {
                    PooledArrayOwner<long>? rowValues = null;
                    PooledArrayOwner<byte>? validity = null;
                    try
                    {
                        rowValues = _file.RentColumnValues<long>(_column, rowCount);
                        var int64Location = CurrentPageLocation();
                        DecodedBitmapSection int64Section;
                        try
                        {
                            int64Section = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                int64Location);
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, int64Location);
                        }

                        validity = int64Section.Validity;
                        var validCount = int64Section.ValidCount;
                        var int64PhysicalByteCount = checked(validCount * sizeof(long));
                        if (int64PhysicalByteCount != payload.Length - physicalOffset)
                            throw PageFormat("An optional fixed-width page has an inconsistent physical-value length.");
                        var int64PhysicalPayload = payload.Slice(physicalOffset, int64PhysicalByteCount);
                        var int64Output = rowValues.Memory.Span;
                        if (validCount == rowCount)
                        {
                            PlainDecoder.DecodeInt64(int64PhysicalPayload, int64Output, _cancellationToken);
                        }
                        else
                        {
                            int64Output.Clear();
                            var validityBytes = (validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.")).Memory.Span;
                            var physicalByteOffset = 0;
                            for (var byteIndex = 0; byteIndex < validityBytes.Length; byteIndex++)
                            {
                                if ((byteIndex & 511) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                var remainingBits = (uint)validityBytes[byteIndex];
                                while (remainingBits != 0)
                                {
                                    var bitIndex = BitOperations.TrailingZeroCount(remainingBits);
                                    int64Output[(byteIndex << 3) + bitIndex] =
                                        BinaryPrimitives.ReadInt64LittleEndian(
                                            int64PhysicalPayload.Slice(physicalByteOffset, sizeof(long)));
                                    physicalByteOffset += sizeof(long);
                                    remainingBits &= remainingBits - 1;
                                }
                            }

                            if (physicalByteOffset != int64PhysicalPayload.Length)
                                throw PageFormat("Definition levels do not match the physical-value count.");
                        }

                        _pageValues.Set(rowValues);
                        rowValues = null;
                        if (validCount == rowCount)
                        {
                            // The shared section released the all-valid bitmap.
                            _pageValidity.SetAllValid();
                        }
                        else
                        {
                            validity = validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.");
                            _pageValidity.SetExplicit(validity);
                            validity = null;
                        }
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { rowValues?.Dispose(); } catch (Exception) { }
                        try { validity?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                }

                void DecodeOptionalFloatBitmapPage(
                ReadOnlySpan<byte> payload,
                int rowCount,
                int levelOffset,
                int levelByteCount,
                int physicalOffset,
                int? expectedNullCount)
                {
                    PooledArrayOwner<float>? rowValues = null;
                    PooledArrayOwner<byte>? validity = null;
                    try
                    {
                        rowValues = _file.RentColumnValues<float>(_column, rowCount);
                        var floatLocation = CurrentPageLocation();
                        DecodedBitmapSection floatSection;
                        try
                        {
                            floatSection = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                floatLocation);
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, floatLocation);
                        }

                        validity = floatSection.Validity;
                        var validCount = floatSection.ValidCount;
                        var floatPhysicalByteCount = checked(validCount * sizeof(int));
                        if (floatPhysicalByteCount != payload.Length - physicalOffset)
                            throw PageFormat("An optional fixed-width page has an inconsistent physical-value length.");
                        var floatPhysicalPayload = payload.Slice(physicalOffset, floatPhysicalByteCount);
                        var floatOutput = rowValues.Memory.Span;
                        if (validCount == rowCount)
                        {
                            PlainDecoder.DecodeFloat(floatPhysicalPayload, floatOutput, _cancellationToken);
                        }
                        else
                        {
                            floatOutput.Clear();
                            var validityBytes = (validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.")).Memory.Span;
                            var physicalByteOffset = 0;
                            for (var byteIndex = 0; byteIndex < validityBytes.Length; byteIndex++)
                            {
                                if ((byteIndex & 511) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                var remainingBits = (uint)validityBytes[byteIndex];
                                while (remainingBits != 0)
                                {
                                    var bitIndex = BitOperations.TrailingZeroCount(remainingBits);
                                    floatOutput[(byteIndex << 3) + bitIndex] =
                                        BinaryPrimitives.ReadSingleLittleEndian(
                                            floatPhysicalPayload.Slice(physicalByteOffset, sizeof(int)));
                                    physicalByteOffset += sizeof(int);
                                    remainingBits &= remainingBits - 1;
                                }
                            }

                            if (physicalByteOffset != floatPhysicalPayload.Length)
                                throw PageFormat("Definition levels do not match the physical-value count.");
                        }

                        _pageValues.Set(rowValues);
                        rowValues = null;
                        if (validCount == rowCount)
                        {
                            // The shared section released the all-valid bitmap.
                            _pageValidity.SetAllValid();
                        }
                        else
                        {
                            validity = validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.");
                            _pageValidity.SetExplicit(validity);
                            validity = null;
                        }
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { rowValues?.Dispose(); } catch (Exception) { }
                        try { validity?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                }

                void DecodeOptionalDoubleBitmapPage(
                ReadOnlySpan<byte> payload,
                int rowCount,
                int levelOffset,
                int levelByteCount,
                int physicalOffset,
                int? expectedNullCount)
                {
                    PooledArrayOwner<double>? rowValues = null;
                    PooledArrayOwner<byte>? validity = null;
                    try
                    {
                        rowValues = _file.RentColumnValues<double>(_column, rowCount);
                        var doubleLocation = CurrentPageLocation();
                        DecodedBitmapSection doubleSection;
                        try
                        {
                            doubleSection = DefinitionLevelCodec.DecodeBitmapSection(
                                payload,
                                rowCount,
                                levelOffset,
                                levelByteCount,
                                physicalOffset,
                                expectedNullCount,
                                _memoryBudget,
                                _cancellationToken,
                                doubleLocation);
                        }
                        catch (ParquetFormatException exception) when (exception.ByteOffset is null)
                        {
                            throw new ParquetFormatException(exception.Message, exception, doubleLocation);
                        }

                        validity = doubleSection.Validity;
                        var validCount = doubleSection.ValidCount;
                        var doublePhysicalByteCount = checked(validCount * sizeof(long));
                        if (doublePhysicalByteCount != payload.Length - physicalOffset)
                            throw PageFormat("An optional fixed-width page has an inconsistent physical-value length.");
                        var doublePhysicalPayload = payload.Slice(physicalOffset, doublePhysicalByteCount);
                        var doubleOutput = rowValues.Memory.Span;
                        if (validCount == rowCount)
                        {
                            PlainDecoder.DecodeDouble(doublePhysicalPayload, doubleOutput, _cancellationToken);
                        }
                        else
                        {
                            doubleOutput.Clear();
                            var validityBytes = (validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.")).Memory.Span;
                            var physicalByteOffset = 0;
                            for (var byteIndex = 0; byteIndex < validityBytes.Length; byteIndex++)
                            {
                                if ((byteIndex & 511) == 0)
                                    _cancellationToken.ThrowIfCancellationRequested();
                                var remainingBits = (uint)validityBytes[byteIndex];
                                while (remainingBits != 0)
                                {
                                    var bitIndex = BitOperations.TrailingZeroCount(remainingBits);
                                    doubleOutput[(byteIndex << 3) + bitIndex] =
                                        BinaryPrimitives.ReadDoubleLittleEndian(
                                            doublePhysicalPayload.Slice(physicalByteOffset, sizeof(long)));
                                    physicalByteOffset += sizeof(long);
                                    remainingBits &= remainingBits - 1;
                                }
                            }

                            if (physicalByteOffset != doublePhysicalPayload.Length)
                                throw PageFormat("Definition levels do not match the physical-value count.");
                        }

                        _pageValues.Set(rowValues);
                        rowValues = null;
                        if (validCount == rowCount)
                        {
                            // The shared section released the all-valid bitmap.
                            _pageValidity.SetAllValid();
                        }
                        else
                        {
                            validity = validity ?? throw new InvalidOperationException("A mixed-validity page has no bitmap.");
                            _pageValidity.SetExplicit(validity);
                            validity = null;
                        }
                    }
                    catch
                    {
                        // Best-effort rollback preserves the primary page error.
                        try { rowValues?.Dispose(); } catch (Exception) { }
                        try { validity?.Dispose(); } catch (Exception) { }
                        throw;
                    }
                }

                switch (physicalType)
                {
                    case ParquetPhysicalType.Boolean:
                        DecodeOptionalBooleanBitmapPage(payload, rowCount, levelOffset, levelByteCount, physicalOffset, expectedNullCount);
                        break;
                    case ParquetPhysicalType.Int64:
                        DecodeOptionalInt64BitmapPage(payload, rowCount, levelOffset, levelByteCount, physicalOffset, expectedNullCount);
                        break;
                    case ParquetPhysicalType.Float:
                        DecodeOptionalFloatBitmapPage(payload, rowCount, levelOffset, levelByteCount, physicalOffset, expectedNullCount);
                        break;
                    case ParquetPhysicalType.Double:
                        DecodeOptionalDoubleBitmapPage(payload, rowCount, levelOffset, levelByteCount, physicalOffset, expectedNullCount);
                        break;
                    default:
                        throw new ParquetUnsupportedFeatureException("The optional physical type is unsupported.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                }
            }


            void DecodeRequiredBooleanPage(ReadOnlySpan<byte> payload, int rowCount)
            {
                PooledArrayOwner<bool>? values = _file.RentColumnValues<bool>(_column, rowCount);
                try
                {
                    PlainDecoder.DecodeBoolean(payload, values.Memory.Span, _cancellationToken);
                    _pageValues.Set(values);
                    values = null;
                    _pageValidity.SetAllValid();
                }
                catch
                {
                    // Best-effort rollback preserves the primary page error.
                    try { values?.Dispose(); } catch (Exception) { }
                    throw;
                }
            }


            ParquetFormatException PageFormat(string message) => new(
            message,
            ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

            ParquetErrorLocation CurrentPageLocation() => ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal);

        }
        public void Dispose()
        {
            if (!_disposed)
            {
                _disposed = true;
                Terminate(fileDisposing: false);
            }
        }

        private void DisposePage()
        {
            Exception? failure = null;
            try { _pagePayloadLease.Dispose(); } catch (Exception exception) when (failure is null) { failure = exception; } catch (Exception) { }
            try { _pageValues.Dispose(); } catch (Exception exception) when (failure is null) { failure = exception; } catch (Exception) { }
            try { _pageValidity.Dispose(); } catch (Exception exception) when (failure is null) { failure = exception; } catch (Exception) { }
            OwnerDisposal.Dispose(_pageSnappy, ref failure);
            _pageSnappy = null;
            OwnerDisposal.Dispose(_pageBinaryOffsets, ref failure);
            _pageBinaryOffsets = null;
            OwnerDisposal.Dispose(_pageBinaryPayload, ref failure);
            _pageBinaryPayload = null;
            OwnerDisposal.Dispose(_pageDictionaryIndices, ref failure);
            _pageDictionaryIndices = null;
            OwnerDisposal.Dispose(_pageRepeatedBinary, ref failure);
            _pageRepeatedBinary = null;
            OwnerDisposal.Dispose(_pageFixedPayload, ref failure);
            _pageFixedPayload = null;
            _pageFixedWidth = 0;
            _pagePayloadSliceRows = 0;
            _pageValueCount = 0;
            _pageValueIndex = 0;
            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }

        private void Terminate(bool fileDisposing)
        {
            if (_terminated && !fileDisposing)
                return;
            _terminated = true;
            Exception? failure = null;
            try { DisposePage(); } catch (Exception exception) { failure = exception; }
            OwnerDisposal.Dispose(_dictionaryDecoder, ref failure);
            // File disposal clears the registration before invoking this callback.
            if (!fileDisposing && _lifetimeOwnership == ScanLifetimeOwnership.Enumerator)
            {
                try { _file.UnregisterScan(); } catch (Exception exception) when (failure is null) { failure = exception; } catch (Exception) { }
            }

            OwnerDisposal.Dispose(_linkedCancellation, ref failure);
            OwnerDisposal.Dispose(_userLinkedCancellation, ref failure);
            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }

        // One explicit decoded page payload per page: payload acquisition (borrow or
        // rent, CRC, decompression) separated from cursor progression, so LoadNextPageAsync
        // orchestrates offsets and row counts while this owns the decoded bytes and
        // their pooled owners. Ownership transfers to the caller on success.
        private readonly record struct DecodedPagePayload(
            ReadOnlyMemory<byte> Decoded,
            PooledArrayOwner<byte>? Compressed,
            PooledArrayOwner<byte>? DecodedOwned,
            bool SlicedPage,
            SnappyBlockDecoder.Window? Snappy);

        private async ValueTask<DecodedPagePayload> DecodePagePayloadAsync(
            ValidatedPageHeader header,
            CheckedPagePlan plan,
            long payloadOffset,
            bool sliceEligible,
            int sliceStartRow,
            int sliceRowCount,
            int sliceByteWidth)
        {
            PooledArrayOwner<byte>? compressedPayload = null;
            PooledArrayOwner<byte>? decodedPayload = null;
            Exception? decodeFailure = null;
            try
            {
                ReadOnlyMemory<byte> compressedMemory;
                var slicedPage = false;
                var pageBorrowed = ScanPageReader.TryGetSourceMemory(_file.Source, _file.Length, payloadOffset, header.CompressedSize, out var borrowedPage);
                if (sliceEligible && pageBorrowed)
                {
                    if (header.Crc is int borrowedCrc && ScanPageReader.ComputeCrc32(borrowedPage.Span, _cancellationToken) != unchecked((uint)borrowedCrc))
                        throw new ParquetFormatException(
                            "A page CRC does not match its serialized payload.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                    compressedMemory = borrowedPage.Slice(checked(sliceStartRow * sliceByteWidth), checked(sliceRowCount * sliceByteWidth));
                    slicedPage = true;
                }
                else if (sliceEligible && header.Crc is null)
                {
                    // Opaque source without a CRC: only selected bytes are read, so no
                    // CRC is owed and none is performed; chunk accounting still uses
                    // the header sizes validated above.
                    var sliceLength = checked(sliceRowCount * sliceByteWidth);
                    compressedPayload = RentPayloadBuffer(sliceLength);
                    await ScanPageReader.ReadExactlyAsync(
                        _file.Source,
                        _cancellationToken,
                        checked(payloadOffset + (long)sliceStartRow * sliceByteWidth),
                        new ArraySegment<byte>(compressedPayload.Array, 0, compressedPayload.Memory.Length),
                        "The immutable input ended during a page read.",
                        ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal))
                        .ConfigureAwait(false);
                    compressedMemory = compressedPayload.Memory;
                    slicedPage = true;
                }
                else if (pageBorrowed)
                {
                    compressedMemory = borrowedPage;
                }
                else
                {
                    compressedPayload = RentPayloadBuffer(header.CompressedSize);
                    await ScanPageReader.ReadExactlyAsync(
                        _file.Source,
                        _cancellationToken,
                        payloadOffset,
                        new ArraySegment<byte>(compressedPayload.Array, 0, compressedPayload.Memory.Length),
                        "The immutable input ended during a page read.",
                        ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal))
                        .ConfigureAwait(false);
                    compressedMemory = compressedPayload.Memory;
                }
                _cancellationToken.ThrowIfCancellationRequested();
                if (!slicedPage && header.Crc is int expected && ScanPageReader.ComputeCrc32(compressedMemory.Span, _cancellationToken) != unchecked((uint)expected))
                    throw new ParquetFormatException(
                        "A page CRC does not match its serialized payload.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                if (TryKeepSnappyPage(header, plan, compressedMemory, compressedPayload) is { } snappy)
                {
                    compressedPayload = null;
                    return new DecodedPagePayload(default, null, null, false, snappy);
                }

                var codec = plan.CompressionCodec;
                ReadOnlyMemory<byte> decodedMemory;
                if (header.PageType == ValidatedPageType.DataV2)
                {
                    if (V2ValueSectionIsUncompressed(header, codec, out _))
                    {
                        if (compressedPayload is null)
                        {
                            decodedMemory = compressedMemory;
                        }
                        else
                        {
                            decodedPayload = compressedPayload;
                            compressedPayload = null;
                            decodedMemory = decodedPayload.Memory;
                        }
                    }
                    else
                    {
                        try
                        {
                            decodedPayload = DecodeCompressedV2Payload(header, codec, compressedMemory.Span);
                        }
                        catch (ParquetFormatException exception) when (exception.RowGroupOrdinal is null)
                        {
                            throw new ParquetFormatException(
                                exception.Message,
                                exception,
                                ParquetErrorLocation.AtPage(exception.ByteOffset ?? _pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                        }
                        decodedMemory = decodedPayload.Memory;
                    }
                }
                else switch (codec)
                    {
                        case ParquetCompressionCodec.Uncompressed:
                            if (header.UncompressedSize != header.CompressedSize)
                                throw new ParquetFormatException(
                                    "An uncompressed page declares different compressed and uncompressed sizes.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                            if (compressedPayload is null)
                            {
                                decodedMemory = compressedMemory;
                            }
                            else
                            {
                                decodedPayload = compressedPayload;
                                compressedPayload = null;
                                decodedMemory = decodedPayload.Memory;
                            }
                            break;
                        case ParquetCompressionCodec.Snappy:
                        case ParquetCompressionCodec.Zstandard:
                            decodedPayload = PooledArrayOwner<byte>.Rent(header.UncompressedSize, _memoryBudget);
                            try
                            {
                                if (codec == ParquetCompressionCodec.Snappy)
                                    SnappyBlockDecoder.Decompress(compressedMemory.Span, decodedPayload.Memory.Span, _cancellationToken);
                                else
                                    PageCompression.DecodeZstandard(
                                        compressedMemory.Span,
                                        decodedPayload.Memory.Span,
                                        _file.Options.MaximumUncompressedPageBytes,
                                        _cancellationToken,
                                        ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                            }
                            catch (ParquetFormatException exception) when (exception.RowGroupOrdinal is null)
                            {
                                throw new ParquetFormatException(
                                    exception.Message,
                                    exception,
                                    ParquetErrorLocation.AtPage(exception.ByteOffset ?? _pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                            }
                            decodedMemory = decodedPayload.Memory;
                            break;
                        default:
                            throw new ParquetUnsupportedFeatureException("The page compression codec is unsupported.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

                    }
                var result = new DecodedPagePayload(decodedMemory, compressedPayload, decodedPayload, slicedPage, null);
                compressedPayload = null;
                decodedPayload = null;
                return result;
            }
            catch (Exception exception)
            {
                decodeFailure = exception;
            }

            try { decodedPayload?.Dispose(); } catch (Exception exception) when (decodeFailure is null) { decodeFailure = exception; } catch (Exception) { }
            try { compressedPayload?.Dispose(); } catch (Exception exception) when (decodeFailure is null) { decodeFailure = exception; } catch (Exception) { }
            if (decodeFailure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(decodeFailure).Throw();
            throw new System.Diagnostics.UnreachableException();

            PooledArrayOwner<byte> RentPayloadBuffer(int length)
            {
                // Use the ordinary header probe as payload storage when it
                // already fits. A bigger buffer inherited from another page
                // or an expanded header probe can go back to the pool.
                var headerProbeLength = ScanPageReader.InitialHeaderReadLength(_chunkEnd - _pageOffset, _file.Options.MaximumPageHeaderBytes);
                return _pagePayloadCache.Rent(length, headerProbeLength);
            }

            SnappyBlockDecoder.Window? TryKeepSnappyPage(
                ValidatedPageHeader page,
                CheckedPagePlan pagePlan,
                ReadOnlyMemory<byte> serialized,
                PooledArrayOwner<byte>? serializedOwner)
            {
                if (_lifetimeOwnership != ScanLifetimeOwnership.Coordinator ||
                    pagePlan.CompressionCodec != ParquetCompressionCodec.Snappy ||
                    PooledArrayOwner<byte>.GetRentalLength(page.UncompressedSize) <= _targetBinaryBatchBytes ||
                    pagePlan.Repetition != ParquetRepetition.Required ||
                    pagePlan.EncodingCode != (int)ParquetEncoding.Plain ||
                    pagePlan.PageType == ValidatedPageType.Dictionary ||
                    (pagePlan.PageType == ValidatedPageType.DataV2 && !page.DataV2.IsCompressed))
                    return null;

                var width = pagePlan.PhysicalType switch
                {
                    ParquetPhysicalType.Int32 or ParquetPhysicalType.Float => sizeof(int),
                    ParquetPhysicalType.Int64 or ParquetPhysicalType.Double => sizeof(long),
                    _ => 0,
                };
                if (width == 0)
                    return null;

                var location = ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal);
                var decodedLength = PlainDecoder.GetPlainByteCount(pagePlan.PhysicalType, pagePlan.ValueCount, location);
                if (decodedLength != page.UncompressedSize)
                    throw new ParquetFormatException("A PLAIN fixed-width page payload length does not match its value count.", location);
                var selectedEnd = checked((int)Math.Min(pagePlan.ValueCount, _plan.StartInGroup + _plan.Count - _rowsSeenInGroup) * width);
                if (serializedOwner is not null && serializedOwner.Array.Length >= PooledArrayOwner<byte>.GetRentalLength(decodedLength))
                    return null;
                try
                {
                    return SnappyBlockDecoder.TryCreateWindow(serialized, serializedOwner, decodedLength, selectedEnd, _memoryBudget, _cancellationToken);
                }
                catch (ParquetFormatException exception)
                {
                    throw new ParquetFormatException(exception.Message, exception, location);
                }
            }
        }

        // Validates the V2 level section and reports whether the value section is
        // stored uncompressed, in which case the serialized payload is reused
        // without copying. Compressed value sections still need output storage.
        private bool V2ValueSectionIsUncompressed(
        ValidatedPageHeader header,
        ParquetCompressionCodec? codec,
        out int levelByteCount)
        {
            _cancellationToken.ThrowIfCancellationRequested();
            if (header.PageType != ValidatedPageType.DataV2)
                throw new InvalidOperationException("A validated V2 page has no V2 header.");
            var v2 = header.DataV2;
            levelByteCount = DefinitionLevelCodec.GetV2LevelByteCount(v2, ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
            if (levelByteCount > header.CompressedSize || levelByteCount > header.UncompressedSize)
                throw new ParquetFormatException("A V2 level section exceeds its page payload.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
            if (!v2.IsCompressed || codec == ParquetCompressionCodec.Uncompressed)
                return true;
            if (PageCompression.IsSupported(codec))
                return false;
            throw new ParquetUnsupportedFeatureException("The V2 value-section compression codec is unsupported.", ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));

        }

        private PooledArrayOwner<byte> DecodeCompressedV2Payload(
        ValidatedPageHeader header,
        ParquetCompressionCodec? codec,
        ReadOnlySpan<byte> serializedPayload)
        {
            _cancellationToken.ThrowIfCancellationRequested();
            if (header.PageType != ValidatedPageType.DataV2)
                throw new InvalidOperationException("A validated V2 page has no V2 header.");
            var levelByteCount = DefinitionLevelCodec.GetV2LevelByteCount(header.DataV2, ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
            PooledArrayOwner<byte>? decoded = PooledArrayOwner<byte>.Rent(header.UncompressedSize, _memoryBudget);
            try
            {
                serializedPayload[..levelByteCount].CopyTo(decoded.Memory.Span);
                if (codec == ParquetCompressionCodec.Snappy)
                    SnappyBlockDecoder.Decompress(serializedPayload[levelByteCount..], decoded.Memory.Span[levelByteCount..], _cancellationToken);
                else
                    PageCompression.DecodeZstandard(
                        serializedPayload[levelByteCount..],
                        decoded.Memory.Span[levelByteCount..],
                        _file.Options.MaximumUncompressedPageBytes,
                        _cancellationToken,
                        ParquetErrorLocation.AtPage(_pageOffset, _plan.RowGroup.Ordinal, _column.Ordinal, _pageOrdinal));
                var result = decoded;
                decoded = null;
                return result;
            }
            catch
            {
                // Best-effort rollback preserves the primary page error.
                try { decoded?.Dispose(); } catch (Exception) { }
                throw;
            }
        }

    }

    private readonly record struct ScanPlan(ParquetColumn Column, ScanRowGroup[] RowGroups);

    // Narrowed cursor inputs: the shared scan services travel as one value together with the per-column plan.
    internal readonly record struct ScanCursorServices(ParquetFile File, int TargetBatchRowCount, long TargetBinaryBatchBytes);
    internal enum ScanLifetimeOwnership { Enumerator, Coordinator }
    internal readonly record struct ScanRowGroup(ParquetRowGroup RowGroup, long StartInGroup, long Count);
}























