using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using Lokad.Parquet;
using Parquet.Data;
using BaselineReader = Parquet.ParquetReader;

internal static partial class Program
{
    private static readonly string[] VersionPaths = ["versions/list/item/version", "versions/list/item/created"];

    private static async Task<(Sample, OutputIdentity)> ReadLokadVersionsAsync(string path, int ordinal, Process process,
        bool includeFlat)
    {
        await using var stream = Open(path);
        await using var file = await ParquetFile.OpenAsync(stream);
        var rowGroup = file.Metadata.RowGroups[ordinal];
        var nested = VersionPaths.Select(name =>
            file.Metadata.Schema.Columns.Single(field => string.Join('/', field.Path) == name)).ToArray();
        ParquetColumn[] fields = includeFlat ? [.. FlatPaths.Select(file.Metadata.Schema.GetColumn), .. nested] : nested;
        var options = new ParquetScanOptions(fields, [rowGroup], rowRange: null, targetBatchRowCount: 256);
        var output = VersionPaths.Select(_ => new RepeatedColumn(checked((int)rowGroup.RowCount))).ToArray();
        string?[][] flat = includeFlat ? MakeDestination(checked((int)rowGroup.RowCount)) : [];

        var start = Measure(process);
        int position = 0;
        await foreach (var batch in file.ScanAsync(options))
        {
            using (batch)
            {
                MaterializeFlat(batch, flat, position);
                for (int column = 0; column < nested.Length; column++)
                {
                    var binary = (ParquetRepeatedBinaryColumnBatch)batch.Columns[flat.Length + column];
                    var definitions = binary.DefinitionLevels.Span;
                    var offsets = binary.ValueOffsets.Span;
                    var payload = binary.Payload.Span;
                    var target = output[column];
                    int precedingEntries = target.DefinitionLevels.Count;
                    foreach (int rowOffset in binary.RowOffsets.Span[..^1])
                        target.RowOffsets.Add(precedingEntries + rowOffset);
                    for (int i = 0; i < definitions.Length; i++)
                    {
                        target.DefinitionLevels.Add(definitions[i]);
                        target.Values.Add(definitions[i] == nested[column].SchemaElement.MaximumDefinitionLevel
                            ? Utf8.GetString(payload[offsets[i]..offsets[i + 1]])
                            : null);
                    }
                }
                position += batch.RowCount;
            }
        }
        foreach (var target in output)
            target.RowOffsets.Add(target.DefinitionLevels.Count);
        var stopped = Measure(process);
        return (Difference(start, stopped), IdentifyVersions(output, rowGroup.RowCount, flat));
    }

    private static async Task<(Sample, OutputIdentity)> ReadBaselineVersionsAsync(string path, int ordinal, Process process,
        bool includeFlat)
    {
        await using var stream = Open(path);
        await using var file = await BaselineReader.CreateAsync(stream);
        using var group = file.OpenRowGroupReader(ordinal);
        var fields = VersionPaths.Select(name =>
            file.Schema.DataFields.Single(field => field.Path.ToString() == name)).ToArray();
        var output = VersionPaths.Select(_ => new RepeatedColumn(checked((int)group.RowCount))).ToArray();
        string?[][] flat = includeFlat ? MakeDestination(checked((int)group.RowCount)) : [];
        var flatFields = FlatPaths.Take(flat.Length).Select(name => file.Schema.DataFields.Single(field => field.Name == name)).ToArray();

        var start = Measure(process);
        for (int column = 0; column < flatFields.Length; column++)
            await group.ReadAsync(flatFields[column], flat[column]);
        for (int column = 0; column < fields.Length; column++)
        {
            var field = fields[column];
            using var raw = await group.ReadRawColumnDataBaseAsync(field);
            var definitions = raw.DefinitionLevels;
            var repetitions = raw.RepetitionLevels;
            var values = ((RawColumnData<ReadOnlyMemory<char>>)raw).Values;
            var target = output[column];
            int nextValue = 0;
            for (int i = 0; i < definitions.Length; i++)
            {
                if (repetitions[i] == 0)
                    target.RowOffsets.Add(i);
                else if (repetitions[i] != 1)
                    throw new InvalidDataException("The selected projection contains a second repeated ancestor.");
                target.DefinitionLevels.Add(definitions[i]);
                target.Values.Add(definitions[i] == field.MaxDefinitionLevel ? new string(values[nextValue++].Span) : null);
            }
            target.RowOffsets.Add(definitions.Length);
            if (nextValue != values.Length)
                throw new InvalidDataException("The baseline definition levels do not match its values.");
        }
        var stopped = Measure(process);
        return (Difference(start, stopped), IdentifyVersions(output, group.RowCount, flat));
    }

    private static OutputIdentity IdentifyVersions(RepeatedColumn[] columns, long rows, string?[][] flat)
    {
        if (columns.Any(column => column.RowOffsets.Count != rows + 1))
            throw new InvalidDataException("The repeated columns did not produce the entire row group.");
        return Identify([.. flat, .. columns.Select(column => column.Values.ToArray())], columns);
    }

    private static void AppendLevels(IncrementalHash hash, List<int> levels, Span<byte> encoded)
    {
        BinaryPrimitives.WriteInt32LittleEndian(encoded, levels.Count);
        hash.AppendData(encoded);
        foreach (int level in levels)
        {
            BinaryPrimitives.WriteInt32LittleEndian(encoded, level);
            hash.AppendData(encoded);
        }
    }

    private sealed class RepeatedColumn(int rows)
    {
        internal List<int> RowOffsets { get; } = new(rows + 1);
        internal List<int> DefinitionLevels { get; } = new(rows);
        internal List<string?> Values { get; } = new(rows);
    }
}
