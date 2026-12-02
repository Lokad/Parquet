using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Lokad.Parquet;
using BaselineReader = Parquet.ParquetReader;

internal static partial class Program
{
    private static readonly UTF8Encoding Utf8 = new(false, true);
    private static readonly string[] FlatPaths = ["id", "title", "license", "update_date", "latex"];

    private static async Task<int> Main(string[] args)
    {
        if (args is not [var file, var group, var projection, var implementation, var core] ||
            !int.TryParse(group, out int groupOrdinal) || groupOrdinal < 0 ||
            !int.TryParse(core, out int logicalProcessor) || logicalProcessor is < 0 or >= 63 ||
            implementation is not ("lokad" or "parquet-net") || projection is not ("flat" or "versions" or "all"))
        {
            Console.Error.WriteLine("Usage: ScholarweaveBenchmark FILE ROW_GROUP flat|versions|all lokad|parquet-net LOGICAL_PROCESSOR");
            return 2;
        }
        if (!OperatingSystem.IsWindows() && !OperatingSystem.IsLinux())
        {
            Console.Error.WriteLine("The benchmark worker pins its process on Windows and Linux.");
            return 2;
        }
        await RunPinnedAsync(file, groupOrdinal, projection, implementation, logicalProcessor);
        return 0;
    }

    [SupportedOSPlatform("windows")]
    [SupportedOSPlatform("linux")]
    private static async Task RunPinnedAsync(string file, int group, string projection, string implementation,
        int logicalProcessor)
    {
        using var process = Process.GetCurrentProcess();
        process.ProcessorAffinity = new IntPtr(1L << logicalProcessor);
        if (Environment.ProcessorCount != 1 || process.ProcessorAffinity.ToInt64() != 1L << logicalProcessor)
            throw new InvalidOperationException("Set DOTNET_PROCESSOR_COUNT=1 and select an available logical processor.");

        const int Warmups = 3;
        const int Samples = 5;
        int scansPerSample = projection == "versions" ? 16 : 1;
        var records = new List<Sample>(Samples);
        OutputIdentity? expected = null;
        for (int i = 0; i < Warmups + Samples; i++)
        {
            double wall = 0;
            double cpu = 0;
            long allocated = 0;
            for (int scan = 0; scan < scansPerSample; scan++)
            {
                // Fresh pre-opened readers avoid comparing a retained decoded-column cache
                // with a baseline that performs page decoding on every invocation.
                var (sample, identity) = (projection, implementation) switch
                {
                    ("flat", "lokad") => await ReadLokadAsync(file, group, process),
                    ("flat", _) => await ReadBaselineAsync(file, group, process),
                    (_, "lokad") => await ReadLokadVersionsAsync(file, group, process, includeFlat: projection == "all"),
                    _ => await ReadBaselineVersionsAsync(file, group, process, includeFlat: projection == "all"),
                };
                if (expected is not null && identity != expected)
                    throw new InvalidOperationException("Decoded output changed within a worker.");
                expected ??= identity;
                wall += sample.WallMilliseconds;
                cpu += sample.CpuMilliseconds;
                allocated += sample.ManagedAllocatedBytes;
            }
            var average = new Sample(wall / scansPerSample, cpu / scansPerSample, allocated / scansPerSample);
            if (i >= Warmups)
                records.Add(average);
            Console.Error.WriteLine($"{implementation} {projection} group {group} #{i + 1}: {average.WallMilliseconds:F2} ms");
        }

        process.Refresh();
        Console.WriteLine(JsonSerializer.Serialize(new
        {
            File = Path.GetFileName(file),
            FileBytes = new FileInfo(file).Length,
            RowGroup = group,
            Projection = projection,
            Columns = projection switch
            {
                "flat" => FlatPaths,
                "versions" => VersionPaths,
                _ => [.. FlatPaths, .. VersionPaths],
            },
            Implementation = implementation,
            BaselinePackage = "Parquet.Net 6.1.0",
            Runtime = RuntimeInformation.FrameworkDescription,
            OperatingSystem = RuntimeInformation.OSDescription,
            LogicalProcessor = logicalProcessor,
            Warmups,
            ScansPerSample = scansPerSample,
            Samples = records,
            Output = expected,
            PeakWorkingSetBytes = process.PeakWorkingSet64,
        }, new JsonSerializerOptions { WriteIndented = true }));
    }

    private static async Task<(Sample, OutputIdentity)> ReadLokadAsync(string path, int ordinal, Process process)
    {
        await using var stream = Open(path);
        await using var file = await ParquetFile.OpenAsync(stream);
        var rowGroup = file.Metadata.RowGroups[ordinal];
        var columns = FlatPaths.Select(file.Metadata.Schema.GetColumn).ToArray();
        var options = new ParquetScanOptions(columns, [rowGroup], rowRange: null, targetBatchRowCount: 256);
        var destination = MakeDestination(checked((int)rowGroup.RowCount));

        var start = Measure(process);
        int position = 0;
        await foreach (var batch in file.ScanAsync(options))
        {
            using (batch)
            {
                MaterializeFlat(batch, destination, position);
                position += batch.RowCount;
            }
        }
        var stopped = Measure(process);
        if (position != rowGroup.RowCount)
            throw new InvalidDataException("Lokad did not produce the entire row group.");
        return (Difference(start, stopped), Identify(destination));
    }

    private static async Task<(Sample, OutputIdentity)> ReadBaselineAsync(string path, int ordinal, Process process)
    {
        await using var stream = Open(path);
        await using var file = await BaselineReader.CreateAsync(stream);
        using var group = file.OpenRowGroupReader(ordinal);
        var fields = FlatPaths.Select(name => file.Schema.DataFields.Single(field => field.Name == name)).ToArray();
        var destination = MakeDestination(checked((int)group.RowCount));

        var start = Measure(process);
        for (int column = 0; column < fields.Length; column++)
            await group.ReadAsync(fields[column], destination[column]);
        var stopped = Measure(process);
        return (Difference(start, stopped), Identify(destination));
    }

    private static void MaterializeFlat(ParquetBatch batch, string?[][] destination, int position)
    {
        for (int column = 0; column < destination.Length; column++)
        {
            var binary = (ParquetBinaryColumnBatch)batch.Columns[column];
            var offsets = binary.Offsets.Span;
            var payload = binary.Payload.Span;
            for (int row = 0; row < batch.RowCount; row++)
                destination[column][position + row] = binary.Validity.IsValid(row)
                    ? Utf8.GetString(payload[offsets[row]..offsets[row + 1]])
                    : null;
        }
    }

    private static FileStream Open(string path) => new(path, FileMode.Open, FileAccess.Read, FileShare.Read,
        bufferSize: 1, FileOptions.Asynchronous | FileOptions.RandomAccess);

    private static string?[][] MakeDestination(int rows) =>
        FlatPaths.Select(_ => new string?[rows]).ToArray();

    private static OutputIdentity Identify(string?[][] columns, RepeatedColumn[]? repeated = null)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(4096);
        long utf8Bytes = 0;
        int nulls = 0;
        int firstRepeated = columns.Length - (repeated?.Length ?? 0);
        Span<byte> lengthBytes = stackalloc byte[sizeof(int)];
        try
        {
            for (int i = 0; i < columns.Length; i++)
            {
                if (repeated is not null && i >= firstRepeated)
                {
                    AppendLevels(hash, repeated[i - firstRepeated].RowOffsets, lengthBytes);
                    AppendLevels(hash, repeated[i - firstRepeated].DefinitionLevels, lengthBytes);
                }
                foreach (string? value in columns[i])
                {
                    int count = value is null ? -1 : Utf8.GetByteCount(value);
                    BinaryPrimitives.WriteInt32LittleEndian(lengthBytes, count);
                    hash.AppendData(lengthBytes);
                    if (value is null)
                    {
                        nulls++;
                        continue;
                    }
                    if (buffer.Length < count)
                    {
                        byte[] next = ArrayPool<byte>.Shared.Rent(count);
                        ArrayPool<byte>.Shared.Return(buffer);
                        buffer = next;
                    }
                    hash.AppendData(buffer.AsSpan(0, Utf8.GetBytes(value.AsSpan(), buffer)));
                    utf8Bytes += count;
                }
            }
            int rows = repeated is null ? columns[0].Length : repeated[0].RowOffsets.Count - 1;
            return new OutputIdentity(rows, utf8Bytes, nulls,
                Convert.ToHexStringLower(hash.GetHashAndReset()));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static Measurement Measure(Process process) =>
        new(Stopwatch.GetTimestamp(), process.TotalProcessorTime, GC.GetTotalAllocatedBytes(precise: true));

    private static Sample Difference(Measurement start, Measurement stop) => new(
        Stopwatch.GetElapsedTime(start.Wall, stop.Wall).TotalMilliseconds,
        (stop.Cpu - start.Cpu).TotalMilliseconds, stop.Allocated - start.Allocated);

    private readonly record struct Measurement(long Wall, TimeSpan Cpu, long Allocated);
    private sealed record Sample(double WallMilliseconds, double CpuMilliseconds, long ManagedAllocatedBytes);
    private sealed record OutputIdentity(int Rows, long Utf8ValueBytes, int NullValues, string Sha256);
}
