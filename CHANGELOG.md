# Changelog

## 0.3.0 (unreleased)

- Read Zstandard-compressed dictionary and data pages on .NET 11 using the
  standard runtime decoder.
- Project nested BYTE_ARRAY leaves with one repeated ancestor as row-aligned
  `ParquetRepeatedBinaryColumnBatch` instances with definition levels and offsets.
- Reduce pooled memory for wide scans by materializing dictionary-encoded binary
  values per batch and retaining only selected rows from flat PLAIN BYTE_ARRAY
  pages. Cap source batch sizes before aligning projected columns.
- Decode projected Snappy PLAIN pages of required INT32, INT64, FLOAT, and
  DOUBLE values across batches when retaining copy history saves pooled memory.
- Reserve rounded buffer capacity before renting, reclaim idle buffers under
  pressure, and attach byte counts and scan locations to pooled-memory errors.
- Check cancellation during scan planning and between Zstandard decode chunks.
  Reject unknown repetition modes in projected schema paths and empty bit-packed
  runs.
- Allow callers to opt in to page headers up to 64 MiB with
  `ParquetReaderOptions.MaximumPageHeaderBytes`.

## 0.2.0 - 2026-11-19

- Add streaming writes for flat, required BOOLEAN, FLOAT, INT64, UTF-8 STRING,
  and DATE columns using PLAIN Data Page V1 and Snappy.
- Ship .NET 10 and .NET 11 assets in the same dependency-free NuGet package.
- Fix row-range slicing for all-valid optional INT32 and required
  FIXED_LEN_BYTE_ARRAY pages, and preserve absent statistics extrema.
- Reject unsupported column chunks before scanning. Tighten metadata and page
  validation, memory-budget enforcement, and error locations.
- Improve cancellation and cleanup during reads so failed or canceled scans
  release their buffers and owned resources.
- Reduce scan allocations and copying by reusing buffers and transferring
  decoded binary data directly into batches.

## 0.1.0 - 2026-09-02

- Initial dependency-free .NET 10 reader with bounded random access from files,
  streams, memory, or custom sources.
- Read flat required and optional columns with Data Page V1/V2, PLAIN or
  dictionary encoding, and uncompressed or Snappy payloads. Support all Parquet
  physical types except INT96 and expose validated logical annotations.
- Expose immutable footer metadata and asynchronous projected scans with
  row-group and row-range selection.
