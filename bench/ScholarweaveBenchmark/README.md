# ScholarWeave projected reads on one logical processor

Lokad.Parquet delivered the same materialized values as Parquet.Net 6.1.0 in both projections on both tested row groups. The flat scan took **60%** of baseline time on group 21 and **67%** on the larger group 20. These are native Windows measurements on the actual shard and scoped to these projections.

| Projection | Row group (rows) | Median wall time, Lokad / Parquet.Net | Lokad time as % of baseline | Median managed MB per scan, Lokad / Parquet.Net | Worker peak working set MB, Lokad / Parquet.Net |
|---|---:|---:|---:|---:|---:|
| Flat | 21 (152) | 34.00 / 56.73 ms | 59.9% | 53.92 / 170.35 | 340.7 / 954.7 |
| Flat | 20 (2,000) | 681.47 / 1,010.45 ms | 67.4% | 922.13 / 2,805.62 | 4,101.9 / 12,569.3 |
| Versions | 21 (152) | 0.34 / 0.40 ms | 84.1% | 0.040 / 0.578 | 184.8 / 157.9 |
| Versions | 20 (2,000) | 0.61 / 4.41 ms | 13.9% | 0.368 / 1.099 | 119.7 / 234.0 |

Flat wall samples ranged from 32.30–37.77 ms and 46.01–61.64 ms on group 21, and 598.86–704.29 ms and 879.94–1,048.49 ms on group 20, respectively. On group 20, a second Versions run reversing reader order gave 0.57 / 4.12 ms. Those sub-millisecond to millisecond results are sensitive to host scheduling. Peak working set is the lifetime maximum of the isolated worker, including runtime, warmup, buffers and validation. Managed allocations are measured within the timed scan.

### Input and exact output parity

The fixture is ScholarWeave's `arxiv_part_0049.parquet`, 2,733,699,408 bytes, SHA-256 `624d157e182a42f92472752a3c5e35c6beff4e6a8d49a4eae54a12b7946bfbf3`. Row groups are zero-based. The five flat fields are `id`, `title`, `license`, `update_date`, and `latex`. The two repeated leaves are `versions/list/item/version` and `versions/list/item/created`. All selected column chunks use Zstandard.

| Projection | Group | UTF-8 value bytes | Null entries | Matched SHA-256 |
|---|---:|---:|---:|---|
| Flat | 21 | 26,919,286 | 5 | `312b43aca40f75c604ba7a8f9e8bd102b1b73784447c67336f1a9c823398e7c1` |
| Flat | 20 | 461,012,886 | 76 | `0912fae59057391b768dd673bade76a4c39e21ae79c225bdb0ee7ea1c601a201` |
| Versions | 21 | 5,332 | 0 | `d7b19f5033ea431d20694418310ce3a5d0c857791c3c04a5e1b50424aabc8034` |
| Versions | 20 | 68,851 | 0 | `626fe4fa9463c5d0cfed94bd05839b27da5f700d6270dd8e9d8acb9a946a6481` |

An independent PyArrow replay reproduced all four hashes. The Windows measurements exercised the two projections separately.

### Reproduce

Run from the repository root with .NET 11 on Windows. The launcher writes individual samples and exact output identities under `artifacts/scholarweave-benchmark`.

```powershell
./bench/ScholarweaveBenchmark/run.ps1 -File 'D:/path/to/arxiv_part_0049.parquet' -LogicalProcessor 6
```

The benchmark used an Intel Core i7-14700KF with the worker bound to logical processor 6 and `DOTNET_PROCESSOR_COUNT=1`. Implementations run sequentially in separate processes. Each warms three samples and measures five. A Flat sample measures one scan. A Versions sample averages 16 scans. Each scan uses a fresh pre-opened reader over a local file stream, so process initialization, footer parsing and any cached decoded columns are outside the timed region. The operating system's file cache is warm.

Both readers materialize nullable .NET strings. Lokad converts UTF-8 views to strings, and Parquet.Net supplies strings or UTF-16 values for materialization. Versions also materializes row boundaries and wire definition levels on both sides. The worker hashes the completed output outside the timed region. Each value contributes a little-endian 32-bit UTF-8 length with `-1` for null followed by its UTF-8 bytes. Versions prefixes each column with length-framed row offsets and definition levels. The launcher compares output identities across readers and records the fixture checksum.

### Native Linux filesystem run

The same shard and output hashes were verified on Ubuntu 24.04.3 under WSL2. The checkout, build, input and benchmark outputs were on ext4. The real-shard workers used .NET 11.0.0, one guest logical processor (6) and reader revision `eaf759a`. Run the same launcher from a native Linux checkout with `taskset` available.

| Projection | Row group | Median wall time, Lokad / Parquet.Net | Lokad time as % of baseline | Median managed MB per scan, Lokad / Parquet.Net | Worker peak working set MB, Lokad / Parquet.Net |
|---|---:|---:|---:|---:|---:|
| Flat | 21 | 57.92 / 97.52 ms | 59.4% | 53.91 / 170.35 | 476.9 / 656.2 |
| Flat | 20 | 1,482.09 / 1,857.51 ms | 79.8% | 922.11 / 2,805.62 | 4,510.1 / 8,607.8 |
| Versions | 21 | 0.44 / 0.52 ms | 85.7% | 0.037 / 0.578 | 272.4 / 213.5 |
| Versions | 20 | 3.53 / 2.03 ms | 173.7% | 0.366 / 1.098 | 239.8 / 273.4 |

Flat group 20 had wider wall-time variation under WSL (866–2,302 ms for Lokad and 822–2,607 ms for Parquet.Net). Reversing the Versions group 20 reader order gave 0.83 / 1.51 ms, so the isolated nested result changed direction. The initial 1.50 ms gap was about 0.10% of the Lokad flat median.

The combined seven-field group 20 scan took **887.58 / 1,218.31 ms** (72.9% of baseline), allocating **922.49 / 2,806.72 MB** per scan, with worker peaks of **3,992.5 / 8,755.6 MB**. It matched across the same 2,000 rows, 461,081,737 UTF-8 bytes, 76 null entries, and all repeated row boundaries and level values. Both readers and PyArrow produced SHA-256 `be7abf65f0e20abda7ea3d78f247b5821625ec46e51faf87670ded74bb9ed145`. To replay the combined case directly, pass `all` as the worker's projection.

The prescribed `bench.ps1 -Suite Paired -PairedCase RequiredStringDictionarySnappy -EnforceParity` check passed on the same logical processor with .NET 10.0.15. It reported a paired time ratio of 0.6218 and one-sided upper 95% bound of 0.6270, with 400 pairs and 35 operations per block. That run exercises the shared reader's existing dictionary/Snappy path. The real-shard results cover the two specified groups and the measured projections in the WSL2 guest. The separately added opt-in page-header size cap came after this measured library revision.
