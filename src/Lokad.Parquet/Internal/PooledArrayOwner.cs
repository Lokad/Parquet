using System.Numerics;

namespace Lokad.Parquet.Internal;

internal sealed class PooledArrayOwner<T> : IDisposable
{
    private T[]? _array;
    private readonly ParquetScanMemoryBudget _budget;
    private readonly long _retainedBytes;
    private readonly PooledArrayOwnerCache<T>? _cache;

    internal PooledArrayOwner(
        T[] array,
        int length,
        ParquetScanMemoryBudget budget,
        long retainedBytes,
        PooledArrayOwnerCache<T>? cache)
    {
        _array = array;
        _budget = budget;
        _retainedBytes = retainedBytes;
        _cache = cache;
        Memory = array.AsMemory(0, length);
    }

    internal static readonly int ElementByteSize;

    private static readonly bool HasMeasurableLayout;

    static PooledArrayOwner()
    {
        // Safe managed element measurement without Unsafe or Marshal: one short-lived
        // single-element array, computed once per element type. Layouts that
        // Buffer.ByteLength cannot measure are rejected before renting instead of
        // failing after the rent with a leaked array.
        try
        {
            ElementByteSize = Math.Max(Buffer.ByteLength(System.Array.CreateInstance(typeof(T), 1)), 1);
            HasMeasurableLayout = true;
        }
        catch (ArgumentException)
        {
            ElementByteSize = 1;
            HasMeasurableLayout = false;
        }
    }

    public Memory<T> Memory { get; }

    internal T[] Array => _array ?? throw new ObjectDisposedException(nameof(PooledArrayOwner<T>));

    public static PooledArrayOwner<T> Rent(int length, ParquetScanMemoryBudget budget)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        var minimumLength = Math.Max(length, 1);
        var (array, retainedBytes) = AcquireReserved(minimumLength, budget);
        try
        {
            return new PooledArrayOwner<T>(array, length, budget, retainedBytes, null);
        }
        catch
        {
            ReturnAndRelease(array, budget, retainedBytes);
            throw;
        }
    }

    // SharedArrayPool in .NET 10 and 11 uses power-of-two buckets from 16
    // through 2^30 elements. Larger requests are allocated at their exact size.
    internal static int GetRentalLength(int minimumLength) => minimumLength > 1 << 30
        ? minimumLength
        : (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, minimumLength));

    internal static (T[] Array, long RetainedBytes) AcquireReserved(int minimumLength, ParquetScanMemoryBudget budget)
    {
        if (!HasMeasurableLayout)
            throw new InvalidOperationException($"Pooled arrays of {typeof(T)} have no measurable byte layout.");
        var capacity = GetRentalLength(minimumLength);
        var retainedBytes = (long)capacity * ElementByteSize;
        budget.Reserve(retainedBytes);
        try
        {
            var array = ParquetArrayPool.Rent<T>(minimumLength);
            if (array.Length != capacity)
            {
                ParquetArrayPool.Return(array);
                throw new InvalidOperationException("The shared array pool returned an unexpected capacity.");
            }
            return (array, retainedBytes);
        }
        catch
        {
            budget.Release(retainedBytes);
            throw;
        }
    }

    public void Dispose()
    {
        var array = Interlocked.Exchange(ref _array, null);
        if (array is null)
            return;
        if (_cache is not null)
        {
            _cache.Return(array, _retainedBytes);
            return;
        }
        ReturnAndRelease(array, _budget, _retainedBytes);
    }

    internal static void ReturnAndRelease(
        T[] array,
        ParquetScanMemoryBudget budget,
        long retainedBytes)
    {
        // Pool return clears input-derived contents; budget release must still run if instrumentation fails.
        try
        {
            ParquetArrayPool.Return(array);
        }
        finally
        {
            budget.Release(retainedBytes);
        }
    }
}

/// <summary>Releases idle retained storage held by a file-owned array cache.</summary>
internal interface IEvictableArrayCache
{
    /// <summary>Releases the idle retained array, if any, and reports whether one was released.</summary>
    bool EvictIdle();
}

/// <summary>File-owned typed array cache: rents typed pooled buffers with disposal and idle eviction.</summary>
internal interface IColumnValueCache : IEvictableArrayCache, IDisposable
{
    /// <summary>Rents a typed pooled buffer; the requested element type must match the cache.</summary>
    PooledArrayOwner<T> Rent<T>(int length);
}

/// <summary>Rents typed pooled buffers from the file-owned column caches.</summary>
internal interface IColumnValueCacheProvider
{
    /// <summary>Rents a typed pooled buffer from the cache owned by the column.</summary>
    PooledArrayOwner<T> RentColumnValues<T>(ParquetColumn column, int length);
}
internal sealed class PooledArrayOwnerCache<T> : IColumnValueCache
{
    private readonly ParquetScanMemoryBudget _budget;
    private readonly object _lock = new();
    private T[]? _array;
    private long _retainedBytes;
    private bool _disposed;

    public PooledArrayOwnerCache(ParquetScanMemoryBudget budget) => _budget = budget;

    PooledArrayOwner<TRequested> IColumnValueCache.Rent<TRequested>(int length)
    {
        if (typeof(TRequested) != typeof(T))
            throw new InvalidOperationException("A column value cache has an inconsistent physical type.");
        return (PooledArrayOwner<TRequested>)(object)Rent(length);
    }

    public PooledArrayOwner<T> Rent(int length) => Rent(length, allowOversized: false);

    public PooledArrayOwner<T> Rent(int length, bool allowOversized)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        var minimumLength = Math.Max(length, 1);
        T[]? released = null;
        var releasedBytes = 0L;
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var cached = _array;
            // A page payload or column buffer can remain live across batches.
            // Only temporary header probes may reuse a larger bucket.
            if (cached is not null && cached.Length >= minimumLength &&
                (allowOversized || cached.Length <= PooledArrayOwner<T>.GetRentalLength(minimumLength)))
            {
                _array = null;
                var retainedBytes = _retainedBytes;
                _retainedBytes = 0;
                return new PooledArrayOwner<T>(cached, length, _budget, retainedBytes, this);
            }
            if (cached is not null)
            {
                released = cached;
                releasedBytes = _retainedBytes;
                _array = null;
                _retainedBytes = 0;
            }
        }
        if (released is not null)
            PooledArrayOwner<T>.ReturnAndRelease(released, _budget, releasedBytes);

        var (array, bytes) = PooledArrayOwner<T>.AcquireReserved(minimumLength, _budget);
        try
        {
            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                return new PooledArrayOwner<T>(array, length, _budget, bytes, this);
            }
        }
        catch
        {
            PooledArrayOwner<T>.ReturnAndRelease(array, _budget, bytes);
            throw;
        }
    }

    public void Dispose()
    {
        T[]? array;
        long retainedBytes;
        // File disposal may race the final return of a yielded batch, but decoding itself remains sequential.
        lock (_lock)
        {
            if (_disposed)
                return;
            _disposed = true;
            array = _array;
            retainedBytes = _retainedBytes;
            _array = null;
            _retainedBytes = 0;
        }
        if (array is not null)
            PooledArrayOwner<T>.ReturnAndRelease(array, _budget, retainedBytes);
    }

    // Releases the idle retained array, if any, without marking the cache
    // disposed. Arrays checked out to live owners or yielded batches are never
    // touched; only idle retained storage is released.
    public bool EvictIdle()
    {
        T[]? array;
        long retainedBytes;
        lock (_lock)
        {
            array = _array;
            retainedBytes = _retainedBytes;
            _array = null;
            _retainedBytes = 0;
            if (array is null)
                return false;
        }
        PooledArrayOwner<T>.ReturnAndRelease(array, _budget, retainedBytes);
        return true;
    }

    // File-owned caches retain one array outside the shared pool; evicted or
    // disposed arrays return to the shared pool cleared via ReturnAndRelease.
    internal void Return(T[] array, long retainedBytes)
    {
        T[]? released;
        long releasedBytes;
        lock (_lock)
        {
            if (_disposed)
            {
                released = array;
                releasedBytes = retainedBytes;
            }
            else if (_array is null)
            {
                _array = array;
                _retainedBytes = retainedBytes;
                return;
            }
            else if (array.Length <= _array.Length)
            {
                released = array;
                releasedBytes = retainedBytes;
            }
            else
            {
                released = _array;
                releasedBytes = _retainedBytes;
                _array = array;
                _retainedBytes = retainedBytes;
            }
        }
        PooledArrayOwner<T>.ReturnAndRelease(released, _budget, releasedBytes);
    }
}




