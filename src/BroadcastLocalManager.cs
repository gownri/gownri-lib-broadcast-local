#define EXCESSIVE_TAG_SAFE
using BroadcastLocal.Attributes;
using System;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Threading;
using BroadcastLocal;
using BroadcastLocal.InternalModules;
namespace Gownri;

internal class BroadcastLocalManager<T>
{
    
    private readonly CompactIdAllocator ids;
    private BroadcastLocal<T>[] pool;

    public BroadcastLocal<T>? this[int index]
    {
        get
        {
            var pool = this.pool;
            if ((uint)index < (uint)pool.Length)
                return pool[index];
            return null;
        }
    }
    public BroadcastLocalManager(int initialPoolSize) 
    {
        this.ids = new(initialPoolSize);
        var pool = new BroadcastLocal<T>[initialPoolSize];
        for(var i = 0; i < initialPoolSize; i++)
            pool[i] = new BroadcastLocal<T>(this, i);
        this.pool = pool;
    }


    private BroadcastLocal<T> Allocate(int idx)
    {
        while (true)
        {
            var pool = this.pool;
            if ((uint)idx < (uint)pool.Length)
                return pool[idx];

        }

    }
    internal void Free(int index)
    {
        this.ids.Return(index);
    }
    [return: PhaseFlow(PhaseFlowKind.None, Transfer = PhaseFlowKind.Standby)]
    public BroadcastLocal<T> Allocate(scoped in T value)
    {
        var ids = this.ids;
        var idx = ids.Rent();
        var pool = this.pool;
        while (true)
        {
            var allocated = (uint)idx < (uint)pool.Length
                ? pool[idx]
                : Slow(idx);
            if (allocated.TryPublish(value))
                return allocated;
            var next = ids.Rent();
            ids.Return(idx);
            idx = next;
        }

        BroadcastLocal<T> Slow(int idx)
        {
            var pool = this.pool;
            while (true)
            {
                if ((uint)idx < (uint)pool.Length)
                    return pool[idx];

                var newPool = new BroadcastLocal<T>[Math.Max(1, pool.Length * 2)];
                Array.Copy(pool, newPool, pool.Length);
                for(var i = pool.Length; (uint)i < (uint)newPool.Length; i++)
                    newPool[i] = new BroadcastLocal<T>(this, i);

                Interlocked.CompareExchange(ref this.pool, newPool, pool);
                pool = Volatile.Read(ref this.pool);
            }
        }

    }
    internal BroadcastLocal<T> AllocateStandby()
    {
        var ids = this.ids;
        var idx = ids.Rent();
        var pool = this.pool;
        while (true)
        {
            var allocated = (uint)idx < (uint)pool.Length
                ? pool[idx]
                : Slow(idx);
            if (allocated.TryStandbyEnter(offset: 0))
                return allocated;
            var next = ids.Rent();
            ids.Return(idx);
            idx = next;
        }

        BroadcastLocal<T> Slow(int idx)
        {
            var pool = this.pool;
            while (true)
            {
                if ((uint)idx < (uint)pool.Length)
                    return pool[idx];

                var newPool = new BroadcastLocal<T>[Math.Max(1, pool.Length * 2)];
                Array.Copy(pool, newPool, pool.Length);
                for (var i = pool.Length; (uint)i < (uint)newPool.Length; i++)
                    newPool[i] = new BroadcastLocal<T>(this, i);

                Interlocked.CompareExchange(ref this.pool, newPool, pool);
                pool = Volatile.Read(ref this.pool);
            }
        }
    }
}
