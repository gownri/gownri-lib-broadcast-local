#define EXCESSIVE_TAG_SAFE
using BroadcastLocal.Attributes;
using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using BroadcastLocal;
namespace Gownri;

public sealed partial class BroadcastLocal<T>
{
    public readonly struct Standby
    {
        private readonly BroadcastLocal<T> local;
        public readonly ref T ValueField
            => ref local.value;

        
    }

    public readonly struct Reader
    {
        private readonly BroadcastLocal<T> local;
        
    }

    public readonly struct Closer
    {
        private readonly BroadcastLocal<T> local;
    }
}
[StructLayout(LayoutKind.Sequential)]
public sealed partial class BroadcastLocal<T>
{
#if DEBUG

    private static int idCount = 0;
    private int ID { get; } = Interlocked.Increment(ref idCount);
#endif

    
    //#region ManagedByPoolSegment
    //private PoolSegment pool = null!;
    //private int freeNode;
    //private int fromIndex;

    //private BroadcastLocal<T>? exchangerSlot;

    //#endregion
    //#region padding1
    //private long padding0;
    //private (long, long, long, long) padding1;
    //#endregion
    private readonly BroadcastLocalManager<T> manager;
    private ReadPublishMutual syncState;// 8
    private ReaderOwnerAwaitTool? awaitTool;
    //private BroadcastLocal<T>? nextContinuation;
    //private Action SelfInvokeDisposerAction { get; }

    //#region padding2
    //private long padding2;
    //private (long, long, long, long) padding3;
    //#endregion
    //private SyncFieldModification<T>? disposer;
    //private (BroadcastLocal<T>? closer, SyncFieldModification<T>? beforeModify, SyncFieldModification<T>? afterModify) closerModification;
    //private ContinuationContext[] continuationContexts = [];
    //private Continuations continuations = new();
    //private int continuationContextCount = 0;// 4
    //private long version;// 4
    private readonly int index;
    private int version;
    private T value = default!;

    internal ref readonly T Value
        => ref this.value;

    internal BroadcastLocal(BroadcastLocalManager<T> manager, int index)
    {
        this.manager = manager;
        this.index = index;
    }
    internal bool TryStandbyEnter(int offset = 0)
    {
        return ReadPublishMutual.TryStandbyEnter(ref this.syncState, offset);
    }
    [PhaseFlow(
        PhaseFlowKind.None,
        Transfer = PhaseFlowKind.Reader,
        WhenReturnFailure = PhaseFlowKind.None)]
    internal bool TryPublish(scoped in T value, int offset = 0)
    {
        if (ReadPublishMutual.TryStandbyEnter(ref this.syncState, offset))
        {
            this.value = value;
            ReadPublishMutual.PublishFromStandby(ref this.syncState, this.index, offset + 1);
            return true;
        }
        return false;
    }
    [PhaseFlow(
        PhaseFlowKind.None,
        Transfer = PhaseFlowKind.Reader,
        WhenReturnFailure = PhaseFlowKind.None)]
    internal BroadcastLocal<T>? TryReadEnter()
    {
        if (ReadPublishMutual.TryReadEnter(ref this.syncState))
            return this;
        var exIndex = this.syncState.VolatileRead().Index;
        if (exIndex == this.index)
            return null;

        var alt = this.manager[exIndex];
        return alt is not null
            ? alt.TryReadEnter()
            : null;
    }
    [PhaseFlow(
        PhaseFlowKind.Reader, 
        Transfer = PhaseFlowKind.Disposed)]
    internal void ReadExit()
    {
        if (ReadPublishMutual.ReadExit(ref this.syncState) is false)
            return;

        var exIndex = this.syncState.VolatileRead().Index;
        var myIndex = this.index;
        if (exIndex == myIndex)
            return;

        var m = this.manager;
        m.Free(myIndex);
        var ex = m[exIndex];
        ex?.ReadExit();
    }

    [PhaseFlow(PhaseFlowKind.Reader)]
    [return: PhaseFlow(
        PhaseFlowKind.None,
        Transfer = PhaseFlowKind.Reader,
        WhenReturnFailure = PhaseFlowKind.None)]
    internal BroadcastLocal<T>? TryExchange(scoped in T value)
    {
        var m = this.manager;
        var ex = m.AllocateStandby();
        var exIndex = ex.index;
        ex.value = value;
        if (ReadPublishMutual.TryStealPublishExit(ref this.syncState, exIndex))
        {
            ReadPublishMutual.PublishFromStandby(ref ex.syncState, ex.index);
            return ex;
        }
        ReadPublishMutual.CancelStandby(ref ex.syncState);
        m.Free(exIndex);
        return null;
    }

    [PhaseFlow(
        PhaseFlowKind.Reader, 
        Transfer = PhaseFlowKind.Relay,
        WhenReturnFailure = PhaseFlowKind.Relay)]
    internal bool TryExchange(BroadcastLocal<T> value)
    {
        if (object.ReferenceEquals(value.manager, this.manager) is false)
#if DEBUG
            throw new InvalidOperationException();
#else
            return false;
#endif
        var exIndex = this.syncState.Index;
        return ReadPublishMutual.TryStealPublishExit(ref this.syncState, exIndex);
    }
  
    public override string ToString()
        =>
#if DEBUG
        $"id: {this.ID,5}, " +
#endif
        $"readerCount: {this.syncState.ReadCount,3}, value: {this.value}"
#if DEBUG
        + $", manager: {this.manager}";
#endif
   
}