using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;

namespace BroadcastLocal;

internal readonly struct ReadPublishMutual
{
    // [64: DelayFlag, 63..32: ReaderCount, 31: PublishFlag, 30..0: Index] 
    private const int ReaderCountOffset = sizeof(int) * 8;
    private const long ReaderCountIncrement = 1L << ReaderCountOffset;
    private const long ReaderCountMask = ((long)uint.MaxValue << ReaderCountOffset) & ~DelayFlag;
    private const int PublishFlagOffset = (sizeof(int) * 8) - 1;
    private const long PublishFlag = 1L << PublishFlagOffset;
    private const int DelayFlagOffset = (sizeof(long) * 8) - 1;
    private const long DelayFlag = 1L << DelayFlagOffset;
    private const int IndexOffset = 0;
    private const long IndexMask = (long)uint.MaxValue & ~PublishFlag;
    private readonly long value;

    private readonly bool IsDelay
        => this.value >= ReaderCountMask;
    internal readonly int Index
        => (int)((this.value & IndexMask) >>> IndexOffset);
    internal readonly int ReadCount
        => (int)((this.value & ReaderCountMask) >>> ReaderCountOffset);
    private ReadPublishMutual(long value)
        => this.value = value;

    private static void DelayIfSetFlagOROverflowed(scoped ref readonly ReadPublishMutual location)
    {
        var sw = new SpinWait();
        while (true)
        {
            var tmp = location.VolatileRead();
            if (!tmp.IsDelay)
                return;
            sw.SpinOnce();
        }
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ReadPublishMutual CompareExchange(scoped ref ReadPublishMutual location, ReadPublishMutual value, ReadPublishMutual comparand)
        => new(Interlocked.CompareExchange(ref Unsafe.As<ReadPublishMutual, long>(ref location), value.value, comparand.value));

    internal readonly ReadPublishMutual VolatileRead()
        => new(
            Volatile.Read(
#if NET8_0_OR_GREATER
                in this.value
#else
                ref Unsafe.AsRef(in this.value)
#endif
            )
        );

    internal static bool TryStandbyEnter(scoped ref ReadPublishMutual location, int offset = 0)
    {
        var offsetL = (long)(uint)offset << ReaderCountOffset;
        var comparand = new ReadPublishMutual((location.value & ~(DelayFlag | ReaderCountMask)) | offsetL);
        while (true)
        {
            if (comparand == (comparand = CompareExchange(ref location, new(comparand.value | DelayFlag), comparand)))
                return true;
            else if ((comparand.value & DelayFlag) != default || (comparand.value & ReaderCountMask) != offsetL)
                return false;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void PublishFromStandby(scoped ref ReadPublishMutual location, int index, int afterReadCount = 1)
    {
#if DEBUG
        System.Diagnostics.Debug.Assert((location.value & DelayFlag) == default);
#endif
        Volatile.Write(
            ref Unsafe.As<ReadPublishMutual, long>(ref location),
            ((long)(uint)index << IndexOffset) | ((long)(uint)afterReadCount << ReaderCountOffset) | PublishFlag
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]

    internal static void CancelStandby(scoped ref ReadPublishMutual location, int offset = 0)
    {
#if DEBUG
        System.Diagnostics.Debug.Assert((location.value & DelayFlag) == default);
#endif

        Volatile.Write(
            ref Unsafe.As<ReadPublishMutual, long>(ref location),
            (long)(uint)offset << ReaderCountOffset
        );
    }
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryPublishEnter(scoped ref ReadPublishMutual location, int zeroOffset = 0)
    {
#if DEBUG
        System.Diagnostics.Debug.Assert(zeroOffset >= 0);
#endif
        var offsetL = (long)(uint)zeroOffset << ReaderCountOffset;
        var comparand = new ReadPublishMutual((location.value & IndexMask) | offsetL);
        while (true)
        {
            if (comparand == (comparand = CompareExchange(ref location, new((comparand.value & (IndexMask | ReaderCountMask)) | PublishFlag), comparand)))
                return true;
            else if ((comparand.value & (PublishFlag)) != default || (comparand.value & ReaderCountMask) > offsetL)
                return false;
            DelayIfSetFlagOROverflowed(in location);
            comparand = new ReadPublishMutual(comparand.value & ~DelayFlag);
        }
    }

    internal static bool TryReadEnter(scoped ref ReadPublishMutual location)
    {
        var comparand = new ReadPublishMutual((location.value | PublishFlag));
        while (true)
        {
            if (comparand.IsDelay is false
            && comparand == (comparand = CompareExchange(ref location, new(comparand.value + ReaderCountIncrement), comparand)))
                return true;
            else if ((comparand.value & PublishFlag) != default)
                return false;
            DelayIfSetFlagOROverflowed(in location);
            comparand = new ReadPublishMutual(comparand.value & ~DelayFlag);
        }
    }

    internal static bool TryPublishExit(scoped ref ReadPublishMutual location)
    {
        var comparand = new ReadPublishMutual(location.value | PublishFlag);
        while (true)
            if (comparand == (comparand = CompareExchange(ref location, new(comparand.value & ~PublishFlag), comparand)))
                return true;
            else if ((comparand.value & PublishFlag) == default)
                return false;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="location"></param>
    /// <returns>is last exit</returns>
    internal static bool ReadExit(scoped ref ReadPublishMutual location)
        => (Interlocked.Add(ref Unsafe.As<ReadPublishMutual, long>(ref location), -ReaderCountIncrement) & (ReaderCountMask | PublishFlag)) == default;

    internal static bool TryStealPublishExit(scoped ref ReadPublishMutual location, int exchangerIndex)
    {
        var comparand = new ReadPublishMutual(location.value | PublishFlag);
        while (true)
            if (comparand == (comparand = CompareExchange(ref location, new((long)(uint)exchangerIndex << IndexOffset | (comparand.value & ~(IndexMask | PublishFlag))), comparand)))
                return true;
            else if ((comparand.value & PublishFlag) == default)
                return false;
    }
    public readonly override bool Equals(object obj)
        => obj is ReadPublishMutual self && this == self;
    public readonly override int GetHashCode()
        => this.value.GetHashCode();

    public static bool operator ==(ReadPublishMutual lhs, ReadPublishMutual rhs)
        => lhs.value == rhs.value;
    public static bool operator !=(ReadPublishMutual lhs, ReadPublishMutual rhs)
        => lhs.value != rhs.value;

}
//internal readonly struct ReadPublishMutual
//{
//    private const long PublishFlag = 1L;
//    private const long StandbyFlag = 1L << 1;

//    private const long Handlers = PublishFlag | StandbyFlag;
//    private const int ValueReaderCountOffset = 2;
//    private const int ContainerReaderCountOffset = ValueReaderCountOffset + (sizeof(int) * 8) - 1;
//    private const int Mask = int.MaxValue;
//    private const long ValueReaderCountMask = Mask << ValueReaderCountOffset;
//    private const long ContainerReaderCountMask = Mask << ContainerReaderCountOffset;

//    private const long ValueReaderIncrement = 1L << ValueReaderCountOffset;
//    private const long ContainerReaderIncrement = 1L << ContainerReaderCountOffset;
//    private const long Initial = ValueReaderIncrement | PublishFlag | StandbyFlag;
//    private const long InitialContainerOnly = ContainerReaderIncrement | StandbyFlag;

//    private readonly long value;

//    internal readonly int SumCount
//    {
//        get
//        {
//            var value = this.value;
//            return ((int)(value >>> ValueReaderCountOffset) + (int)(value >>> ContainerReaderCountOffset)) & Mask;
//        }
//    }
//    internal readonly bool IsStandby
//        => this.value == StandbyFlag;
//    internal readonly int ValueReaderCount
//        => (int)(this.value >>> ValueReaderCountOffset) & Mask;
//    internal readonly bool IsZeroValueReaderCount
//        => (this.value & ValueReaderCountMask) == default;
//    internal readonly int ContainerReaderCount
//        => (int)(this.value >>> ContainerReaderCountOffset) & Mask;
//    internal readonly bool IsPublishing
//        => (this.value & PublishFlag) != default;
//    private readonly bool HasHandler
//        => (this.value & Handlers) != default;

//    internal readonly bool IsNobody
//        => this.value == default;
//    private ReadPublishMutual(long value)
//        => this.value = value;
//    [MethodImpl(MethodImplOptions.AggressiveInlining)]
//    private static ReadPublishMutual CompareExchange(scoped ref ReadPublishMutual location, ReadPublishMutual value, ReadPublishMutual comparand)
//        => new(Interlocked.CompareExchange(ref Unsafe.As<ReadPublishMutual, long>(ref location), value.value, comparand.value));

//    internal readonly ReadPublishMutual VolatileRead()
//        => new(Volatile.Read(ref Unsafe.As<ReadPublishMutual, long>(ref Unsafe.AsRef(in this))));

//    [MethodImpl(MethodImplOptions.NoInlining)]
//    private static void Throw()
//        => new InvalidOperationException();

//    internal static void PublishEnter(scoped ref ReadPublishMutual location)
//    {
//        var tmp = location;
//        while((tmp.value & (ValueReaderCountMask | PublishFlag)) == default)
//        {
//            if (tmp == (tmp = CompareExchange(ref location, new(tmp.value | PublishFlag), tmp)))
//                return;
//        }

//#if DEBUG
//        System.Diagnostics.Debug.Fail(nameof(PublishEnter));
//#endif
//        Throw();
//    }

//    internal static void PublishContainer(scoped ref ReadPublishMutual location)
//    {
//#if DEBUG
//        System.Diagnostics.Debug.Assert(CompareExchange(
//            ref location,
//            new(
//                InitialContainerOnly
//            ),
//            default
//        ).value == default);
//#else
//        Volatile.Write(
//            ref Unsafe.As<ReadPublishMutual, long>(ref location), 
//            new ReadPublishMutual(
//                InitialContainerOnly
//            ).value
//        );
//#endif
//    }

//    internal static void Standby(scoped ref ReadPublishMutual location)
//    {
//#if DEBUG
//        System.Diagnostics.Debug.Assert(
//            CompareExchange(ref location, new(StandbyFlag), default)
//            == default
//        );
//#else
//        Volatile.Write(
//            ref Unsafe.As<ReadPublishMutual, long>(ref location),
//            new ReadPublishMutual(
//                StandbyFlag
//            ).value
//        );
//#endif
//    }
//    internal static void CancelStandby(scoped ref ReadPublishMutual location)
//    {
//#if DEBUG
//        System.Diagnostics.Debug.Assert(
//            CompareExchange(ref location, default, new(StandbyFlag))
//            == new ReadPublishMutual(StandbyFlag)
//        );
//#else
//        Volatile.Write(
//            ref Unsafe.As<ReadPublishMutual, long>(ref location),
//            default
//        );
//#endif
//    }
//    internal static bool TryContainerReaderEnter(scoped ref ReadPublishMutual location)
//    {
//        var comparand = new ReadPublishMutual(location.value);
//        while (true)
//        {
//            if (comparand.IsNobody)
//                return false;
//            if (comparand == (comparand = CompareExchange(ref location, new(comparand.value + ContainerReaderIncrement), comparand)))
//                return true;
//        }
//    }

//    internal static bool TryValueReaderEnter(scoped ref ReadPublishMutual location)
//    {
//        var comparand = new ReadPublishMutual(location.value | PublishFlag);
//        while (true)
//        {
//            if (comparand == (comparand = CompareExchange(ref location, new ((comparand.value + ValueReaderIncrement) & ~StandbyFlag), comparand)))
//                return true;
//            else if (comparand.HasHandler)
//                continue;

//            return false;
//        }
//    }

//    internal static ReadPublishMutual ContainerReaderExit(scoped ref ReadPublishMutual location)
//        => new(Interlocked.Add(ref Unsafe.As<ReadPublishMutual, long>(ref location), -ContainerReaderIncrement));
//    internal static ReadPublishMutual ValueReaderExit(scoped ref ReadPublishMutual location)
//        => new(Interlocked.Add(ref Unsafe.As<ReadPublishMutual, long>(ref location), -ValueReaderIncrement));
//    internal static bool TryFastClose(scoped ref ReadPublishMutual location, ReadPublishMutual after = default)
//        => CompareExchange(ref location, after, new(Initial)).value == Initial;
//    internal static bool PublishExit(scoped ref ReadPublishMutual location)
//    {
//        var comparand = new ReadPublishMutual(location.value | PublishFlag);
//        while (true)
//            if (comparand == (comparand = CompareExchange(ref location, new(comparand.value & ~PublishFlag), comparand)))
//                return true;
//            else if (comparand.IsPublishing is false)
//                return false;
//    }
//    internal static bool TryPublishExitAndValueReaderEnter(scoped ref ReadPublishMutual location)
//    {
//        var comparand = new ReadPublishMutual(location.value | PublishFlag);
//        while (true)
//            if (comparand == (comparand = CompareExchange(ref location, new((comparand.value & ~PublishFlag) + ValueReaderIncrement), comparand)))
//                return true;
//            else if (comparand.IsPublishing is false)
//                return false;
//    }
//    internal static ReadPublishMutual MoveValueReaderToContainerReader(scoped ref ReadPublishMutual location)
//    {
//#if DEBUG
//        System.Diagnostics.Debug.Assert(location.VolatileRead().ContainerReaderCount > 0);
//#endif
//        return new(Interlocked.Add(ref Unsafe.As<ReadPublishMutual, long>(ref location), -ContainerReaderIncrement + ValueReaderIncrement));
//    }

//    internal static bool TryMoveContainerReaderToValueReader(scoped ref ReadPublishMutual location)
//    {
//        var comparand = new ReadPublishMutual(location.value | PublishFlag);
//#if DEBUG
//        System.Diagnostics.Debug.Assert(comparand.ValueReaderCount > 0);
//#endif
//        while (true)
//        {
//            if (comparand == (comparand = CompareExchange(
//                ref location,
//                new((comparand.value - ValueReaderIncrement + ContainerReaderIncrement) & ~StandbyFlag), 
//                comparand)))
//                return true;
//            else if (comparand.IsPublishing is false)
//                return false;
//        }
//    }

//    internal static bool TryForcibleValueReaderEnter(ref ReadPublishMutual location)
//    {
//        var comparand = location;
//        while (true)
//        {
//            if (comparand.IsZeroValueReaderCount && comparand.IsPublishing is false)
//                return false;
//            if (comparand == (comparand = CompareExchange(ref location, new((comparand.value + ValueReaderIncrement) & ~StandbyFlag), comparand)))
//                return true;
//        }
//    }
//    public readonly override bool Equals(object obj)
//        => obj is ReadPublishMutual self && this == self;
//    public readonly override int GetHashCode()
//        => this.value.GetHashCode();

//    public static bool operator ==(ReadPublishMutual lhs, ReadPublishMutual rhs)
//        => lhs.value == rhs.value;
//    public static bool operator !=(ReadPublishMutual lhs, ReadPublishMutual rhs)
//        => lhs.value != rhs.value;

//}
