package figures

// All draws every picture, in the guides' order.
func All() []*Fig {
	return []*Fig{
		l2Send(), l2Acks(), l2Retry(),
		l3AsyncOrder(), l3CommitCrash(), l3CommitGap(), l3Race(), l3Rebalance(), l3DeadMember(), l3MovedKey(), l3TwoClocks(),
		l4HighWatermark(), l4Unclean(), l4Reassign(),
		l5CrashWindow(), l5ReadCommitted(), l5Zombie(), l5OpenTransaction(),
		l6NewID(),
		l7TwoReaders(),
		l8Poison(), l8Park(), l8Share(),
		l9Swap(), l9SinkOffsets(),
		l10TwoWriters(),
		l11Slot(), l11Snapshot(), l11Outbox(),
		l12Watermark(),
		l13Barrier(), l13Restore(), l13SinkCommit(),
		l14Windows(),
		l15Delay(), l15Stale(),
		l17Move(),
		l18TwoRetentions(),
		l19Offsets(),
	}
}
