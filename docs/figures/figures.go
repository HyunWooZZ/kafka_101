package figures

// All draws every picture, in the guides' order.
func All() []*Fig {
	return []*Fig{
		l1KeyPartition(),
		l2Send(), l2Acks(), l2Retry(), l2HotKey(),
		l3AsyncOrder(), l3CommitCrash(), l3CommitGap(), l3Race(), l3Rebalance(), l3DeadMember(), l3MovedKey(), l3TwoClocks(),
		l4HighWatermark(), l4MinISR(), l4Unclean(), l4Reassign(), l4Zones(),
		l5CrashWindow(), l5ReadCommitted(), l5Zombie(), l5OpenTransaction(),
		l6Resolution(), l6NewID(),
		l7TwoReaders(), l7NewContract(),
		l8Poison(), l8WhereNext(), l8Park(), l8Share(),
		l9Swap(), l9SinkOffsets(), l9HiddenPartition(),
		l10Rewrite(), l10TwoWriters(), l10Expire(),
		l11Slot(), l11Snapshot(), l11Envelope(), l11Outbox(), l11WherePII(),
		l12Clocks(), l12Watermark(), l12Updating(),
		l13Barrier(), l13Restore(), l13SinkCommit(), l13Upsert(),
		l14Windows(),
		l15LagTime(), l15Delay(), l15Stale(),
		l16ACL(), l16Quota(),
		l17Move(), l17Approval(),
		l18TwoRetentions(), l18ReadOld(),
		l19Connectors(), l19Names(), l19Offsets(),
	}
}
