package figures

// All draws every picture.
func All() []*Fig {
	return []*Fig{
		l3AsyncOrder(), l3CommitCrash(), l3CommitGap(), l3Race(), l3Rebalance(), l3DeadMember(), l3MovedKey(), l3TwoClocks(),
	}
}
