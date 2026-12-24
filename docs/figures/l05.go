package figures

func l5CrashWindow() *Fig {
	return New("l5-crash-window", "A crash between writing the output and committing the offset repeats the output; in one transaction neither happens without the other",
		"# Two steps", "a=processor A", "o=game.purchases", "k=input offset", "b=processor B|next owner",
		"# One transaction", "a2=processor A", "o2=game.purchases", "k2=input offset", "b2=processor B|next owner").
		Step(1, "a", 3, Blue, ">writes p1").Arrow("a", 3, "o", 8, Blue).Note("o", 12, "_p1").
		Crash("a", 28, ">crash before the offset commit").Step(2, "k", 28, Gray, "_<still before p1").
		Arrow("k", 30, "b", 46, Orange).Step(3, "b", 48, Orange, "_reads p1 again").
		Arrow("b", 50, "o", 66, Red).Step(4, "o", 68, Red, ">p1 is there twice").
		Step(5, "a2", 3, Blue, ">writes p1 in a transaction").Arrow("a2", 3, "o2", 8, Blue).Note("o2", 13, "_p1, open").
		Crash("a2", 40, ">crash").Step(6, "o2", 44, Gray, ">p1 aborted: does not count").
		Step(7, "b2", 56, Orange, "_reads p1 again").Arrow("b2", 58, "o2", 78, Green).Arrow("b2", 58, "k2", 76, Green).
		Step(8, "o2", 82, Green, "_>p1 once").Note("k2", 80, "_>after p1")
}

func l5ReadCommitted() *Fig {
	return New("l5-read-committed", "read_uncommitted returns every record; read_committed skips aborted ones and stops at the first open transaction",
		"l=output topic", "u=reader|read_uncommitted", "c=reader|read_committed").
		Log("l", 0, Cell{"p1", Green}, Cell{"p2", Green}, Cell{"commit", Gray}, Cell{"p3", Red}, Cell{"abort", Gray}, Cell{"p3", Green}, Cell{"commit", Gray}, Cell{"p4", Blue}, Cell{"p5", Blue}).
		Note("l", 5.5, "done").Note("l", 24.5, "aborted").Note("l", 40, "tried again").Note("l", 63, "still open").
		Step(1, "u", 2.7, Blue, "").Bar("u", 5, 48, Red, "reads p3 twice").Bar("u", 49, 69, Red, "p4, p5 early").
		Step(2, "u", 73, Red, ">counts all of it").
		Step(3, "c", 2.7, Green, "").Bar("c", 5, 19, Green, "p1, p2").Bar("c", 34, 54, Green, "p3, once").
		Step(4, "c", 58, Green, "_>stops at the open transaction")
}

func l5Zombie() *Fig {
	return New("l5-zombie", "Instance A freezes in a transaction, its partitions go to B, and A's late commit is rejected because its generation is old",
		"a=instance A", "g=group|coordinator", "b=instance B", "o=output topic").
		Step(1, "a", 3, Blue, ">writes purchase p1, open").Arrow("a", 3, "o", 9, Blue).Note("o", 11, "_p1 of A, open").
		Bar("a", 28, 74, Gray, "frozen").
		Step(2, "g", 42, Gray, ">A is out, generation 6").Arrow("g", 44, "b", 48, Orange).
		Step(3, "b", 50, Orange, "").Note("b", 54, ">takes over, reads p1").Arrow("b", 52, "o", 58, Orange).Step(4, "o", 60, Orange, "_>p1 of B, committed").
		Step(5, "a", 78, Red, ">wakes up, commits").Arrow("a", 80, "g", 84, Red).
		Step(6, "g", 86, Red, "_generation 5: no")
}

func l5OpenTransaction() *Fig {
	return New("l5-open-transaction", "A crashed instance leaves its transaction open, which blocks the next owner and the readers until it ends",
		"a=instance A", "t=its transaction|on the broker", "b=instance B|next owner", "r=reader|read_committed").
		Step(1, "a", 3, Blue, ">begins").Crash("a", 16, ">crash").Arrow("a", 3, "t", 5, Blue).
		Bar("t", 5, 66, Red, "open: nobody ends it").
		Bar("b", 30, 68, Gray, "waits for the offsets").Step(3, "b", 26, Red, "").
		Bar("r", 20, 68, Gray, "stops at the open transaction").Step(2, "r", 16, Red, "").
		Step(4, "a", 60, Green, "same ID starts again").Arrow("a", 62, "t", 68, Green).
		Step(5, "t", 70, Green, "_>aborted").Bar("b", 72, 100, Orange, "goes on").Bar("r", 72, 100, Green, "goes on")
}
