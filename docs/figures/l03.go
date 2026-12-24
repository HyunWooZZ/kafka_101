package figures

func l3AsyncOrder() *Fig {
	return New("l3-async-order", "Two events of one player are read in order, finish in the other order, and leave the wrong status",
		"poll=poll loop", "w1=worker 1", "w2=worker 2", "db=database").
		Log("poll", 0, Cell{"p42 login", Blue}, Cell{"p42 logout", Orange}).
		Step(1, "poll", 32, Gray, ">hands out login, then logout").
		Arrow("poll", 32, "w1", 36, Blue).Arrow("poll", 32, "w2", 38, Orange).
		Bar("w1", 36, 80, Blue, "login (slow)").
		Bar("w2", 38, 56, Orange, "logout").
		Arrow("w2", 56, "db", 60, Orange).Arrow("w1", 80, "db", 85, Blue).
		Step(2, "db", 61, Orange, "_offline").
		Step(3, "db", 86, Red, "_lobby: wrong")
}

func l3CommitCrash() *Fig {
	return New("l3-commit-crash", "The same crash loses records or repeats them, depending on whether the offset was committed before or after the work",
		"# Commit before the work: records are lost", "a1=consumer A", "k1=committed|offset", "b1=consumer B|next owner",
		"# Commit after the work: records are read again", "a2=consumer A", "k2=committed|offset", "b2=consumer B|next owner").
		Bar("a1", 0, 14, Blue, "poll 0-4").Step(1, "k1", 20, Blue, "_5").Arrow("a1", 14, "k1", 19, Blue).
		Bar("a1", 22, 44, Green, "0, 1, 2 done").Crash("a1", 48, ">crash: 3 and 4 not done").
		Step(2, "b1", 66, Orange, "_reads from 5").Arrow("k1", 22, "b1", 64, Orange).
		Bar("b1", 69, 92, Orange, "5, 6, 7 ...").Step(3, "b1", 96, Red, "<3 and 4: never done").
		Bar("a2", 0, 14, Blue, "poll 0-4").Bar("a2", 16, 44, Green, "0 to 4 done").Crash("a2", 48, ">crash before the commit").
		Step(4, "k2", 48, Gray, "_<still 0").
		Step(5, "b2", 66, Orange, "_reads from 0").Arrow("k2", 50, "b2", 64, Orange).
		Bar("b2", 69, 92, Orange, "0, 1, 2 ...").Step(6, "b2", 96, Red, "<0 to 4: done twice")
}

func l3CommitGap() *Fig {
	return New("l3-commit-gap", "Two workers finish records out of order, the newest offset is committed, and an unfinished record is lost in a crash",
		"w1=worker 1", "w2=worker 2", "k=committed|offset", "b=consumer B|next owner").
		Bar("w1", 0, 9, Green, "0").Bar("w1", 11, 54, Blue, "1 (slow, still working)").
		Bar("w2", 0, 9, Green, "2").Bar("w2", 11, 20, Green, "3").Bar("w2", 22, 31, Green, "4").
		Step(1, "w2", 36, Green, "2, 3, 4 done").
		Arrow("w2", 39, "k", 43, Red).Step(2, "k", 44, Red, "_5").
		Crash("w1", 58, ">crash").Crash("w2", 58, "").
		Arrow("k", 46, "b", 68, Orange).Step(3, "b", 70, Orange, "_reads from 5").
		Bar("b", 73, 92, Orange, "5, 6 ...").Step(4, "b", 96, Red, "<1: never done")
}

func l3Race() *Fig {
	return New("l3-race", "Two workers check whether an event was counted, both hear no, and both count it",
		"# Two workers get the same event at the same time", "w1=worker 1", "db=database", "w2=worker 2",
		"# One worker crashes between the two writes", "w3=worker 1", "db2=database", "w4=worker 2|later").
		Step(1, "w1", 6, Blue, ">counted e7 yet?").Arrow("w1", 6, "db", 10, Blue).Arrow("db", 12, "w1", 24, Blue).Note("w1", 27, "_no").
		Step(2, "w2", 26, Orange, "_>counted e7 yet?").Arrow("w2", 26, "db", 30, Orange).Arrow("db", 32, "w2", 47, Orange).Note("w2", 51, "no").
		Step(3, "w1", 46, Blue, ">adds 1, remembers e7").Arrow("w1", 46, "db", 52, Blue).Note("db", 58, ">1 purchase").
		Step(4, "w2", 74, Red, "_adds 1, remembers e7").Arrow("w2", 74, "db", 80, Red).Note("db", 88, "2 purchases").
		Step(5, "w3", 6, Blue, ">adds 1").Arrow("w3", 6, "db2", 12, Blue).Note("db2", 18, ">1 purchase").
		Crash("w3", 26, ">crash before it remembers e7").
		Step(6, "w4", 46, Orange, "_>counted e7 yet?").Arrow("w4", 46, "db2", 50, Orange).Arrow("db2", 52, "w4", 63, Orange).Note("w4", 67, "no").
		Step(7, "w4", 80, Red, "_adds 1").Arrow("w4", 80, "db2", 84, Red).Note("db2", 90, "2 purchases")
}

func l3Rebalance() *Fig {
	return New("l3-rebalance", "Consumer B joins a group: in an eager rebalance both partitions stop, in an incremental one only the partition that moves",
		"# Eager: everybody stops first", "b=consumer B|new", "g=group|coordinator", "a=consumer A", "p0=who reads P0", "p1=who reads P1",
		"# Incremental: only the partition that moves stops", "q0=who reads P0", "q1=who reads P1").
		Step(1, "b", 8, Orange, ">joins the group").Arrow("b", 8, "g", 12, Orange).
		Step(2, "g", 14, Gray, "").Note("g", 18, ">everyone must rejoin").Arrow("g", 16, "a", 28, Gray).
		Step(3, "a", 30, Blue, "_at its next poll: gives up P0 and P1").Arrow("a", 32, "g", 50, Blue).
		Step(4, "g", 52, Gray, "").Note("g", 60, ">new plan: A has P0, B has P1").Arrow("g", 54, "a", 68, Gray).Arrow("g", 54, "b", 57, Gray).
		Bar("p0", 0, 30, Blue, "A").Bar("p0", 70, 100, Blue, "A").
		Bar("p1", 0, 30, Blue, "A").Bar("p1", 70, 100, Orange, "B").
		Span("p0", "p1", 30, 70, Red, "").Step(5, "p0", 50, Red, "nobody reads").
		Bar("q0", 0, 100, Blue, "A keeps reading").
		Bar("q1", 0, 40, Blue, "A").Bar("q1", 54, 100, Orange, "B, from the committed offset").
		Span("q1", "q1", 40, 54, Red, "").Step(6, "q1", 47, Red, "nobody reads")
}

func l3DeadMember() *Fig {
	return New("l3-dead-member", "After a crash nobody reads the partition until the session timeout, unless the same static member returns first",
		"# Nobody comes back", "a=consumer A|owns P0", "g=group|coordinator", "p=who reads P0",
		"# A static member comes back in time", "a2=consumer A|same instance ID", "g2=group|coordinator", "p2=who reads P0").
		Ticks("a", 1, 19, 5, Blue).Note("a", 1, "_>heartbeats").Step(1, "a", 24, Red, ">crash").
		Bar("g", 24, 70, Gray, "waits for the session timeout").Step(2, "g", 74, Gray, "_>A is out: rebalance").
		Bar("p", 0, 24, Blue, "A").Span("p", "p", 24, 78, Red, "").Step(3, "p", 50, Red, "nobody reads, lag grows").
		Bar("p", 78, 100, Orange, "B").
		Ticks("a2", 1, 19, 5, Blue).Crash("a2", 24, ">crash").
		Step(4, "a2", 44, Blue, ">restarted as the same member").Arrow("a2", 44, "g2", 48, Blue).
		Step(5, "g2", 50, Green, "_>gives P0 back, no rebalance").
		Bar("p2", 0, 24, Blue, "A").Span("p2", "p2", 24, 54, Red, "").Step(6, "p2", 39, Red, "shorter gap").
		Bar("p2", 54, 100, Blue, "A")
}

func l3MovedKey() *Fig {
	return New("l3-moved-key", "A player's newer events in the new partition are applied before the older ones in the old partition",
		"s=game server", "p3=partition 3|old", "p9=partition 9|new", "db=player_status").
		Step(1, "s", 6, Blue, ">p42: match_start").Arrow("s", 6, "p3", 10, Blue).
		Step(2, "s", 40, Orange, ">topic grows, then p42: logout").Arrow("s", 40, "p9", 46, Orange).
		Bar("p3", 10, 38, Gray, "match_start waits").Bar("p3", 48, 74, Gray, "still in backlog").
		Bar("p9", 46, 62, Orange, "logout").
		Arrow("p9", 62, "db", 65, Orange).Step(3, "db", 66, Orange, "_offline").
		Arrow("p3", 74, "db", 87, Red).Step(4, "db", 88, Red, "_in_match: wrong")
}

func l3TwoClocks() *Fig {
	return New("l3-two-clocks", "No heartbeat is late, but the work of one poll takes longer than max.poll.interval.ms, so the member leaves the group",
		"h=consumer A|heartbeat thread", "a=consumer A|your code", "g=second clock|max.poll.interval.ms", "b=consumer B|next owner").
		Ticks("h", 2, 50, 11, Green).Note("h", 1, ">never late for session.timeout.ms").Note("h", 60, "_stops: A has left").
		Step(1, "a", 3, Blue, "").Bar("a", 6, 76, Blue, "works on the records of one poll").
		Bar("g", 3, 50, Gray, "time allowed until the next poll").
		Step(2, "g", 54, Red, ">time is up: A leaves the group").
		Arrow("g", 56, "b", 60, Orange).Step(3, "b", 62, Orange, "_reads the same records").Bar("b", 65, 100, Orange, "same work, same end").
		Step(4, "a", 81, Red, ">commit fails")
}
