package figures

func l13Barrier() *Fig {
	return New("l13-barrier", "A barrier flows through the job behind the records it covers; the checkpoint counts only when every operator has saved its part",
		"s=source|Kafka offset", "c=count|state", "p=checkpoint 8|in object storage").
		Bar("s", 0, 24, Blue, "records before 100").Step(1, "s", 28, Orange, ">barrier: saves offset 100").
		Bar("s", 31, 100, Gray, "records after 100").
		Arrow("s", 29, "p", 32, Orange).
		Bar("c", 6, 28, Blue, "before 100").Bar("c", 33, 50, Blue, "before 100").Arrow("s", 34, "c", 54, Orange).
		Step(2, "c", 56, Orange, "_<saves its counts").Bar("c", 59, 100, Gray, "counts after 100").
		Span("p", "p", 33, 67, Red, "").Note("p", 50, "_not complete: a crash uses no. 7").
		Arrow("c", 58, "p", 68, Orange).Step(3, "p", 70, Green, "").Note("p", 74, "_>complete")
}

func l13Restore() *Fig {
	return New("l13-restore", "After a crash the offset and the counts go back to the same checkpoint together; going back with only the offset would count twice",
		"# Offset and counts go back together", "k=offset", "c=count",
		"# Only the offset goes back", "k2=offset", "c2=count").
		Step(1, "k", 4, Green, ">checkpoint").Bar("k", 8, 20, Green, "100").Bar("c", 8, 20, Green, "40").
		Bar("k", 24, 44, Blue, "reads to 150").Bar("c", 24, 44, Blue, "60").
		Step(2, "k", 48, Red, ">crash").Bar("k", 58, 68, Green, "100").Bar("c", 58, 68, Green, "40").Step(3, "k", 55, Green, "").
		Bar("k", 71, 92, Blue, "reads to 150").Bar("c", 71, 92, Blue, "60").Step(4, "c", 96, Green, "_<right").
		Bar("k2", 8, 20, Green, "100").Bar("c2", 8, 20, Green, "40").
		Bar("k2", 24, 44, Blue, "reads to 150").Bar("c2", 24, 44, Blue, "60").Crash("k2", 48, ">crash").
		Bar("k2", 58, 68, Green, "100").Bar("c2", 58, 68, Red, "60").
		Bar("k2", 71, 92, Blue, "reads to 150").Bar("c2", 71, 92, Red, "80").Step(5, "c2", 96, Red, "_<20 counted twice")
}

func l13SinkCommit() *Fig {
	return New("l13-sink-commit", "The sink's files become part of the table only when a checkpoint completes; files from before a crash are left out and written again",
		"s=sink|data files", "c=checkpoint", "t=Iceberg table").
		Bar("s", 0, 16, Blue, "file 1").Step(1, "c", 20, Green, ">8 completes").Arrow("c", 22, "t", 26, Green).Step(2, "t", 28, Green, "_file 1").
		Bar("s", 24, 40, Blue, "file 2").Step(3, "s", 44, Red, ">crash before checkpoint 9").
		Span("t", "t", 38, 90, Red, "").Note("t", 62, "_file 2 is in no snapshot").
		Step(4, "s", 56, Orange, "_back to 8").Bar("s", 60, 76, Orange, "file 2 again").
		Step(5, "c", 88, Green, "<9 completes").Arrow("c", 90, "t", 93, Green).Note("t", 95, "_once")
}

func l14Windows() *Fig {
	return New("l14-windows", "A tumbling window reports a bot at the end of the minute, a hopping window at its next five-second step",
		"e=bot|wins", "t=tumbling window|1 minute", "h=hopping windows|1 minute, every 5 s").
		Ticks("e", 4, 28, 5, Blue).Step(1, "e", 33, Blue, ">0:20, fifth win: evidence").
		Bar("t", 0, 93, Gray, "0:00 to 1:00").
		Bar("h", 0, 38, Blue, "ends at 0:25").Step(2, "h", 41, Green, "_>alert, 5 s later").
		Step(3, "t", 97, Red, "_<alert, 40 s later")
}

func l15Delay() *Fig {
	return New("l15-delay", "Every stage between an incident and its page waits for the one before it, and a failed scrape starts the last wait again",
		"# Every stage adds its wait", "b=cluster", "x=collector", "p=Prometheus", "r=alert rule",
		"# One scrape fails on the way", "p2=Prometheus", "r2=alert rule").
		Step(1, "b", 3, Red, ">incident starts").
		Bar("x", 3, 20, Gray, "next round").Arrow("x", 20, "p", 22, Gray).Step(2, "x", 24, Gray, ">has the numbers").
		Bar("p", 22, 38, Gray, "next scrape").Arrow("p", 38, "r", 40, Gray).Step(3, "p", 42, Gray, ">stores them").
		Bar("r", 40, 56, Gray, "rate() falls").Bar("r", 57, 72, Orange, "for:").Step(4, "r", 76, Green, ">page").
		Bar("p2", 22, 38, Gray, "next scrape").Arrow("p2", 38, "r2", 40, Gray).
		Bar("r2", 40, 56, Gray, "rate() falls").Bar("r2", 57, 66, Orange, "for:").
		Step(5, "p2", 64, Red, ">scrape fails").Arrow("p2", 65, "r2", 68, Red).
		Bar("r2", 70, 85, Red, "for: from 0").Note("r2", 88, "_>page, late")
}

func l15Stale() *Fig {
	return New("l15-stale", "While a broker is frozen the collector keeps serving its last numbers, so the rate falls to zero as if the producers had stopped",
		"b=broker", "g=producers", "x=Extra Metrics", "r=rate()").
		Bar("b", 0, 22, Green, "answers").Bar("b", 26, 66, Red, "frozen").Bar("b", 70, 100, Green, "answers").
		Bar("g", 0, 100, Green, "keep writing").
		Bar("x", 0, 26, Green, "10, 20, 30").Step(1, "x", 30, Red, "").Bar("x", 33, 70, Red, "30, 30, 30: old").Bar("x", 74, 100, Green, "90, 100").
		Bar("r", 0, 38, Green, "10 a second").Bar("r", 42, 53, Red, "0").Step(2, "r", 57, Red, "_looks like: producers stopped").Bar("r", 61, 72, Red, "0").
		Step(3, "x", 72, Green, "").Bar("r", 76, 100, Green, "10 a second")
}

func l17Move() *Fig {
	return New("l17-move", "A replica moves by being copied to the new broker first; the old one is deleted last, and the copy competes with producers",
		"p=producers", "o=broker 1|old replica", "n=broker 4|new replica").
		Bar("p", 0, 100, Blue, "write all the time").
		Bar("o", 0, 80, Blue, "leader").
		Step(1, "n", 6, Orange, "").Bar("n", 9, 56, Red, "copies the log, uses disk and network").
		Arrow("o", 6, "n", 8, Orange).
		Step(2, "n", 60, Green, "_<joins the ISR").Bar("n", 63, 77, Green, "in sync").
		Step(3, "n", 81, Green, "_becomes leader").Bar("n", 84, 100, Blue, "leader").
		Step(4, "o", 88, Gray, "deleted")
}

func l18TwoRetentions() *Fig {
	return New("l18-two-retentions", "A segment is copied to remote storage before the broker may delete it, and disappears for good when the full retention ends",
		"s=one segment", "l=broker's disk", "r=remote storage").
		Bar("s", 0, 16, Blue, "active").Step(1, "s", 20, Blue, ">closed").
		Bar("l", 0, 31, Red, "only copy").Bar("l", 32, 54, Blue, "also remote").
		Arrow("s", 22, "r", 30, Blue).Step(2, "r", 33, Green, "_copied").
		Step(3, "l", 58, Gray, ">local.retention.ms: deleted here").
		Bar("r", 36, 90, Green, "still readable from here").
		Step(4, "r", 94, Gray, "_<retention.ms: gone")
}

func l19Offsets() *Fig {
	return New("l19-offsets", "MirrorMaker 2 translates a group's offset back to the last known pair of offsets, so the group repeats a few events after a failover and skips none",
		"s=studio|offsets", "y=offset syncs", "d=DR cluster|offsets").
		Log("s", 0, Cell{"100", Green}, Cell{"101", Blue}, Cell{"102", Blue}, Cell{"103", Blue}, Cell{"104", Gray}).
		Log("d", 0, Cell{"40", Green}, Cell{"41", Blue}, Cell{"42", Blue}, Cell{"43", Blue}, Cell{"44", Gray}).
		Step(1, "y", 3, Green, "_>").Note("y", 8, ">studio 100 is DR 40").
		Step(2, "s", 36, Blue, ">live-ops commits 104").Arrow("s", 38, "y", 44, Blue).
		Step(3, "y", 46, Gray, "").Note("y", 50, ">last pair before 104: 100 is 40").
		Step(4, "s", 76, Red, ">region is lost").
		Arrow("y", 48, "d", 62, Orange).Step(5, "d", 64, Orange, "_starts at 41").Step(6, "d", 84, Red, "41 to 43 again")
}
