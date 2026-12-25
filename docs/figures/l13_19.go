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

func l13Upsert() *Fig {
	return NewMap("l13-upsert", "An update writes a delete for the old row and the new row; readers put them together, and without the delete they would see both",
		"f1=checkpoint 8 adds", "f2=checkpoint 9 adds", "r=a reader sees", "x=without the delete").
		Bar("f1", 0, 26, Blue, "row: p7 has 5").Step(1, "f1", 31, Blue, "").
		Bar("f2", 0, 26, Orange, "delete: older p7").Bar("f2", 40, 66, Green, "row: p7 has 6").Step(2, "f2", 71, Orange, "").
		Bar("r", 40, 66, Green, "p7 has 6").Step(3, "r", 71, Green, "=one row, after merging").
		Bar("x", 0, 26, Red, "p7 has 5").Bar("x", 40, 66, Red, "p7 has 6").Step(4, "x", 71, Red, "=two rows for one player")
}

func l15LagTime() *Fig {
	return NewMap("l15-lag-time", "10,000 records are 3 seconds behind at peak and almost 3 hours at night; 30 seconds mean the same at any hour",
		"# Alert at 10,000 records behind", "p=peak|3,000 a second", "n=night|1 a second",
		"# Alert at 30 seconds behind", "p2=peak|3,000 a second", "n2=night|1 a second").
		Bar("p", 0, 10, Blue, "3 s").Step(1, "p", 14, Red, "=pages for nothing: the SLA allows 30 s").
		Bar("n", 0, 74, Red, "almost 3 hours").Step(2, "n", 78, Red, "=far too late").
		Bar("p2", 0, 30, Green, "90,000 records").Step(3, "p2", 34, Green, "=both page at the SLA's limit").
		Bar("n2", 0, 30, Green, "30 records")
}

func l16ACL() *Fig {
	return NewMap("l16-acl", "A consumer needs Read on the topic and on its group; a prefix covers every topic with that beginning, and everything else is refused",
		"a=live-ops|both rights", "b=live-ops|topic only", "c=analytics|prefix analytics.", "d=analytics|same rule").
		Step(1, "a", 3, Blue, "").Bar("a", 7, 34, Green, "topic: Read").Flow("a", 36, 42, Green, "").Bar("a", 43, 70, Green, "group: Read").Note("a", 73, "=reads events").
		Step(2, "b", 3, Red, "").Bar("b", 7, 34, Green, "topic: Read").Flow("b", 36, 42, Red, "").Bar("b", 43, 70, Red, "group: no rule").Note("b", 73, "=refused").
		Step(3, "c", 3, Blue, "").Bar("c", 7, 34, Green, "analytics.daily").Bar("c", 43, 70, Green, "analytics.new").Note("c", 73, "=both allowed").
		Step(4, "d", 3, Gray, "").Bar("d", 7, 34, Gray, "game.events").Note("d", 73, "=refused")
}

func l16Quota() *Fig {
	return NewMap("l16-quota", "Each broker enforces a client's quota on its own, so a client that writes to three brokers gets three times the quota",
		"b0=broker 0", "b1=broker 1", "b2=broker 2", "s=together").
		Bar("b0", 0, 14, Orange, "client").Flow("b0", 16, 34, Orange, "").Bar("b0", 36, 60, Blue, "2 MB/s").Step(1, "b0", 65, Blue, "=answers late, client waits").
		Bar("b1", 0, 14, Orange, "client").Flow("b1", 16, 34, Orange, "").Bar("b1", 36, 60, Blue, "2 MB/s").Step(2, "b1", 65, Blue, "=knows only its own part").
		Bar("b2", 0, 14, Orange, "client").Flow("b2", 16, 34, Orange, "").Bar("b2", 36, 60, Blue, "2 MB/s").
		Bar("s", 0, 60, Red, "6 MB/s").Step(3, "s", 65, Red, "=three times the quota")
}

func l17Approval() *Fig {
	return New("l17-approval", "A rebalance is asked for, planned, and approved before anything moves",
		"y=you", "s=Strimzi", "c=Cruise Control", "b=replicas", "x=without step 3").
		Step(1, "y", 3, Blue, ">KafkaRebalance, with a mode").Arrow("y", 5, "s", 10, Blue).Arrow("s", 12, "c", 17, Gray).
		Bar("c", 17, 40, Orange, "load, goals, moves").Arrow("c", 40, "s", 45, Orange).Step(2, "s", 47, Orange, ">ProposalReady").
		Bar("b", 0, 74, Gray, "stay where they are").
		Step(3, "y", 66, Green, ">approve").Arrow("y", 68, "s", 71, Green).Arrow("s", 72, "c", 74, Green).
		Bar("c", 75, 100, Green, "carries it out").Step(4, "b", 78, Green, "").Bar("b", 81, 100, Green, "move").
		Bar("x", 0, 93, Red, "the plan is ready, and nothing ever moves").Step(5, "x", 97, Red, "")
}

func l18ReadOld() *Fig {
	return NewMap("l18-read-old", "A fetch in the local tail is answered from disk; an older one is answered by the broker with a chunk from remote storage",
		"c=consumer asks for", "b=broker's disk", "r=remote storage").
		Bar("c", 8, 24, Orange, "offset 5").Bar("c", 68, 84, Blue, "offset 120").
		Bar("b", 0, 32, Red, "0 to 99: not here").Bar("b", 60, 92, Green, "100 to 149").
		Arrow("c", 76, "b", 76, Blue).Step(3, "b", 97, Green, "").
		Arrow("c", 16, "b", 16, Orange).Step(1, "b", 37, Red, "=not here any more").
		Arrow("b", 16, "r", 16, Orange).Bar("r", 0, 32, Green, "0 to 99").Step(2, "r", 37, Green, "=a chunk, kept in a cache")
}

func l19Connectors() *Fig {
	f := NewMap("l19-connectors", "Three connectors carry three things: records with offset pairs, group offsets, and heartbeats; without the second a group does not know where to start",
		"r=MirrorSource", "o=MirrorCheckpoint", "h=MirrorHeartbeat", "x=without checkpoints")
	for _, row := range []string{"r", "o", "h"} {
		f.Bar(row, 0, 14, Blue, "studio").Bar(row, 86, 100, Green, "DR")
	}
	return f.
		Step(1, "r", 19, Blue, "").Flow("r", 23, 84, Blue, "records, topic settings, offset pairs").
		Step(2, "o", 19, Orange, "").Flow("o", 23, 84, Orange, "where each group is, in DR's offsets").
		Step(3, "h", 19, Gray, "").Flow("h", 23, 84, Gray, "I am alive").
		Bar("x", 86, 100, Green, "DR").Step(4, "x", 81, Red, "<the events are there, the group's place is not")
}

func l19Names() *Fig {
	return NewMap("l19-names", "A prefix tells a copy from an original, so nothing goes back; with the same name in both directions the copy is copied again and again",
		"# Default names", "s=studio", "d=DR",
		"# Same name, both directions", "s2=studio", "d2=DR").
		Bar("s", 0, 22, Blue, "game.events").Arrow("s", 11, "d", 18, Blue).Bar("d", 8, 42, Blue, "studio.game.events").Step(1, "d", 47, Green, "=clearly a copy: stays here").
		Bar("s2", 0, 22, Blue, "game.events").Arrow("s2", 11, "d2", 30, Blue).Bar("d2", 24, 46, Blue, "game.events").Step(2, "d2", 51, Red, "=looks like an original").
		Arrow("d2", 38, "s2", 52, Red).Bar("s2", 44, 66, Red, "game.events").Step(3, "s2", 71, Red, "=every event twice")
}
