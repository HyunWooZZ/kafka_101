package figures

func l9Swap() *Fig {
	return New("l9-swap", "A commit writes all its files first and swaps the catalog's pointer last, so a reader sees the old table or the new one",
		"w=writer", "f=object storage", "c=catalog|current metadata", "r=reader").
		Step(1, "w", 3, Blue, ">writes data files").Arrow("w", 3, "f", 8, Blue).
		Step(2, "w", 36, Blue, ">writes manifests, metadata 2").Arrow("w", 36, "f", 41, Blue).
		Span("f", "f", 8, 74, Red, "").Note("f", 41, "_crash here: files nobody points to").
		Bar("c", 0, 75, Gray, "metadata 1").
		Step(3, "r", 30, Gray, "_>starts: sees table 1").Arrow("c", 28, "r", 29, Gray).
		Step(4, "w", 75, Green, "").Note("w", 79, ">swaps the pointer").Arrow("w", 75, "c", 78, Green).Bar("c", 79, 100, Green, "metadata 2").
		Step(5, "r", 86, Green, "_starts: sees table 2").Arrow("c", 85, "r", 86, Green)
}

func l9SinkOffsets() *Fig {
	return New("l9-sink-offsets", "The sink commits files and Kafka offsets in one snapshot; after a crash it goes on from the offsets in the table",
		"t=sink tasks", "c=coordinator", "b=Iceberg table").
		Bar("t", 0, 20, Blue, "files, 0 to 99").Arrow("t", 20, "c", 25, Blue).
		Step(1, "c", 26, Blue, "").Arrow("c", 28, "b", 33, Green).Step(2, "b", 34, Green, "_>rows and offset 100").
		Bar("t", 24, 46, Blue, "files, 100 to 149").Step(3, "t", 50, Red, ">crash").
		Arrow("b", 37, "t", 66, Orange).Step(4, "t", 68, Orange, "starts at 100").
		Bar("t", 71, 94, Orange, "files, 100 to 149").Arrow("t", 92, "b", 95, Green).Step(5, "b", 96, Green, "_<once")
}

func l10TwoWriters() *Fig {
	return New("l10-two-writers", "Your job commits on an old snapshot: next to an append it can try again, but if its files were removed meanwhile it must fail",
		"# The sink appends meanwhile", "j=your job", "c=catalog|snapshot", "s=sink",
		"# Somebody deletes the same rows meanwhile", "j2=your job", "c2=catalog|snapshot", "s2=another job").
		Bar("c", 0, 34, Gray, "5").Step(1, "j", 6, Blue, ">starts from 5").Bar("j", 9, 50, Blue, "rewrites files A and B").
		Step(2, "s", 30, Orange, "_adds file C").Arrow("s", 30, "c", 35, Orange).Bar("c", 36, 74, Gray, "6").
		Step(3, "j", 54, Red, "commits on 5: refused").Arrow("j", 54, "c", 56, Red).
		Arrow("j", 71, "c", 75, Green).Step(4, "j", 71, Green, "_>").Note("j", 75, ">again, on 6").Bar("c", 76, 100, Green, "7: AB and C").
		Bar("c2", 0, 34, Gray, "5").Step(5, "j2", 6, Blue, ">starts from 5").Bar("j2", 9, 50, Blue, "rewrites files A and B").
		Step(6, "s2", 30, Orange, "_deletes rows in A").Arrow("s2", 30, "c2", 35, Orange).Bar("c2", 36, 100, Gray, "6, without those rows").
		Step(7, "j2", 54, Red, ">must fail: AB holds the deleted rows").Lost("j2", 54, "c2", 58)
}

func l11Slot() *Fig {
	return New("l11-slot", "While the connector is away, the replication slot does not move and PostgreSQL keeps all newer WAL",
		"d=database|writes WAL", "s=slot|confirmed up to", "c=connector", "k=WAL on disk").
		Ticks("d", 1, 99, 25, Blue).
		Step(1, "c", 8, Blue, "_>reads, confirms").Arrow("c", 8, "s", 12, Blue).
		Bar("s", 13, 72, Gray, "stays where it is").
		Bar("c", 30, 62, Gray, "paused").Step(2, "c", 27, Red, "").
		Bar("k", 0, 27, Green, "little").Step(3, "k", 31, Red, "").Bar("k", 34, 74, Red, "grows with every write").
		Step(4, "c", 66, Green, "_>catches up, confirms").Arrow("c", 68, "s", 73, Green).Step(5, "s", 75, Green, ">moves").
		Bar("k", 78, 100, Green, "freed")
}

func l11Snapshot() *Fig {
	return New("l11-snapshot", "A change made while the table is copied is missed if streaming starts after the copy, and kept if it starts at the copy's position",
		"# Stream from where the log is after the copy", "d=database|LSN", "c=connector",
		"# Stream from where the log was when the copy began", "d2=database|LSN", "c2=connector").
		Step(1, "d", 4, Blue, ">100").Bar("c", 4, 54, Blue, "copies the table as of 100").
		Step(2, "d", 34, Orange, ">105: p7 changes").
		Step(3, "c", 62, Red, "_>streams from 120: 105 is missed").Note("d", 62, "120").Arrow("d", 60, "c", 61, Red).
		Step(4, "d2", 4, Blue, ">100: slot remembers it").Bar("c2", 4, 54, Blue, "copies the table as of 100").
		Step(5, "d2", 42, Orange, ">105: p7 changes").
		Step(6, "c2", 62, Green, "_>streams from 100: gets 105").Arrow("d2", 44, "c2", 60, Green)
}

func l11Outbox() *Fig {
	return New("l11-outbox", "With two separate writes a crash loses the event; with an outbox row in the same transaction the event follows from the database",
		"# Two writes", "d=database", "s=service", "k=game.purchases",
		"# Outbox", "d2=database", "s2=service", "k2=game.purchases").
		Step(1, "s", 3, Blue, "_>saves the order").Arrow("s", 3, "d", 8, Blue).Note("d", 9, ">order").
		Crash("s", 32, ">crash").Lost("s", 36, "k", 54).Step(2, "k", 62, Red, "_never hears of the order").
		Step(3, "s2", 3, Blue, "_>saves order and outbox row together").Arrow("s2", 3, "d2", 8, Blue).Note("d2", 9, ">order + event").
		Crash("s2", 52, ">crash").
		Step(4, "d2", 58, Green, ">CDC reads the committed row").Arrow("d2", 60, "k2", 70, Green).Step(5, "k2", 72, Green, "_event arrives")
}

func l12Watermark() *Fig {
	return New("l12-watermark", "Events arrive out of order; the window closes when the watermark passes its end, and an event that comes after that is dropped",
		"e=events arrive|event time", "m=watermark|newest - 5", "w=window 0 to 10").
		Bar("e", 2, 10, Blue, "3").Bar("e", 16, 24, Blue, "8").Bar("e", 32, 40, Gray, "12").Bar("e", 48, 56, Blue, "9").Bar("e", 66, 74, Gray, "16").Bar("e", 86, 94, Red, "7").
		Bar("m", 16, 31, Gray, "3").Step(1, "m", 35, Gray, "_<still open").Bar("m", 38, 65, Gray, "7").
		Step(2, "e", 60, Blue, "late, still counted").
		Step(3, "m", 69, Green, "_<past 10: window closes").Bar("m", 72, 100, Green, "11").
		Bar("w", 2, 68, Blue, "open: counts 3, 8, 9").Bar("w", 71, 84, Green, "3 events").
		Arrow("e", 90, "w", 91, Red).Step(4, "w", 92, Red, "_<7: dropped")
}
