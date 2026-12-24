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

func l9HiddenPartition() *Fig {
	return NewMap("l9-hidden-partition", "The table derives the day from event_time, files each row under it, and a query on event_time opens only the days it needs",
		"# Partitioned by day(event_time)", "r=new rows|event_time", "p1=files of the 24th", "p2=files of the 25th", "q=query|on the 25th",
		"# Not partitioned", "p3=files of any day", "q3=query|on the 25th").
		Bar("r", 8, 32, Blue, "24th, 23:59").Bar("r", 60, 84, Orange, "25th, 00:01").Step(1, "r", 37, Gray, "=filed by day").
		Arrow("r", 20, "p1", 20, Blue).Arrow("r", 72, "p2", 72, Orange).
		Bar("p1", 8, 32, Blue, "file").Step(2, "p1", 37, Gray, "=not opened").
		Bar("p2", 60, 84, Orange, "file").Arrow("p2", 72, "q", 72, Green).
		Bar("q", 60, 84, Green, "reads one day").Step(3, "q", 89, Green, "").
		Bar("p3", 8, 32, Blue, "file").Bar("p3", 60, 84, Orange, "file").Arrow("p3", 20, "q3", 38, Red).Arrow("p3", 72, "q3", 54, Red).
		Bar("q3", 34, 58, Red, "opens every file").Step(4, "q3", 63, Red, "")
}

func l10Rewrite() *Fig {
	return NewMap("l10-rewrite", "A rewrite adds the big file and removes the small ones in one snapshot; adding it alone would show every row twice",
		"s5=snapshot 5", "f=data files", "s6=snapshot 6|rewrite", "x=snapshot 6|if it only added").
		Bar("s5", 0, 38, Blue, "lists a, b, c, d").Step(1, "s5", 43, Blue, "=a reader here goes on with these").
		Arrow("s5", 4, "f", 4, Blue).Arrow("s5", 14, "f", 14, Blue).Arrow("s5", 24, "f", 24, Blue).Arrow("s5", 34, "f", 34, Blue).
		Bar("f", 0, 8, Blue, "a").Bar("f", 10, 18, Blue, "b").Bar("f", 20, 28, Blue, "c").Bar("f", 30, 38, Blue, "d").Flow("f", 41, 58, Gray, "same rows").Bar("f", 60, 92, Green, "abcd").Step(2, "f", 97, Green, "").
		Arrow("s6", 76, "f", 76, Green).Bar("s6", 60, 92, Green, "lists abcd").Step(3, "s6", 55, Green, "").
		Bar("x", 0, 38, Red, "lists a, b, c, d").Bar("x", 60, 92, Red, "and abcd").Step(4, "x", 43, Red, "").Note("x", 76, "_every row twice")
}

func l10Expire() *Fig {
	return NewMap("l10-expire", "Old snapshots keep small files alive until they are expired; the sink's newest snapshot holds its Kafka offsets and must stay",
		"s=snapshots", "f=files on disk", "e=keep 7 and 8", "x=keep only 8").
		Bar("s", 0, 14, Blue, "4 sink").Bar("s", 16, 30, Blue, "5 sink").Bar("s", 36, 53, Orange, "6 your job").Bar("s", 55, 69, Blue, "7 sink").Bar("s", 71, 88, Orange, "8 your job").Note("s", 62, "offset 900").
		Arrow("s", 7, "f", 7, Blue).Arrow("s", 23, "f", 23, Blue).Arrow("s", 44, "f", 44, Orange).Arrow("s", 62, "f", 62, Blue).Arrow("s", 79, "f", 79, Orange).
		Bar("f", 0, 30, Gray, "small files, still here").Bar("f", 36, 88, Green, "one big file with the same rows").Step(1, "f", 33, Gray, "").
		Bar("e", 0, 30, Green, "deleted").Step(2, "e", 34, Green, "").Bar("e", 55, 69, Green, "7 sink").Bar("e", 71, 88, Green, "8 your job").Step(3, "e", 92, Green, "").
		Bar("x", 0, 30, Green, "deleted").Bar("x", 55, 69, Red, "gone").Bar("x", 71, 88, Green, "8 your job").Step(4, "x", 51, Red, "<offset 900 is lost")
}

func l11Envelope() *Fig {
	return NewMap("l11-envelope", "The transform turns the after part of a change into a row and adds operation, position, and a delete mark as columns",
		"# An update", "u=Debezium record", "ur=row in the table",
		"# A delete", "d=Debezium record", "dr=row in the table", "dx=without __deleted").
		Bar("u", 0, 24, Gray, "before: coins 4").Bar("u", 28, 52, Blue, "after: coins 5").Bar("u", 56, 68, Orange, "op: u").Bar("u", 72, 92, Orange, "lsn: 105").
		Arrow("u", 40, "ur", 40, Blue).Arrow("u", 62, "ur", 62, Orange).Arrow("u", 82, "ur", 82, Orange).
		Bar("ur", 28, 52, Blue, "p7, coins 5").Bar("ur", 56, 68, Orange, "__op u").Bar("ur", 72, 92, Orange, "__lsn 105").Step(1, "ur", 23, Blue, "").Step(2, "ur", 97, Orange, "").
		Bar("d", 0, 24, Gray, "before: p7").Bar("d", 28, 52, Red, "after: nothing").Bar("d", 56, 68, Orange, "op: d").Bar("d", 72, 92, Orange, "lsn: 109").
		Arrow("d", 12, "dr", 34, Gray).Arrow("d", 62, "dr", 66, Orange).Arrow("d", 82, "dr", 88, Orange).
		Bar("dr", 28, 40, Gray, "p7").Bar("dr", 56, 77, Green, "__deleted true").Bar("dr", 80, 97, Orange, "__lsn 109").Step(3, "dr", 48, Green, "").
		Step(4, "dx", 23, Red, "=no row: the table still says coins 5")
}

func l11WherePII() *Fig {
	f := NewMap("l11-where-pii", "The later a column is hidden, the more places hold the real value: database, connector, topic, or the table's files",
		"h=", "a=publication|column list", "b=connector setting", "c=sink transform", "d=query view")
	for i, place := range []string{"database", "connector", "topic", "table files", "query"} {
		f.Note("h", 10+20*float64(i), place)
	}
	for i, row := range []string{"a", "b", "c", "d"} {
		cut := 20 * float64(i+1)
		tone := Red
		if i == 0 {
			tone = Gray
		}
		f.Bar(row, 0, 19, Gray, "real value")
		if i > 0 {
			f.Bar(row, 20, cut-1, tone, "real value")
		}
		f.Step(i+1, row, cut+2, Green, "").Bar(row, cut+5, 100, Green, "hidden")
	}
	return f
}

func l12Clocks() *Fig {
	return New("l12-clocks", "An event that happened in the first window arrives in the second; counting by arrival puts it into the wrong one",
		"e=event time|when it happened", "p=processing time|when Flink sees it", "m=watermark|nothing older comes").
		Bar("e", 0, 48, Green, "window 12:00 to 12:05").Bar("e", 52, 100, Gray, "window 12:05 to 12:10").
		Step(1, "e", 41, Blue, "_<12:04 login").Arrow("e", 43, "p", 54, Blue).
		Bar("p", 0, 48, Gray, "window 12:00 to 12:05").Bar("p", 52, 60, Red, "").Bar("p", 60, 100, Red, "window 12:05 to 12:10").Step(2, "p", 56, Red, "_>arrives at 12:06: counted here").
		Bar("m", 0, 72, Gray, "before 12:05: first window still open").Step(3, "m", 76, Green, "").Bar("m", 79, 100, Green, "past 12:05")
}

func l12Updating() *Fig {
	return New("l12-updating", "A window sends one final result; a count without a window corrects itself with every event, which only an upsert sink can take",
		"e=events", "w=with a window", "n=without a window", "u=upsert sink|keeps the last", "a=append-only sink|keeps all").
		Bar("e", 4, 12, Blue, "+1").Bar("e", 30, 38, Blue, "+1").Bar("e", 56, 64, Blue, "+1").
		Bar("w", 0, 76, Gray, "waits for the end of the window").Step(1, "w", 80, Green, "").Bar("w", 83, 97, Green, "3").
		Arrow("n", 21, "u", 21, Orange).Arrow("n", 47, "u", 47, Orange).Arrow("n", 73, "u", 73, Orange).
		Bar("n", 15, 26, Orange, "1").Bar("n", 41, 52, Orange, "no, 2").Bar("n", 67, 78, Orange, "no, 3").Step(2, "n", 82, Orange, "").
		Bar("u", 15, 26, Gray, "1").Bar("u", 41, 52, Gray, "2").Bar("u", 67, 78, Green, "3").Step(3, "u", 82, Green, "").
		Bar("a", 15, 26, Red, "1").Bar("a", 41, 52, Red, "1, 2").Bar("a", 67, 78, Red, "1, 2, 3").Step(4, "a", 82, Red, "")
}
