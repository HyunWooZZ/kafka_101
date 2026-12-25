package figures

func l6NewID() *Fig {
	return New("l6-new-id", "A registry outage does not hurt records with a known schema ID, only the first record with a new one",
		"r=Schema Registry", "p=producer", "c=consumer").
		Step(1, "p", 3, Blue, "_>registers v1").Arrow("p", 3, "r", 7, Blue).Note("r", 8, ">ID 1").
		Step(2, "c", 18, Blue, "_>asks for ID 1 once").Arrow("c", 18, "r", 21, Blue).Arrow("r", 23, "c", 26, Blue).
		Step(3, "p", 32, Orange, "_>registers v2").Arrow("p", 32, "r", 36, Orange).Note("r", 37, ">ID 2").
		Bar("r", 48, 90, Red, "down").
		Bar("c", 48, 64, Green, "ID 1: fine").
		Step(4, "p", 62, Orange, "<first record with ID 2").Arrow("p", 62, "c", 67, Orange).
		Step(5, "c", 68, Red, "_ID 2 is unknown: cannot read it").Lost("c", 71, "r", 80)
}

func l7TwoReaders() *Fig {
	return New("l7-two-readers", "During one release, an upgraded reader meets old data and a reader that was not upgraded meets new data",
		"p=producer", "n=analytics|upgrades early", "o=finance|upgrades late").
		Bar("p", 0, 48, Blue, "writes v1").Step(3, "p", 52, Orange, "releases v2").Bar("p", 55, 100, Orange, "writes v2").
		Bar("n", 0, 18, Blue, "expects v1").Step(1, "n", 22, Orange, "releases v2").Bar("n", 25, 100, Orange, "expects v2").
		Bar("o", 0, 100, Blue, "expects v1").
		Step(2, "n", 38, Red, "_new code, old data").Step(4, "o", 72, Red, "_old code, new data")
}

func l8Poison() *Fig {
	return New("l8-poison", "Every instance that gets the partition crashes at the same bad record, and nothing after it is ever processed",
		"l=one partition", "k=committed|offset", "a=instance A", "b=instance B").
		Log("l", 0, Cell{"0", Green}, Cell{"1", Green}, Cell{"2", Green}, Cell{"3 poison", Red}, Cell{"4", Gray}, Cell{"5", Gray}, Cell{"6", Gray}).
		Note("l", 38, "wait").
		Bar("a", 0, 14, Green, "0, 1, 2").Step(1, "a", 20, Red, "_>3: crash").
		Arrow("a", 14, "k", 17, Blue).Bar("k", 17, 100, Gray, "3, and it cannot move").
		Arrow("k", 34, "b", 40, Orange).Step(2, "b", 42, Orange, "_>starts at 3").
		Step(3, "b", 62, Red, "_>3: crash").Step(4, "a", 80, Red, "_>back, 3: crash")
}

func l8Park() *Fig {
	return New("l8-park", "Committing before the dead letter is acknowledged can lose the record; waiting for the ack first can only store it twice",
		"# Commit first", "c=consumer", "d=dead-letter topic", "k=committed|offset",
		"# Dead letter first", "c2=consumer", "d2=dead-letter topic", "k2=committed|offset").
		Step(1, "c", 3, Blue, ">produces, does not wait").Arrow("c", 7, "d", 40, Gray).
		Step(2, "c", 46, Red, ">commits").Arrow("c", 48, "k", 56, Red).Note("k", 60, "_past the record").
		Crash("c", 70, ">crash").Step(3, "d", 74, Red, "_>send failed: record lost").
		Step(4, "c2", 3, Blue, ">produces").Arrow("c2", 5, "d2", 12, Blue).
		Step(5, "d2", 14, Green, "_>stored").Arrow("d2", 16, "c2", 28, Green).Note("c2", 29, "ack").
		Span("c2", "c2", 34, 76, Red, "").Note("c2", 55, "crash here: stored twice").
		Step(6, "c2", 80, Green, "commits").Arrow("c2", 82, "k2", 88, Green).Note("k2", 90, "_past the record")
}

func l8Share() *Fig {
	return New("l8-share", "A share group hands two records of one partition to two members; they finish in any order, and a released record comes back at once",
		"b=broker|one partition", "m1=member 1", "m2=member 2").
		Step(1, "b", 3, Gray, ">p42 login to 1, p42 logout to 2").Arrow("b", 3, "m1", 8, Blue).Arrow("b", 3, "m2", 12, Orange).
		Bar("m1", 8, 40, Blue, "login").Bar("m2", 12, 28, Orange, "logout").
		Step(2, "m2", 32, Red, "_>ACCEPT: logout first").
		Step(3, "m1", 44, Blue, "_>RELEASE").Arrow("m1", 46, "b", 52, Blue).
		Step(4, "b", 54, Gray, ">login again, at once").Arrow("b", 56, "m2", 61, Blue).Bar("m2", 61, 77, Blue, "2nd delivery").Note("m2", 80, "...").
		Bar("m2", 83, 90, Red, "5th").Step(5, "m2", 94, Red, "_<still fails: dropped")
}

func l6Resolution() *Fig {
	return NewMap("l6-resolution", "The reader gets the fields of its own schema: shared fields as written, missing ones from the default, extra ones skipped, and an error without a default",
		"# Written with v1, read with v2", "w1=in the bytes|v1", "r1=what the code gets|v2",
		"# Written with v2, read with v1", "w2=in the bytes|v2", "r2=what the code gets|v1",
		"# The new field has no default", "w3=in the bytes|v1", "r3=what the code gets|v2").
		Bar("w1", 0, 22, Blue, "player_id").Bar("w1", 26, 48, Blue, "amount").Arrow("w1", 11, "r1", 11, Green).Arrow("w1", 37, "r1", 37, Green).
		Bar("r1", 0, 22, Green, "player_id").Bar("r1", 26, 48, Green, "amount").Step(1, "w1", 53, Green, "=same field: the value").
		Bar("r1", 56, 90, Orange, "platform: \"unknown\"").Step(2, "r1", 52, Orange, "").
		Bar("w2", 0, 22, Blue, "player_id").Bar("w2", 26, 48, Blue, "amount").Bar("w2", 56, 78, Gray, "platform").Arrow("w2", 11, "r2", 11, Green).Arrow("w2", 37, "r2", 37, Green).
		Bar("r2", 0, 22, Green, "player_id").Bar("r2", 26, 48, Green, "amount").Step(3, "r2", 60, Gray, "=platform is skipped").
		Bar("w3", 0, 22, Blue, "player_id").Bar("w3", 26, 48, Blue, "amount").Bar("r3", 56, 78, Red, "platform: ?").Step(4, "r3", 52, Red, "<error: nothing to put here")
}

func l7NewContract() *Fig {
	return New("l7-new-contract", "An upcaster copies the old topic into a new one, readers move one by one, and the old topic is retired only after the last of them",
		"o=old topic|v2", "u=upcaster", "n=new topic|v3", "f=finance", "a=analytics").
		Bar("o", 0, 84, Blue, "producers go on writing here").
		Step(1, "u", 8, Orange, "").Bar("u", 11, 84, Orange, "copies every event as v3").Arrow("u", 16, "n", 20, Orange).
		Bar("n", 21, 100, Green, "the same events, new shape").
		Bar("f", 0, 34, Blue, "reads v2").Step(2, "f", 38, Green, "").Bar("f", 41, 100, Green, "reads v3").
		Bar("a", 0, 40, Blue, "reads v2").Bar("a", 41, 66, Red, "still needs v2").Step(3, "a", 70, Green, "").Bar("a", 73, 100, Green, "reads v3").
		Note("a", 53, "_if v2 were gone now: breaks").
		Step(4, "o", 88, Gray, "<last reader has moved: retired")
}

func l8WhereNext() *Fig {
	return NewMap("l8-where-next", "Whether an error goes away decides where the record goes: never, later for this record, or later for every record",
		"n=never works|bytes, bad value", "t=later, this one|fraud check busy", "e=later, for all|database down", "x=wrong choice|database down").
		Step(1, "n", 3, Orange, "").Flow("n", 7, 40, Orange, "park it for good").Bar("n", 41, 68, Orange, "dead-letter topic").Note("n", 72, "=partition goes on").
		Step(2, "t", 3, Blue, "").Flow("t", 7, 40, Blue, "park it for a while").Bar("t", 41, 68, Blue, "retry topic").Note("t", 72, "=partition goes on").
		Step(3, "e", 3, Gray, "").Flow("e", 7, 40, Gray, "keep it").Bar("e", 41, 68, Gray, "wait and try again").Note("e", 72, "=partition waits").
		Step(4, "x", 3, Red, "").Flow("x", 7, 40, Red, "park them all").Bar("x", 41, 68, Red, "dead-letter topic").Note("x", 72, "=full of good records")
}
