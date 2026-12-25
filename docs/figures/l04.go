package figures

func l4HighWatermark() *Fig {
	return New("l4-high-watermark", "A new record becomes visible to consumers only when every in-sync replica has copied it",
		"p=producer", "l=broker 0|leader", "f1=broker 1|in-sync follower", "f2=broker 2|in-sync follower", "c=consumer").
		Step(1, "p", 3, Blue, ">sends record 7").Arrow("p", 3, "l", 8, Blue).
		Bar("l", 8, 24, Blue, "writes 7").
		Arrow("l", 24, "f1", 30, Blue).Step(2, "f1", 32, Blue, "_>copies 7").
		Arrow("l", 24, "f2", 58, Blue).Step(3, "f2", 60, Blue, "_>copies 7, last").
		Arrow("f2", 62, "l", 70, Green).Step(4, "l", 72, Green, "high watermark moves past 7").
		Span("c", "c", 8, 76, Red, "").Note("c", 40, "7 could still disappear: not visible").
		Arrow("l", 74, "c", 80, Green).Step(5, "c", 82, Green, "_reads 7")
}

func l4Unclean() *Fig {
	return New("l4-unclean", "The only up-to-date replica crashes, an outdated one becomes leader, and acknowledged records disappear",
		"p=producer", "b0=broker 0|leader", "b1=broker 1|follower").
		Bar("b1", 0, 14, Green, "in sync").Step(1, "b1", 18, Gray, "_>frozen: leaves the ISR").
		Step(2, "p", 26, Blue, ">sends 100 to 109").Arrow("p", 26, "b0", 30, Blue).
		Bar("b0", 30, 48, Blue, "100 to 109").Arrow("b0", 48, "p", 53, Red).Note("p", 58, "ack").
		Step(3, "b0", 60, Red, ">crash").
		Step(4, "b1", 68, Red, "_becomes leader, ends at 99").
		Arrow("b1", 72, "b0", 84, Red).Step(5, "b0", 86, Red, "back: cuts off 100 to 109")
}

func l4Reassign() *Fig {
	return New("l4-reassign", "A new replica copies the leader's log while writes go on, and joins the ISR only when it has caught up",
		"l=broker 0|leader", "f=broker 1|follower", "n=broker 2|new replica", "i=in-sync replicas").
		Bar("l", 0, 100, Blue, "takes writes all the time").
		Bar("f", 0, 100, Blue, "follows").
		Step(1, "n", 6, Orange, "_>is on the replica list").
		Bar("n", 9, 66, Orange, "copies the whole log").Step(2, "n", 70, Green, "_caught up").
		Span("i", "i", 6, 72, Red, "").Note("i", 38, "only 0 and 1: under-replicated").
		Step(3, "i", 76, Green, ">brokers 0, 1, 2: done")
}

func l4MinISR() *Fig {
	return New("l4-min-isr", "As brokers fail, acks=all means fewer copies; min.insync.replicas=2 refuses the write that would have only one",
		"b0=broker 0|leader", "b1=broker 1|follower", "b2=broker 2|follower", "m1=min.insync 1|acks=all", "m2=min.insync 2|acks=all").
		Bar("b0", 0, 100, Green, "in sync").Bar("b1", 0, 62, Green, "in sync").Crash("b1", 66, "").Bar("b2", 0, 29, Green, "in sync").Crash("b2", 33, "").
		Step(1, "m1", 3, Green, "").Bar("m1", 6, 29, Green, "3 copies").Step(2, "m1", 37, Green, "").Bar("m1", 40, 62, Green, "2 copies").
		Step(3, "m1", 70, Red, "").Bar("m1", 73, 100, Red, "OK, on 1 copy").
		Bar("m2", 6, 29, Green, "3 copies").Bar("m2", 40, 62, Green, "2 copies").Step(4, "m2", 70, Gray, "").Bar("m2", 73, 100, Gray, "refused")
}

func l4Zones() *Fig {
	return NewMap("l4-zones", "A consumer that reads from leaders fetches two of three partitions from other zones; with follower fetching it reads from its own zone",
		"# Reads from the leaders", "a=zone a", "b=zone b", "c=zone c",
		"# Reads from the nearest replica", "a2=zone a", "b2=zone b", "c2=zone c").
		Bar("a", 0, 16, Blue, "P0 leader").Bar("a", 17, 25, Gray, "P1").Bar("a", 26, 34, Gray, "P2").Bar("a", 72, 90, Orange, "consumer").
		Bar("b", 0, 8, Gray, "P0").Bar("b", 9, 25, Blue, "P1 leader").Bar("b", 26, 34, Gray, "P2").
		Bar("c", 0, 8, Gray, "P0").Bar("c", 9, 17, Gray, "P1").Bar("c", 18, 34, Blue, "P2 leader").
		Step(1, "a", 39, Green, "").Flow("a", 43, 70, Green, "P0").
		Step(2, "b", 39, Red, "").Arrow("b", 43, "a", 76, Red).Note("b", 64, "=P1, P2: billed").Arrow("c", 38, "a", 84, Red).
		Bar("a2", 0, 16, Blue, "P0 leader").Bar("a2", 17, 25, Green, "P1").Bar("a2", 26, 34, Green, "P2").Bar("a2", 72, 90, Orange, "consumer").
		Bar("b2", 0, 8, Gray, "P0").Bar("b2", 9, 25, Blue, "P1 leader").Bar("b2", 26, 34, Gray, "P2").
		Bar("c2", 0, 8, Gray, "P0").Bar("c2", 9, 17, Gray, "P1").Bar("c2", 18, 34, Blue, "P2 leader").
		Step(3, "a2", 39, Green, "").Flow("a2", 43, 70, Green, "P0, P1, P2").
		Step(4, "b2", 39, Gray, "=followers still copy from other zones")
}
