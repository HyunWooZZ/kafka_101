package figures

func l2Send() *Fig {
	return New("l2-send", "send returns before the record leaves the program; only the callback says that it arrived",
		"# The program waits for the callback", "c=your code", "b=client buffer", "l=leader broker",
		"# The program ends first", "c2=your code", "b2=client buffer", "l2=leader broker").
		Step(1, "c", 3, Blue, ">send() returns at once").Arrow("c", 3, "b", 7, Blue).
		Bar("b", 7, 38, Gray, "waits for a full batch").
		Arrow("b", 38, "l", 44, Blue).Step(2, "l", 46, Blue, "_writes and replicates").
		Arrow("l", 48, "c", 72, Green).Step(3, "c", 74, Green, ">callback: it arrived").
		Step(4, "c2", 3, Blue, ">send()").Arrow("c2", 3, "b2", 7, Blue).
		Bar("b2", 7, 28, Gray, "waits").Crash("c2", 32, ">main() ends").Crash("b2", 32, ">buffer is gone").
		Step(5, "l2", 46, Red, "_never sees the record")
}

func l2Acks() *Fig {
	return New("l2-acks", "With acks=1 the leader can die after the ack and before the followers copy the record; with acks=all the ack waits for the copy",
		"# acks=1", "p=producer", "l=leader", "f=follower",
		"# acks=all", "p2=producer", "l2=leader", "f2=follower").
		Step(1, "p", 3, Blue, ">sends record 7").Arrow("p", 3, "l", 9, Blue).
		Bar("l", 9, 22, Blue, "writes 7").Arrow("l", 22, "p", 30, Red).Step(2, "p", 32, Red, ">ack: \"it is safe\"").
		Crash("l", 40, ">crash").Lost("l", 26, "f", 50).
		Step(3, "f", 70, Red, "_new leader, without record 7").
		Step(4, "p2", 3, Blue, ">sends record 7").Arrow("p2", 3, "l2", 9, Blue).
		Bar("l2", 9, 22, Blue, "writes 7").Arrow("l2", 22, "f2", 32, Blue).Bar("f2", 32, 46, Green, "copies 7").
		Arrow("f2", 46, "l2", 52, Green).Arrow("l2", 54, "p2", 60, Green).Step(5, "p2", 62, Green, ">ack").
		Crash("l2", 72, ">crash").Step(6, "f2", 82, Green, "_new leader, has 7")
}

func l2Retry() *Fig {
	return New("l2-retry", "The ack gets lost, the producer retries, and the leader writes the record twice unless it can recognize the batch",
		"# Without idempotence", "p=producer", "l=leader",
		"# With idempotence", "p2=producer", "l2=leader").
		Step(1, "p", 3, Blue, ">sends the batch").Arrow("p", 3, "l", 9, Blue).
		Bar("l", 9, 26, Blue, "writes it").Lost("l", 26, "p", 40).Note("p", 40, "the ack is lost").
		Step(2, "p", 56, Blue, ">no answer: sends it again").Arrow("p", 56, "l", 62, Blue).
		Step(3, "l", 64, Red, "_>writes it a second time").
		Step(4, "p2", 3, Blue, ">sends batch number 7").Arrow("p2", 3, "l2", 9, Blue).
		Bar("l2", 9, 26, Blue, "writes no. 7").Lost("l2", 26, "p2", 40).Note("p2", 40, "the ack is lost").
		Step(5, "p2", 56, Blue, ">sends number 7 again").Arrow("p2", 56, "l2", 62, Blue).
		Step(6, "l2", 64, Green, "_>has 7 already: only answers").Arrow("l2", 66, "p2", 86, Green)
}

func l2HotKey() *Fig {
	return NewMap("l2-hot-key", "One key with most of the traffic makes one partition hot; more partitions do not split it, a smaller unit does",
		"# Key: the player. One star makes a third of the traffic", "a0=partition 0", "a1=partition 1", "a2=partition 2",
		"# Twice the partitions", "b0=partitions 0, 3", "b1=partition 1", "b2=partitions 2, 4, 5",
		"# Key: something smaller, such as a session", "c0=partition 0", "c1=partition 1", "c2=partition 2").
		Bar("a0", 0, 34, Blue, "many players").Bar("a1", 0, 30, Red, "the star").Bar("a1", 30, 56, Blue, "many players").Step(1, "a1", 61, Red, "=one consumer reads it all").Bar("a2", 0, 34, Blue, "many players").
		Bar("b0", 0, 17, Blue, "").Bar("b0", 19, 36, Blue, "").Bar("b1", 0, 30, Red, "the star").Bar("b1", 30, 46, Blue, "").Step(2, "b1", 61, Red, "=still in one piece").
		Bar("b2", 0, 16, Blue, "").Bar("b2", 18, 34, Blue, "").Bar("b2", 36, 52, Blue, "").
		Bar("c0", 0, 44, Blue, "sessions").Bar("c1", 0, 45, Blue, "sessions").Bar("c2", 0, 43, Blue, "sessions").Step(3, "c1", 50, Green, "=even; in order within one session")
}
