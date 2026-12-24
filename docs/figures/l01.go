package figures

func l1KeyPartition() *Fig {
	return NewMap("l1-key-partition", "Records with one key always go to one partition, in order; there is no order between partitions, and none for records without a key",
		"r=records sent", "p0=partition 0", "p1=partition 1", "p2=partition 2").
		Bar("r", 4, 18, Blue, "p42 login").Bar("r", 28, 42, Orange, "p7 login").Bar("r", 52, 68, Blue, "p42 logout").Bar("r", 78, 92, Gray, "no key").
		Arrow("r", 85, "p0", 85, Gray).Arrow("r", 11, "p1", 11, Blue).Arrow("r", 60, "p1", 60, Blue).Arrow("r", 35, "p2", 35, Orange).
		Bar("p1", 4, 18, Blue, "p42 login").Step(1, "p1", 23, Blue, "").Bar("p1", 52, 68, Blue, "p42 logout").Step(2, "p1", 73, Green, "=after the login").
		Bar("p2", 28, 42, Orange, "p7 login").Step(3, "p2", 47, Orange, "").
		Bar("p0", 78, 92, Gray, "no key").Step(4, "p0", 96, Red, "_<any partition")
}
