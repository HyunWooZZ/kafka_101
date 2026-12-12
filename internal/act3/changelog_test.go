package act3

import "testing"

func TestLatestAndDiff(t *testing.T) {
	rows := []map[string]string{
		{"player_id": "p1", "coins": "100", "__lsn": "10", "__deleted": "false"},
		{"player_id": "p1", "coins": "105", "__lsn": "20", "__deleted": "false"},
		{"player_id": "p2", "coins": "100", "__lsn": "10", "__deleted": "false"},
		{"player_id": "p2", "coins": "", "__lsn": "30", "__deleted": "true"},
		{"player_id": "p3", "coins": "7", "__lsn": "40", "__deleted": "false"},
	}
	got, err := Latest(rows, "player_id")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["p1"]["coins"] != "105" || got["p3"]["coins"] != "7" {
		t.Fatalf("Latest = %v", got)
	}
	want := map[string]map[string]string{
		"p1": {"coins": "105"},
		"p3": {"coins": "8"},
		"p4": {"coins": "1"},
	}
	n, sample := Diff(want, got, []string{"coins"})
	if n != 2 || len(sample) != 2 {
		t.Fatalf("Diff = %d %v, want p3 (wrong coins) and p4 (missing)", n, sample)
	}
}

func TestLatestNeedsLSN(t *testing.T) {
	if _, err := Latest([]map[string]string{{"player_id": "p1"}}, "player_id"); err == nil {
		t.Fatal("a row without __lsn must fail")
	}
}

// The same vectors are in levels/L11-follow-the-database's PaymentsTest.
func TestDeclined(t *testing.T) {
	for id, want := range map[string]bool{"51-0000000012": false, "1-0000000001": true, "7-0000000042": false} {
		if got := Declined(id, 0.1); got != want {
			t.Errorf("Declined(%s) = %v", id, got)
		}
	}
	n := 0
	for i := 0; i < 10000; i++ {
		if Declined(string(rune('a'+i%26))+string(rune(i)), 0.1) {
			n++
		}
	}
	if n < 700 || n > 1300 {
		t.Errorf("%d of 10000 declined at 0.1", n)
	}
}
