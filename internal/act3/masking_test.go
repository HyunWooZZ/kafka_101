package act3

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestFindPII(t *testing.T) {
	for n := range 500 {
		for kind, v := range map[string]string{"email address": Email(n), "phone number": Phone(n), "real name": RealName(n)} {
			// Avro puts a length byte right before a string: any byte, letters included.
			for _, before := range []string{"", "0", "a", "\x2e", "\x00\x01"} {
				if got := FindPII([]byte(before + v + "\x02")); got != kind {
					t.Fatalf("FindPII(%q) = %q, want %q", before+v, got, kind)
				}
			}
		}
	}
	h := sha256.Sum256([]byte(Email(1)))
	for _, clean := range []string{"", "********", "p1234", "KR", "premium", hex.EncodeToString(h[:]), "1766570000123"} {
		if got := FindPII([]byte(clean)); got != "" {
			t.Errorf("FindPII(%q) = %q, want nothing", clean, got)
		}
	}
	if FindPII([]byte(Email(7)[:12])) == "" {
		t.Error("an address cut before the @ still names the person")
	}
}

func TestPIIRows(t *testing.T) {
	n, cols := PIIRows([]map[string]string{
		{"player_id": "p1", "email": "ab12", "phone": Phone(1)},
		{"player_id": "p2", "email": Email(2), "phone": Phone(2)},
		{"player_id": "p3", "email": "cd34", "phone": ""},
	})
	if n != 2 || len(cols) != 2 || cols[0] != "email" || cols[1] != "phone" {
		t.Fatalf("PIIRows = %d %v, want 2 rows in email and phone", n, cols)
	}
}

func TestCheckPseudonyms(t *testing.T) {
	// p1 and p2 are one person's accounts.
	emails := map[string]string{"p1": Email(1), "p2": Email(1), "p3": Email(3)}
	plain := func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
	cases := []struct {
		name              string
		pseudonyms        map[string]string
		broken, guessable int
	}{
		{"salted hash", map[string]string{"p1": "aa", "p2": "aa", "p3": "bb"}, 0, 0},
		{"plain hash", map[string]string{"p1": plain(Email(1)), "p2": plain(Email(1)), "p3": plain(Email(3))}, 0, 3},
		{"raw", emails, 3, 0},
		{"the same stars for everyone", map[string]string{"p1": "***", "p2": "***", "p3": "***"}, 3, 0},
		{"emptied", map[string]string{"p1": "", "p2": "", "p3": ""}, 3, 0},
		{"random per row", map[string]string{"p1": "x1", "p2": "x2", "p3": "x3"}, 2, 0},
		{"missing column", nil, 3, 0},
	}
	for _, c := range cases {
		if got := CheckPseudonyms(emails, c.pseudonyms); got.Broken != c.broken || got.Guessable != c.guessable {
			t.Errorf("%s: broken %d guessable %d (%v), want %d and %d", c.name, got.Broken, got.Guessable, got.Sample, c.broken, c.guessable)
		}
	}
}

func TestWeakSalt(t *testing.T) {
	for setting, want := range map[string]bool{
		"column.mask.hash.SHA-256.with.salt.CzQMA0cB5K":          true, // the documentation's
		"column.mask.hash.v2.SHA-256.with.salt.abc":              true,
		"column.mask.hash.v2.SHA-256.with.salt.r7Qm2ZtV9xKc41Lw": false,
		"column.mask.with.8.chars":                               false,
		"column.exclude.list":                                    false,
	} {
		if got := WeakSalt(setting); got != want {
			t.Errorf("WeakSalt(%s) = %v", setting, got)
		}
	}
}
