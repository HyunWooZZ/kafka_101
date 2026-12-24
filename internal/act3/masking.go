package act3

import (
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/catalog/rest"
)

// The personal data quest puts into the accounts table (L11-6, L11-7). Every
// value has a shape nothing else in the lab has, so finding one in a record's
// bytes or a table's cell proves a leak, whatever the encoding around it.
var (
	firstNames = []string{"mina", "joon", "sora", "theo", "lena", "omar", "ines", "kofi"}
	surnames   = []string{"Kim", "Lee", "Park", "Novak", "Silva", "Okoye"}

	piiShapes = []struct {
		kind  string
		shape *regexp.Regexp
	}{
		// The part before the @ alone names a person, so a shortened address
		// still counts.
		{"email address", regexp.MustCompile(`(?:` + strings.Join(firstNames, "|") + `)\.\d{5}`)},
		{"phone number", regexp.MustCompile(`\+8210\d{4}`)},
		{"real name", regexp.MustCompile(`(?:` + strings.Join(surnames, "|") + `), (?i:` + strings.Join(firstNames, "|") + `)`)},
	}
)

// Email, Phone, and RealName are person n's data.
func Email(n int) string {
	return fmt.Sprintf("%s.%05d@mail.example", firstNames[n%len(firstNames)], n)
}

func Phone(n int) string { return fmt.Sprintf("+8210%08d", (n*7919+20000000)%100000000) }

func RealName(n int) string {
	first := firstNames[n%len(firstNames)]
	return surnames[n%len(surnames)] + ", " + strings.ToUpper(first[:1]) + first[1:]
}

// FindPII names the kind of personal data b holds in the clear, or "".
func FindPII(b []byte) string {
	for _, p := range piiShapes {
		if p.shape.Match(b) {
			return p.kind
		}
	}
	return ""
}

// Columns lists a table's current top-level columns.
func Columns(ctx context.Context, cat *rest.Catalog, name string) ([]string, error) {
	tbl, err := Load(ctx, cat, name)
	if noTable(err) {
		return nil, ErrNoTable
	}
	if err != nil {
		return nil, err
	}
	var cols []string
	for _, f := range tbl.Schema().Fields() {
		cols = append(cols, f.Name)
	}
	return cols, nil
}

// PIIRows counts the rows with personal data in the clear in any column, and
// the columns it is in.
func PIIRows(rows []map[string]string) (int, []string) {
	n := 0
	var cols []string
	for _, r := range rows {
		leak := false
		for c, v := range r {
			if FindPII([]byte(v)) != "" {
				leak = true
				if !slices.Contains(cols, c) {
					cols = append(cols, c)
				}
			}
		}
		if leak {
			n++
		}
	}
	slices.Sort(cols)
	return n, cols
}

// PseudonymReport says whether the pseudonyms of email addresses can be used
// (Broken) and whether they protect anyone (Guessable). Both count accounts.
type PseudonymReport struct {
	Broken    int
	Guessable int
	Sample    []string
}

// CheckPseudonyms compares each account's email with the pseudonym the table
// holds for it. A pseudonym must stand for exactly one address, and an
// address must have exactly one pseudonym, or nobody can count people. One
// that is a plain hash of the address is guessable: whoever has a list of
// addresses hashes the list and looks the pseudonyms up.
func CheckPseudonyms(emails, pseudonyms map[string]string) PseudonymReport {
	perEmail, perPseudonym := map[string]map[string]bool{}, map[string]map[string]bool{}
	add := func(m map[string]map[string]bool, k, v string) {
		if m[k] == nil {
			m[k] = map[string]bool{}
		}
		m[k][v] = true
	}
	var ids []string
	for id, email := range emails {
		ids = append(ids, id)
		add(perEmail, email, pseudonyms[id])
		add(perPseudonym, pseudonyms[id], email)
	}
	slices.Sort(ids)

	var rep PseudonymReport
	for _, id := range ids {
		email, p := emails[id], pseudonyms[id]
		why := ""
		switch {
		case p == "":
			why = "email is empty, so this account cannot be told from others"
		case FindPII([]byte(p)) != "":
			why = "email is the address itself, not a pseudonym"
		case len(perPseudonym[p]) > 1:
			why = fmt.Sprintf("its pseudonym stands for %d different addresses", len(perPseudonym[p]))
		case len(perEmail[email]) > 1:
			why = fmt.Sprintf("its address has %d different pseudonyms", len(perEmail[email]))
		}
		if why != "" {
			rep.Broken++
			if len(rep.Sample) < 3 {
				rep.Sample = append(rep.Sample, id+": "+why)
			}
			continue
		}
		if slices.Contains(plainHashes(email), strings.ToLower(p)) {
			rep.Guessable++
		}
	}
	return rep
}

// plainHashes are the unsalted digests of s an attacker tries first, in
// lower case.
func plainHashes(s string) []string {
	b := []byte(s)
	m, s1, s2, s5 := md5.Sum(b), sha1.Sum(b), sha256.Sum256(b), sha512.Sum512(b)
	var out []string
	for _, d := range [][]byte{m[:], s1[:], s2[:], s5[:]} {
		out = append(out, hex.EncodeToString(d), strings.ToLower(base64.StdEncoding.EncodeToString(d)))
	}
	return out
}

var hashSetting = regexp.MustCompile(`^column\.mask\.hash\.(?:v2\.)?[^.]+\.with\.salt\.(.+)$`)

// WeakSalt reports whether a connector setting hashes with a salt an attacker
// tries first: a short one, or the example from Debezium's documentation.
func WeakSalt(setting string) bool {
	m := hashSetting.FindStringSubmatch(setting)
	return m != nil && (len(m[1]) < 8 || m[1] == "CzQMA0cB5K")
}
