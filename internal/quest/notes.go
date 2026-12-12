package quest

import (
	"bufio"
	"os"
	"strings"
)

// readNotes splits NOTES.md into sections keyed by their "## " heading.
// Lines starting with ">" are prompts from the template and HTML comments are
// hints, so neither counts as the learner's writing.
func readNotes(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sections := map[string]string{}
	var cur string
	var b strings.Builder
	inComment := false
	flush := func() {
		if cur != "" {
			sections[cur] = strings.TrimSpace(b.String())
		}
		b.Reset()
	}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		t := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(t, "## "):
			flush()
			cur = strings.TrimSpace(strings.TrimPrefix(t, "## "))
			continue
		case inComment:
			if strings.Contains(t, "-->") {
				inComment = false
			}
			continue
		case strings.HasPrefix(t, "<!--"):
			inComment = !strings.Contains(t, "-->")
			continue
		case strings.HasPrefix(t, ">"):
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	flush()
	return sections, sc.Err()
}

// missingSections returns the headings among want that are absent or empty.
func missingSections(path string, want []string) ([]string, error) {
	if len(want) == 0 {
		return nil, nil
	}
	sections, err := readNotes(path)
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, h := range want {
		if sections[h] == "" {
			missing = append(missing, h)
		}
	}
	return missing, nil
}
