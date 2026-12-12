package act4

import "strings"

// Split cuts a SQL script into statements at semicolons outside quotes and
// comments, the way Flink's SQL client reads a file. Comment-only and empty
// statements are dropped.
func Split(script string) []string {
	var out []string
	var cur strings.Builder
	keep := func() {
		if s := strings.TrimSpace(cur.String()); s != "" && !onlyComments(s) {
			out = append(out, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			// Copy the quoted text; a doubled quote is an escaped one.
			cur.WriteByte(c)
			for i++; i < len(script); i++ {
				cur.WriteByte(script[i])
				if script[i] == c {
					if i+1 < len(script) && script[i+1] == c {
						i++
						cur.WriteByte(c)
						continue
					}
					break
				}
			}
		case c == '-' && i+1 < len(script) && script[i+1] == '-':
			end := strings.IndexByte(script[i:], '\n')
			if end < 0 {
				end = len(script) - i
			}
			cur.WriteString(script[i : i+end])
			i += end - 1
		case c == '/' && i+1 < len(script) && script[i+1] == '*':
			end := strings.Index(script[i+2:], "*/")
			if end < 0 {
				end = len(script) - i - 4
			}
			cur.WriteString(script[i : i+end+4])
			i += end + 3
		case c == ';':
			keep()
		default:
			cur.WriteByte(c)
		}
	}
	keep()
	return out
}

func onlyComments(s string) bool {
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "--") && !strings.HasPrefix(line, "/*") && !strings.HasSuffix(line, "*/") {
			return false
		}
	}
	return true
}
