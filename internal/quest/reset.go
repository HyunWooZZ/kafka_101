package quest

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Reset restores a level's files to the last commit, after copying the
// current files to .quest/backup/ so nothing is lost by accident. NOTES.md is
// kept unless withNotes is true: predictions are worth keeping even when the
// code is thrown away. Files the learner added are left alone.
func Reset(root string, l *Level, withNotes bool) (backup string, err error) {
	rel, err := filepath.Rel(root, l.dir)
	if err != nil {
		return "", err
	}
	backup = filepath.Join(root, ".quest", "backup", fmt.Sprintf("%s-%s", l.ID, time.Now().Format("20060102-150405.000")))
	if err := copyDir(l.dir, backup); err != nil {
		return "", fmt.Errorf("backup: %w", err)
	}

	args := []string{"restore", "--source=HEAD", "--worktree", "--", rel}
	if !withNotes {
		args = append(args, ":(exclude)"+filepath.ToSlash(filepath.Join(rel, l.Notes)))
	}
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		return backup, fmt.Errorf("git %v: %v\n%s", args, err, out)
	}
	return backup, nil
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0o644)
	})
}

// FindLevel returns the level with the given ID (e.g. "L2").
func FindLevel(levels []*Level, id string) (*Level, error) {
	for _, l := range levels {
		if strings.EqualFold(l.ID, id) {
			return l, nil
		}
	}
	return nil, fmt.Errorf("no level %q (see `quest status`)", id)
}
