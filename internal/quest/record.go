package quest

import (
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// ErrNothingToSave reports that the record has no changes since the last save.
var ErrNothingToSave = errors.New("nothing new in the record since the last save")

// SaveRecord commits RecordDir, and only RecordDir, even though it is
// git-ignored, and returns the new commit's short hash. Other changes the
// learner has staged stay staged and out of this commit.
func SaveRecord(root, message string) (string, error) {
	dir := filepath.Join(root, RecordDir)
	if _, err := git(root, "add", "--force", "--", dir); err != nil {
		return "", err
	}
	if _, err := git(root, "diff", "--cached", "--quiet", "--", dir); err == nil {
		return "", ErrNothingToSave
	}
	if _, err := git(root, "commit", "--quiet", "-m", message, "--", dir); err != nil {
		return "", err
	}
	return git(root, "rev-parse", "--short", "HEAD")
}

func git(root string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out)), nil
}
