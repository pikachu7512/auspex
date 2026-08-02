package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// LocalPRs serves pull requests from JSON files (<Dir>/<number>.json, the
// PR type's format) instead of the GitHub API. The week-9 scenarios are
// local git branches exported this way (scenarios/make_prs.py), so the agent
// reads real diffs without a GitHub repo or token.
type LocalPRs struct {
	Dir string
}

// PullRequest reads PR number from Dir.
func (l LocalPRs) PullRequest(_ context.Context, number int) (PR, error) {
	b, err := os.ReadFile(filepath.Join(l.Dir, fmt.Sprintf("%d.json", number)))
	if errors.Is(err, fs.ErrNotExist) {
		return PR{}, fmt.Errorf("PR %d not found", number)
	}
	if err != nil {
		return PR{}, err
	}
	var pr PR
	if err := json.Unmarshal(b, &pr); err != nil {
		return PR{}, fmt.Errorf("PR %d: %w", number, err)
	}
	return pr, nil
}
