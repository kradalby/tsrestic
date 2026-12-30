// Package authz decides from the capabilities of a caller what it may do with
// which repositories.
package authz

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"tailscale.com/tailcfg"
	"tailscale.com/tailcfg/peercap"
)

// Action is what a caller wants to do. None implies another.
type Action string

const (
	// Read fetches and lists objects.
	Read Action = "read"
	// Append adds objects, and removes locks.
	Append Action = "append"
	// Prune starts the prune that the server has configured.
	Prune Action = "prune"
)

var (
	// ErrNotGranted means that no grant allows the action on the repository.
	ErrNotGranted = errors.New("action on the repository is not granted")
	// ErrMalformed means that a grant cannot be understood.
	ErrMalformed = errors.New("malformed capability value")
)

// grant is one value of the capability. It allows each action on every
// repository that a pattern matches.
type grant struct {
	Action []Action `json:"action"`
	Repo   []string `json:"repo"`
}

// Check returns nil if the grants allow action on repo, which is
// "<store>/<repo>". Values add up, but one that this build does not fully
// understand denies everything, because it may be a restriction.
func Check(caps tailcfg.PeerCapMap, name peercap.Cap, action Action, repo string) error {
	granted := false

	for _, raw := range caps[name] {
		g, err := decode(raw)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrMalformed, err)
		}

		granted = granted || slices.Contains(g.Action, action) && slices.ContainsFunc(g.Repo, func(pattern string) bool {
			ok, _ := path.Match(pattern, repo) // decode refused the bad ones

			return ok
		})
	}

	if !granted {
		return ErrNotGranted
	}

	return nil
}

// decode reads one value. encoding/json/v2 also refuses repeated and wrongly
// cased members, which v1 accepts.
func decode(raw tailcfg.RawMessage) (grant, error) {
	var g grant
	if err := json.Unmarshal([]byte(raw), &g, json.RejectUnknownMembers(true)); err != nil {
		return g, err
	}

	if g.Action == nil || g.Repo == nil {
		return g, errors.New("action or repo is missing")
	}

	for _, a := range g.Action {
		if a != Read && a != Append && a != Prune {
			return g, fmt.Errorf("unknown action %q", a)
		}
	}

	for _, pattern := range g.Repo {
		// "*" stays inside one part, so another count matches nothing.
		if strings.Count(pattern, "/") != 1 {
			return g, fmt.Errorf("repo %q is not <store>/<repo>", pattern)
		}

		if _, err := path.Match(pattern, ""); err != nil {
			return g, fmt.Errorf("repo %q: %w", pattern, err)
		}
	}

	return g, nil
}
