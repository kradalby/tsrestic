// Package config loads and checks the configuration. What it lets through is
// what the rest of tsrestic trusts, so anything doubtful fails startup.
package config

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/v2"
	"github.com/tailscale/hujson"
)

// ErrInvalid is wrapped by every complaint about the content of a
// configuration.
var ErrInvalid = errors.New("invalid configuration")

const (
	envPrefix  = "TSRESTIC_"
	keepWithin = "--keep-within"
)

// Config is the whole configuration.
type Config struct {
	// StateDir holds the tsnet state of each tailnet.
	StateDir string `koanf:"state_dir"`
	// RcloneConfig is the configuration file of rclone, which writes renewed
	// logins back to it.
	RcloneConfig string `koanf:"rclone_config"`
	// LoginTokenFiles has a file with a personal login token of Jottacloud for
	// sections of RcloneConfig. They are read at every start, and used once.
	LoginTokenFiles map[string]string   `koanf:"login_token_files"`
	Tailnets        map[string]*Tailnet `koanf:"tailnets"`
}

// Tailnet is one tsnet node, with the stores that its callers can reach. Whoever
// writes the grants of a tailnet decides about these stores and no others.
type Tailnet struct {
	Hostname string `koanf:"hostname"`
	// ControlURL is empty for Tailscale SaaS.
	ControlURL string `koanf:"control_url"`
	// AuthKeyFile is read at every start, and used only for the first login.
	AuthKeyFile string `koanf:"auth_key_file"`
	Cap         string `koanf:"cap"`
	Ops         bool   `koanf:"ops"`
	// PruneHTTPS refuses the password of a prune over plain HTTP. It is on unless
	// the file says otherwise.
	PruneHTTPS bool              `koanf:"prune_https"`
	Stores     map[string]*Store `koanf:"stores"`
}

// Store is a place for repositories. It has one of the two.
type Store struct {
	// Path is a directory with one directory per repository.
	Path string `koanf:"path"`
	// Rclone is a section of RcloneConfig with a colon, and a folder if not all
	// of it is meant.
	Rclone string `koanf:"rclone"`
	// Prune has the repositories that a client may ask to prune.
	Prune map[string]*Prune `koanf:"prune"`
}

// Prune says how to prune a repository. Clients have no say in it.
type Prune struct {
	// Keep are the arguments for restic that say which snapshots stay.
	Keep []string `koanf:"keep"`
}

// Load reads the HuJSON file at path. TSRESTIC_* variables override its top
// level.
func Load(path string) (*Config, error) {
	text, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading configuration: %w", err)
	}

	var values map[string]any

	text, err = hujson.Standardize(text)
	if err == nil {
		// Unlike v1 it refuses repeated members, of which one would get lost.
		err = json.Unmarshal(text, &values)
	}

	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, path, err)
	}

	// Names have dots, but never a slash.
	const delim = "/"

	k := koanf.New(delim)
	if err := k.Load(confmap.Provider(values, ""), nil); err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	if err := k.Load(env.Provider(delim, env.Opt{
		Prefix: envPrefix,
		TransformFunc: func(key, value string) (string, any) {
			return strings.ToLower(strings.TrimPrefix(key, envPrefix)), value
		},
	}), nil); err != nil {
		return nil, fmt.Errorf("reading environment: %w", err)
	}

	cfg := Config{StateDir: "/var/lib/tsrestic"}

	err = k.UnmarshalWithConf("", &cfg, koanf.UnmarshalConf{DecoderConfig: &mapstructure.DecoderConfig{
		// A misspelled key must not pass for one that is not set.
		ErrorUnused: true,
		MatchName:   func(key, field string) bool { return key == field },
	}})
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, path, err)
	}

	for name, t := range cfg.Tailnets {
		// A null must not turn it off.
		if t != nil && k.Get("tailnets"+delim+name+delim+"prune_https") == nil {
			t.PruneHTTPS = true
		}
	}

	if err := cfg.check(); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalid, path, err)
	}

	return &cfg, nil
}

var (
	// nameRE has no upper case. Jotta and some disks ignore it, and one repository
	// must not have two names, each with a hold and rules of its own.
	nameRE     = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,127}$`)
	hostnameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	folderRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$`)
	sectionRE  = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	// countRE has no --keep-last: a client could push out every good snapshot
	// with a few new ones.
	countRE = regexp.MustCompile(`^--keep-(hourly|daily|weekly|monthly|yearly)=[0-9]{1,5}$`)
	// withinRE has each unit once, because restic takes the last of two.
	withinRE = regexp.MustCompile(`^--keep-within(?:-(?:hourly|daily|weekly|monthly|yearly))?=([0-9]{1,5}y)?([0-9]{1,5}m)?([0-9]{1,5}d)?([0-9]{1,5}h)?$`)

	reserved = []string{"config", "data", "index", "keys", "locks", "snapshots", "metrics", "debug"}
)

// ValidName says whether a tailnet, a store or a repository may have the name.
func ValidName(name string) bool {
	return nameRE.MatchString(name) && !slices.Contains(reserved, name)
}

func (c *Config) check() error {
	if len(c.Tailnets) == 0 {
		return errors.New("no tailnet")
	}

	if !filepath.IsAbs(c.StateDir) {
		return errors.New("state_dir must be absolute")
	}

	if c.RcloneConfig != "" && !filepath.IsAbs(c.RcloneConfig) {
		return errors.New("rclone_config must be absolute")
	}

	type root struct{ name, path string }

	var disk, cloud []root

	for name, t := range c.Tailnets {
		switch {
		case !ValidName(name):
			return fmt.Errorf("tailnet name %q", name)
		case t == nil || t.Cap == "":
			return fmt.Errorf("tailnet %s: no cap", name)
		case !hostnameRE.MatchString(t.Hostname):
			return fmt.Errorf("tailnet %s: hostname %q", name, t.Hostname)
		}

		for store, s := range t.Stores {
			full := name + "/" + store

			switch {
			case !ValidName(store):
				return fmt.Errorf("store name %q", full)
			case s == nil || (s.Path == "") == (s.Rclone == ""):
				return fmt.Errorf("store %s: needs either path or rclone", full)
			case s.Rclone != "":
				section, folder, colon := strings.Cut(s.Rclone, ":")
				// A connection string would be the way around rclone_config.
				if !colon || !sectionRE.MatchString(section) || folder != "" && !folderRE.MatchString(folder) {
					return fmt.Errorf("store %s: rclone %q is not <section>:[<folder>]", full, s.Rclone)
				}

				// Jotta ignores case.
				cloud = append(cloud, root{full, strings.TrimSuffix(section+"/"+strings.ToLower(folder), "/")})
			case !filepath.IsAbs(s.Path):
				return fmt.Errorf("store %s: path %q is not absolute", full, s.Path)
			default:
				path, err := resolve(s.Path)
				if err != nil {
					return fmt.Errorf("store %s: %w", full, err)
				}

				disk = append(disk, root{full, path})
			}
		}
	}

	if (len(cloud) > 0) != (c.RcloneConfig != "") {
		return errors.New("rclone_config goes with a store that has rclone")
	}

	for section := range c.LoginTokenFiles {
		if !slices.ContainsFunc(cloud, func(r root) bool { return within(r.path, section) }) {
			return fmt.Errorf("login_token_files has %q, which no store uses", section)
		}
	}

	for _, roots := range [][]root{disk, cloud} {
		for i, a := range roots {
			for _, b := range roots[i+1:] {
				if within(a.path, b.path) || within(b.path, a.path) {
					return fmt.Errorf("stores %s and %s share storage", a.name, b.name)
				}
			}
		}
	}

	return c.checkPrune()
}

func (c *Config) checkPrune() error {
	for name, t := range c.Tailnets {
		for store, s := range t.Stores {
			for repo, p := range s.Prune {
				if err := p.check(repo); err != nil {
					return fmt.Errorf("prune of %s/%s/%s: %w", name, store, repo, err)
				}
			}
		}
	}

	return nil
}

func (p *Prune) check(repo string) error {
	switch {
	case !ValidName(repo):
		return errors.New("not a name of a repository")
	case p == nil || len(p.Keep) == 0:
		return errors.New("no --keep-* rule")
	}

	names := map[string]bool{}

	for _, rule := range p.Keep {
		name, value, _ := strings.Cut(rule, "=")
		units := withinRE.FindStringSubmatch(rule)

		switch {
		case value == "" || units == nil && !countRE.MatchString(rule):
			return fmt.Errorf("%q is not a rule by time, like --keep-daily=7 or --keep-within=1y5m14d12h", rule)
		case names[name]:
			return fmt.Errorf("two rules %s, of which restic takes the last", name)
		case name == keepWithin && !aWeek(units[1:]):
			return fmt.Errorf("%s is less than 7 days", rule)
		}

		names[name] = true
	}

	// A client can fill every count with new snapshots, and so push out the good
	// ones. Only this rule keeps all.
	if !names[keepWithin] {
		return errors.New("no " + keepWithin)
	}

	return nil
}

// aWeek says whether years, months, days and hours are at least 7 days. The
// shortest month is longer, so nobody has to know how long one is.
func aWeek(units []string) bool {
	var n [4]int
	for i, unit := range units {
		n[i], _ = strconv.Atoi(strings.TrimRight(unit, "ymdh")) // empty is 0
	}

	return n[0] > 0 || n[1] > 0 || n[2]*24+n[3] >= 7*24
}

func within(path, dir string) bool {
	return path == dir || strings.HasPrefix(path, strings.TrimSuffix(dir, "/")+"/")
}

// resolve follows the symlinks of path. What does not exist, because the
// disk is not mounted, stays as it is written: one missing store must not stop
// the others.
func resolve(path string) (string, error) {
	path = filepath.Clean(path)

	target, err := filepath.EvalSymlinks(path)
	if !errors.Is(err, os.ErrNotExist) {
		return target, err
	}

	// A dangling link would hide where the store really is.
	if _, err := os.Lstat(path); err == nil {
		return "", fmt.Errorf("%s points nowhere", path)
	}

	parent, err := resolve(filepath.Dir(path))

	return filepath.Join(parent, filepath.Base(path)), err
}
