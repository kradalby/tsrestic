package config

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
)

func load(t *testing.T, text string) (*Config, error) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.hujson")
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))

	return Load(path)
}

const example = `
// Written by hand, so with all that HuJSON adds.
{
  "local_socket":  "/run/tsrestic/local.sock",
  "rclone_config": "/var/lib/tsrestic/rclone.conf", // must be writable
  "login_token_files": { "Jotta": "/run/credentials/tsrestic.service/jotta-Jotta" },
  "tailnets": {
    "home": {
      "hostname": "restic-tjoda",
      "auth_key_file": "/run/credentials/tsrestic.service/tskey-home",
      "cap": "example.com/cap/tsrestic",
      "ops": true,
      "stores": {
        "tjoda": { "path": "/nowhere/restic" },
        "jotta": { "rclone": "Jotta:" },
      },
    },
    /* The same name on another control plane. */
    "other": {
      "hostname": "restic-tjoda",
      "control_url": "https://headscale.example.com",
      "cap": "example.org/cap/tsrestic",
      "stores": { "tjoda": { "path": "/nowhere/restic-other" } },
    },
  },
}
`

// generated is the example as builtins.toJSON writes it.
const generated = `{"local_socket":"/run/tsrestic/local.sock","login_token_files":{"Jotta":"/run/credentials/tsrestic.service/jotta-Jotta"},"rclone_config":"/var/lib/tsrestic/rclone.conf","tailnets":{` +
	`"home":{"auth_key_file":"/run/credentials/tsrestic.service/tskey-home","cap":"example.com/cap/tsrestic","hostname":"restic-tjoda","ops":true,"stores":{"jotta":{"rclone":"Jotta:"},"tjoda":{"path":"/nowhere/restic"}}},` +
	`"other":{"cap":"example.org/cap/tsrestic","control_url":"https://headscale.example.com","hostname":"restic-tjoda","stores":{"tjoda":{"path":"/nowhere/restic-other"}}}}}`

func TestLoad(t *testing.T) {
	want := &Config{
		StateDir:     "/var/lib/tsrestic",
		LocalSocket:  "/run/tsrestic/local.sock",
		RcloneConfig: "/var/lib/tsrestic/rclone.conf",
		LoginTokenFiles: map[string]string{
			"Jotta": "/run/credentials/tsrestic.service/jotta-Jotta",
		},
		Tailnets: map[string]*Tailnet{
			"home": {
				Hostname:    "restic-tjoda",
				AuthKeyFile: "/run/credentials/tsrestic.service/tskey-home",
				Cap:         "example.com/cap/tsrestic",
				Ops:         true,
				Stores: map[string]*Store{
					"tjoda": {Path: "/nowhere/restic"},
					"jotta": {Rclone: "Jotta:"},
				},
			},
			"other": {
				Hostname:   "restic-tjoda",
				ControlURL: "https://headscale.example.com",
				Cap:        "example.org/cap/tsrestic",
				Stores:     map[string]*Store{"tjoda": {Path: "/nowhere/restic-other"}},
			},
		},
	}

	for _, text := range []string{example, generated} {
		got, err := load(t, text)
		require.NoError(t, err)
		require.Empty(t, cmp.Diff(want, got))
	}

	t.Setenv("TSRESTIC_STATE_DIR", "/state")
	t.Setenv("TSRESTIC_LOCAL_SOCKET", "/run/other.sock")

	want.StateDir, want.LocalSocket = "/state", "/run/other.sock"
	got, err := load(t, example)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(want, got))

	_, err = Load(filepath.Join(t.TempDir(), "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// stores is a configuration with a tailnet for each list. An entry is
// "<name> <root>", and a root with a colon is one of rclone.
func stores(t *testing.T, tailnets ...[]string) string {
	t.Helper()

	conf := map[string]any{}
	all := map[string]any{}

	for i, list := range tailnets {
		stores := map[string]any{}

		for _, entry := range list {
			name, root, _ := strings.Cut(entry, " ")

			key := "path"
			if strings.Contains(root, ":") {
				key = "rclone"
				conf["rclone_config"] = "/x"
			}

			stores[name] = map[string]any{key: root}
		}

		all[fmt.Sprintf("t%d", i)] = map[string]any{"hostname": "h", "cap": "c", "stores": stores}
	}

	conf["tailnets"] = all

	text, err := json.Marshal(conf)
	require.NoError(t, err)

	return string(text)
}

func TestValidName(t *testing.T) {
	for _, name := range []string{"a", "A.b_c-9", "main", "data2", "configs", strings.Repeat("a", 128)} {
		require.True(t, ValidName(name), name)
	}

	for _, name := range append(reserved,
		"", ".", "..", ".hidden", "-a", "a/b", "../a", "a b", "a\n", "æ", "a%2fb", `a\b`, strings.Repeat("a", 129),
	) {
		require.False(t, ValidName(name), name)
	}

	for _, name := range []string{"data", "a/b", "..", ""} {
		_, err := load(t, stores(t, []string{name + " /nowhere/x"}))
		require.ErrorIs(t, err, ErrInvalid, name)
	}
}

func TestSharedStorage(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "real/a"), 0o700))
	require.NoError(t, os.Symlink("real", filepath.Join(dir, "link")))
	require.NoError(t, os.Symlink("gone", filepath.Join(dir, "dangling")))

	for name, tt := range map[string]struct {
		roots []string
		ok    bool
	}{
		"siblings":              {roots: []string{dir + "/real/a", dir + "/real/ab"}, ok: true},
		"same":                  {roots: []string{dir + "/real/a", dir + "/real/a"}},
		"same, other spelling":  {roots: []string{dir + "/real/a", dir + "/x/..//real/a/"}},
		"nested":                {roots: []string{dir + "/real/a/data", dir + "/real/a"}},
		"in the root":           {roots: []string{"/", dir + "/real/a"}},
		"through a link":        {roots: []string{dir + "/real/a", dir + "/link/a"}},
		"link, not yet created": {roots: []string{dir + "/real/new", dir + "/link/new"}},
		"dangling link":         {roots: []string{dir + "/dangling", dir + "/real/a"}},
		"disk and remote":       {roots: []string{"/nowhere/a", "nowhere:a"}, ok: true},
		"remote siblings":       {roots: []string{"Jotta:x/a", "Jotta:x/ab"}, ok: true},
		"remote same":           {roots: []string{"Jotta:", "Jotta:"}},
		"remote other case":     {roots: []string{"Jotta:a", "Jotta:A"}},
		"remote nested":         {roots: []string{"Jotta:a", "Jotta:A/b"}},
		"remote whole":          {roots: []string{"Jotta:x/a", "Jotta:"}},
		"remote other section":  {roots: []string{"Jotta:x", "Other:x"}, ok: true},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := "a "+tt.roots[0], "b "+tt.roots[1]

			for _, text := range []string{stores(t, []string{a, b}), stores(t, []string{a}, []string{b})} {
				_, err := load(t, text)
				if tt.ok {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrInvalid)
				}
			}
		})
	}
}

func TestRefused(t *testing.T) {
	const (
		disk  = `{"tailnets": {"n": {"hostname": "n", "cap": "c", "stores": {"s": {"path": "/nowhere/a"}}}}}`
		cloud = `{"rclone_config": "/x", "tailnets": {"n": {"hostname": "n", "cap": "c", "stores": {"s": {"rclone": "Jotta:a"}}}}}`
	)

	for _, text := range []string{disk, cloud} {
		_, err := load(t, text)
		require.NoError(t, err)
	}

	for name, tt := range map[string]struct{ text, old, replacement string }{
		"empty":               {disk, disk, ""},
		"null":                {disk, disk, "null"},
		"cut off":             {disk, "}}}}}", "}}}}"},
		"no tailnet":          {disk, disk, "{}"},
		"tailnet name":        {disk, `"n": {`, `"..": {`},
		"tailnet is null":     {disk, disk, `{"tailnets": {"n": null}}`},
		"store is null":       {disk, `{"path": "/nowhere/a"}`, "null"},
		"unknown key":         {disk, `{"tailnets"`, `{"node": {}, "tailnets"`},
		"unknown in tailnet":  {disk, `"cap"`, `"identity": "fake", "cap"`},
		"unknown in store":    {disk, `"path"`, `"owner": "o", "path"`},
		"key in other case":   {disk, `"path"`, `"Path"`},
		"repeated key":        {disk, `"cap": "c"`, `"cap": "b", "cap": "c"`},
		"repeated store":      {disk, `"s": {`, `"s": {"path": "/nowhere/b"}, "s": {`},
		"not a string":        {disk, `"/nowhere/a"`, "1"},
		"no cap":              {disk, `"cap": "c",`, ""},
		"no hostname":         {disk, `"hostname": "n",`, ""},
		"hostname with a dot": {disk, `"hostname": "n"`, `"hostname": "a.b"`},
		"neither":             {disk, `"path": "/nowhere/a"`, ""},
		"both":                {cloud, `"rclone": "Jotta:a"`, `"rclone": "Jotta:a", "path": "/nowhere/a"`},
		"relative path":       {disk, "/nowhere/a", "nowhere/a"},
		"relative state":      {disk, `{"tailnets"`, `{"state_dir": "x", "tailnets"`},
		"relative socket":     {disk, `{"tailnets"`, `{"local_socket": "x", "tailnets"`},
		"rclone alone":        {cloud, `"rclone_config": "/x",`, ""},
		"config alone":        {disk, `{"tailnets"`, `{"rclone_config": "/x", "tailnets"`},
		"relative config":     {cloud, "/x", "x"},
		"login, no store":     {cloud, `{"rclone_config"`, `{"login_token_files": {"Jott": "/t"}, "rclone_config"`},
		"no colon":            {cloud, "Jotta:a", "Jotta"},
		"no section":          {cloud, "Jotta:a", ":a"},
		"backend":             {cloud, "Jotta:a", ":jottacloud:"},
		"connection string":   {cloud, "Jotta:a", "Jotta,hard_delete=true:"},
		"absolute folder":     {cloud, "Jotta:a", "Jotta:/a"},
		"parent folder":       {cloud, "Jotta:a", "Jotta:a/../b"},
		"escaped folder":      {cloud, "Jotta:a", "Jotta:a%2fb"},
	} {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, tt.text, tt.old)

			_, err := load(t, strings.Replace(tt.text, tt.old, tt.replacement, 1))
			require.ErrorIs(t, err, ErrInvalid)
		})
	}
}
