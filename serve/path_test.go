package serve

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	x := strings.Repeat("0123456789abcdef", 4)

	for uri, want := range map[string]target{
		"/s/r/config":            {"s", "r", "config", ""},
		"/s/hermes.fap.no/data/": {"s", "hermes.fap.no", "data", ""},
		"/s/r/data/" + x:         {"s", "r", "data", x},
		"/s/r/index/" + x:        {"s", "r", "index", x},
		"/s/r/keys/" + x:         {"s", "r", "keys", x},
		"/s/r/locks/" + x:        {"s", "r", "locks", x},
		"/s/r/snapshots/" + x:    {"s", "r", "snapshots", x},
		"/s/r/?create=true":      {"s", "r", "create", ""},
		"/s/r/?prune=true":       {"s", "r", "prune", ""},
		"/s.1/" + strings.Repeat("r", 128) + "/config": {"s.1", strings.Repeat("r", 128), "config", ""},
	} {
		got, ok := parse(uri)
		require.True(t, ok, uri)
		require.Equal(t, want, got)
	}

	require.Equal(t, "s/r", target{store: "s", repo: "r", typ: "config"}.name())

	for _, uri := range hostilePaths("s/r", "data", x) {
		_, ok := parse(uri)
		require.False(t, ok, uri)
	}
}

// hostilePaths are spellings of an object in repo, "<store>/<repo>", and of things near it, that must
// not be understood.
func hostilePaths(repo, typ, id string) []string {
	object := "/" + repo + "/" + typ + "/" + id
	paths := []string{
		"", "*", "/", "//", "/" + repo, "/" + repo + "/",
		"/" + repo + "?create=true", "/" + repo + "/?create=false", "/" + repo + "/?create=true&", "/" + repo + "/?create=true&create=true",
		"/" + repo + "/?x&create=true", "/" + repo + "/?create", "/" + repo + "/?", "/" + repo + "/?create=%74rue", "/" + repo + "/create",
		"/" + repo + "/create/" + id, "/" + repo + "/config?create=true", "/" + repo + "/" + typ + "/?create=true", "/s/?create=true",
		"/s/?prune=true", "/" + repo + "?prune=true", "/" + repo + "/?prune=false", "/" + repo + "/?create=true&prune=true", "/" + repo + "/prune",
		"/" + repo + "/?prune=true&keep=0", "/" + repo + "/" + typ + "/?prune=true",
		"/" + repo + "/config/", "/" + repo + "/config?x", "/" + repo + "/Config",
		"/" + repo + "/" + typ, "/" + repo + "/" + typ + "//" + id,
		"/" + repo + "/" + typ + "/" + id[:2], "/" + repo + "/" + typ + "/" + id[:2] + "/" + id,
		"/" + repo + "/" + typ + "/" + strings.ToUpper(id), "/" + repo + "/" + typ + "/" + id[:63] + "g",
		"/" + repo + "/" + strings.ToUpper(typ) + "/" + id, "/" + repo + "/tmp/" + id,
		object + "/", object + "0", object + "?", object + "?x=1", object + "#x", object + ";x", object + ".", object + "%00", object + "%0a", object + "\n",
		object + ".rest-server-temp1", object[1:], "/" + object, "http://host" + object, "//host" + object,
		"/" + repo + "/../" + repo + "/" + typ + "/" + id, "/" + repo + "/./" + typ + "/" + id,
		"/" + repo + "/locks/../" + typ + "/" + id, "/" + repo + "/locks/..%2f" + typ + "%2f" + id,
		"/" + repo + "/locks/%2e%2e/" + typ + "/" + id, "/" + repo + "%2f" + typ + "%2f" + id,
		"/" + repo + "/" + typ + "%2F" + id, "/" + repo + `\` + typ + `\` + id, "/" + repo + "/%" + "64ata/" + id,
		"/../" + repo + "/config", "/s/./config", "/s/../config", "/s/.%2e/config", "/s/.hidden/config", "/s/%2e%2e%2f/config",
		"/./s/config", "/../s/config", "/.hidden/r/config", "/s//config", "//r/config",
		"/s/" + strings.Repeat("r", 129) + "/config", "/s/r r/config", "/s/ø/config", "/s/R/config", "/S/r/config", "/s/r\n/config",
		// One part too many, and too few.
		"/n/" + repo + "/" + typ + "/" + id, "/s/config", "/config", "/s/" + typ + "/", "/s/" + typ + "/" + id,
		// Reserved words.
		"/s/data/config", "/s/config/config", "/locks/r/config", "/s/metrics/config", "/debug/r/" + typ + "/" + id,
	}

	return paths
}
