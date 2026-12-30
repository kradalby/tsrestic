package serve

import (
	"net/http"
	"net/url"
	"regexp"

	"github.com/kradalby/tsrestic/config"
)

// The types with rules of their own. The first three have no id.
const (
	typConfig = "config"
	typCreate = "create"
	typPrune  = "prune"
	typKeys   = "keys"
	typLocks  = "locks"
)

// target is a parsed request path. id is empty for config, create, prune and a
// listing.
type target struct{ store, repo, typ, id string }

var targetRE = regexp.MustCompile(`^/([^/]+)/([^/]+)/(?:(config)|\?(create|prune)=true|(data|index|keys|locks|snapshots)/([0-9a-f]{64})?)$`)

// parse reads the request target as the client sent it. Nothing gets decoded
// or cleaned, so there is one spelling per object and no second opinion on it
// further down. No escape or absolute URL matches, and only one query.
func parse(uri string) (target, bool) {
	m := targetRE.FindStringSubmatch(uri)
	if m == nil || !config.ValidName(m[1]) || !config.ValidName(m[2]) {
		return target{}, false
	}

	return target{store: m[1], repo: m[2], typ: m[3] + m[4] + m[5], id: m[6]}, true
}

// name is what the grants call the repository.
func (t target) name() string { return t.store + "/" + t.repo }

// object is the name within the repository.
func (t target) object() string { return t.typ + "/" + t.id }

func (t target) isList() bool {
	return t.id == "" && t.typ != typConfig && t.typ != typCreate && t.typ != typPrune
}

// request builds what a storage gets to see. Its path is made from the parsed
// parts, and no header of the client is in it.
func (t target) request(method string) *http.Request {
	u := &url.URL{Path: "/" + t.typ + "/" + t.id}

	switch t.typ {
	case typConfig:
		u.Path = "/config"
	case typCreate:
		u.Path, u.RawQuery = "/", "create=true"
	}

	return &http.Request{
		Method: method,
		URL:    u,
		Header: http.Header{"Accept": {listV2}},
	}
}
