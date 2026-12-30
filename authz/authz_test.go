package authz

import (
	"testing"

	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
)

func TestCheck(t *testing.T) {
	const (
		good  = `{"action":["read","append"],"repo":["ldn/a","ldn/b.c"]}`
		read  = `{"action":["read"],"repo":["ldn/a"]}`
		write = `{"action":["append"],"repo":["ldn/a"]}`
		prune = `{"action":["prune"],"repo":["ldn/a"]}`
	)

	for name, tt := range map[string]struct {
		values []tailcfg.RawMessage
		action Action
		repo   string
		want   error
	}{
		"both, read":                {[]tailcfg.RawMessage{good}, Read, "ldn/a", nil},
		"both, append":              {[]tailcfg.RawMessage{good}, Append, "ldn/a", nil},
		"second name":               {[]tailcfg.RawMessage{good}, Append, "ldn/b.c", nil},
		"read only, read":           {[]tailcfg.RawMessage{read}, Read, "ldn/a", nil},
		"read gives no append":      {[]tailcfg.RawMessage{read}, Append, "ldn/a", ErrNotGranted},
		"append only, append":       {[]tailcfg.RawMessage{write}, Append, "ldn/a", nil},
		"append gives no read":      {[]tailcfg.RawMessage{write}, Read, "ldn/a", ErrNotGranted},
		"prune only, prune":         {[]tailcfg.RawMessage{prune}, Prune, "ldn/a", nil},
		"prune, other repo":         {[]tailcfg.RawMessage{prune}, Prune, "ldn/b.c", ErrNotGranted},
		"prune gives no read":       {[]tailcfg.RawMessage{prune}, Read, "ldn/a", ErrNotGranted},
		"prune gives no append":     {[]tailcfg.RawMessage{prune}, Append, "ldn/a", ErrNotGranted},
		"the others give no prune":  {[]tailcfg.RawMessage{good}, Prune, "ldn/a", ErrNotGranted},
		"actions add up, read":      {[]tailcfg.RawMessage{read, write}, Read, "ldn/a", nil},
		"actions add up, append":    {[]tailcfg.RawMessage{read, write}, Append, "ldn/a", nil},
		"names add up":              {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["ldn/d"]}`}, Read, "ldn/d", nil},
		"values do not mix":         {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["ldn/d"]}`}, Append, "ldn/d", ErrNotGranted},
		"empty repo adds none":      {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":[]}`}, Read, "ldn/a", nil},
		"empty repo":                {[]tailcfg.RawMessage{`{"action":["read"],"repo":[]}`}, Read, "ldn/a", ErrNotGranted},
		"empty action":              {[]tailcfg.RawMessage{`{"action":[],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrNotGranted},
		"not named":                 {[]tailcfg.RawMessage{good}, Read, "ldn/d", ErrNotGranted},
		"other store":               {[]tailcfg.RawMessage{good}, Read, "tjoda/a", ErrNotGranted},
		"no value":                  {nil, Read, "ldn/a", ErrNotGranted},
		"prefix":                    {[]tailcfg.RawMessage{good}, Read, "ldn/b", ErrNotGranted},
		"other case":                {[]tailcfg.RawMessage{good}, Read, "ldn/A", ErrNotGranted},
		"empty name":                {[]tailcfg.RawMessage{good}, Read, "", ErrNotGranted},
		"star name":                 {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/*"]}`}, Read, "ldn/a", nil},
		"star name, other store":    {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/*"]}`}, Read, "tjoda/a", ErrNotGranted},
		"star store":                {[]tailcfg.RawMessage{`{"action":["read"],"repo":["*/hermes"]}`}, Read, "tjoda/hermes", nil},
		"star store, other name":    {[]tailcfg.RawMessage{`{"action":["read"],"repo":["*/hermes"]}`}, Read, "tjoda/a", ErrNotGranted},
		"two stars":                 {[]tailcfg.RawMessage{`{"action":["read"],"repo":["*/*"]}`}, Read, "tjoda/a", nil},
		"two stars, other action":   {[]tailcfg.RawMessage{`{"action":["read"],"repo":["*/*"]}`}, Append, "tjoda/a", ErrNotGranted},
		"one star":                  {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["*"]}`}, Read, "ldn/a", ErrMalformed},
		"no store":                  {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["a"]}`}, Read, "ldn/a", ErrMalformed},
		"three parts":               {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["ldn/a/b"]}`}, Read, "ldn/a", ErrMalformed},
		"bad pattern":               {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/[a"]}`}, Read, "ldn/a", ErrMalformed},
		"bad pattern, other store":  {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["tjoda/[a"]}`}, Read, "ldn/a", ErrMalformed},
		"bad pattern, other action": {[]tailcfg.RawMessage{good, `{"action":["append"],"repo":["ldn/[a"]}`}, Read, "ldn/a", ErrMalformed},
		"bad pattern after a match": {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/a","ldn/[a"]}`}, Read, "ldn/a", ErrMalformed},
		"unknown action":            {[]tailcfg.RawMessage{good, `{"action":["delete"],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"unknown action after":      {[]tailcfg.RawMessage{`{"action":["read","delete"],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"action in other case":      {[]tailcfg.RawMessage{`{"action":["Read"],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"star action":               {[]tailcfg.RawMessage{`{"action":["*"],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"unknown field":             {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/a"],"readonly":true}`}, Read, "ldn/a", ErrMalformed},
		"unknown field after":       {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":["ldn/d"],"not_before":1}`}, Read, "ldn/a", ErrMalformed},
		"unknown field before":      {[]tailcfg.RawMessage{`{"x":1}`, good}, Read, "ldn/a", ErrMalformed},
		"member in other case":      {[]tailcfg.RawMessage{`{"action":["read"],"Repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"repeated member":           {[]tailcfg.RawMessage{`{"action":["read"],"repo":[],"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"trailing data":             {[]tailcfg.RawMessage{good + good}, Read, "ldn/a", ErrMalformed},
		"string for repo":           {[]tailcfg.RawMessage{`{"action":["read"],"repo":"ldn/a"}`}, Read, "ldn/a", ErrMalformed},
		"string for action":         {[]tailcfg.RawMessage{`{"action":"read","repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"number in the list":        {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/a",1]}`}, Read, "ldn/a", ErrMalformed},
		"null":                      {[]tailcfg.RawMessage{good, `null`}, Read, "ldn/a", ErrMalformed},
		"null repo":                 {[]tailcfg.RawMessage{good, `{"action":["read"],"repo":null}`}, Read, "ldn/a", ErrMalformed},
		"null action":               {[]tailcfg.RawMessage{good, `{"action":null,"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"no repo":                   {[]tailcfg.RawMessage{good, `{"action":["read"]}`}, Read, "ldn/a", ErrMalformed},
		"no action":                 {[]tailcfg.RawMessage{good, `{"repo":["ldn/a"]}`}, Read, "ldn/a", ErrMalformed},
		"empty object":              {[]tailcfg.RawMessage{good, `{}`}, Read, "ldn/a", ErrMalformed},
		"plain string":              {[]tailcfg.RawMessage{`"ldn/a"`}, Read, "ldn/a", ErrMalformed},
		"list":                      {[]tailcfg.RawMessage{`["ldn/a"]`}, Read, "ldn/a", ErrMalformed},
		"empty value":               {[]tailcfg.RawMessage{``}, Read, "ldn/a", ErrMalformed},
		"truncated":                 {[]tailcfg.RawMessage{`{"action":["read"],"repo":["ldn/a"]`}, Read, "ldn/a", ErrMalformed},
		"invalid UTF-8":             {[]tailcfg.RawMessage{"{\"action\":[\"read\"],\"repo\":[\"ldn/a\",\"ldn/\xff\"]}"}, Read, "ldn/a", ErrMalformed},
		"malformed, not granted":    {[]tailcfg.RawMessage{`{`}, Read, "ldn/z", ErrMalformed},
	} {
		t.Run(name, func(t *testing.T) {
			caps := tailcfg.PeerCapMap{"cap": tt.values, "other": {`{"action":["read","append"],"repo":["*/*"]}`}}
			require.ErrorIs(t, Check(caps, "cap", tt.action, tt.repo), tt.want)
		})
	}
}
