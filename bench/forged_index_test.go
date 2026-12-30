//go:build forge

// Forges what a client can add when it holds the repository password but may
// only add files. forged_index.sh copies this into a restic checkout, because
// it needs restic's internal packages.

package repository

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/restic/restic/internal/repository/pack"
	"github.com/restic/restic/internal/restic"
)

type forgedBlob struct {
	ID     restic.ID       `json:"id"`
	Type   restic.BlobType `json:"type"`
	Offset uint            `json:"offset"`
	Length uint            `json:"length"`
	U      uint            `json:"uncompressed_length,omitempty"`
}

type forgedPack struct {
	ID    string       `json:"id"`
	Blobs []forgedBlob `json:"blobs"`
}

// FORGE_STEP=packs adds, for each data pack, packs of the same size.
// FORGE_STEP=index adds an index that says they hold the good packs' blobs.
// FORGE_STEP=id gives the repository the ID FORGE_ID.
//
// FORGE_KIND: junk is random bytes, header is a pack whose own header lies
// about its content, valid is a correct pack with unrelated content.
func TestForge(t *testing.T) {
	dir, list := os.Getenv("FORGE_REPO"), os.Getenv("FORGE_LIST")
	if dir == "" {
		t.Skip()
	}
	ctx := context.Background()
	repo, _ := TestOpenLocal(t, dir)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	if os.Getenv("FORGE_STEP") == "id" {
		conf := repo.Config()
		conf.ID = os.Getenv("FORGE_ID")
		must(os.Remove(filepath.Join(dir, "config")))
		must(restic.SaveConfig(ctx, &internalRepository{repo}, conf))
		return
	}

	if os.Getenv("FORGE_STEP") == "index" {
		raw, err := os.ReadFile(list)
		must(err)
		var forged []forgedPack
		must(json.Unmarshal(raw, &forged))
		// Index files load in parallel and prune keeps the copy it meets
		// first, so many small ones tend to beat the real index.
		for _, p := range forged {
			buf, _ := json.Marshal(map[string][]forgedPack{"packs": {p}})
			_, err := (&internalRepository{repo}).SaveUnpacked(ctx, restic.IndexFile, buf)
			must(err)
		}
		return
	}

	must(repo.LoadIndex(ctx, restic.NewNoopPrinter()))
	var good []forgedPack
	must(repo.List(ctx, restic.IndexFile, func(id restic.ID, _ int64) error {
		buf, err := repo.LoadUnpacked(ctx, restic.IndexFile, id)
		if err != nil {
			return err
		}
		var in struct {
			Packs []forgedPack `json:"packs"`
		}
		if err := json.Unmarshal(buf, &in); err != nil {
			return err
		}
		good = append(good, in.Packs...)
		return nil
	}))

	var forged []forgedPack
	for _, p := range good {
		if p.Blobs[0].Type != restic.DataBlob {
			continue
		}
		fi, err := os.Stat(filepath.Join(dir, "data", p.ID[:2], p.ID))
		must(err)
		for range 3 {
			var body []byte
			switch os.Getenv("FORGE_KIND") {
			case "junk":
				body = make([]byte, fi.Size())
				rand.Read(body)
			case "header":
				var w bytes.Buffer
				pk := pack.NewPacker(repo.Key(), &w)
				for _, b := range p.Blobs {
					junk := make([]byte, b.Length)
					rand.Read(junk)
					_, err := pk.Add(b.Type, b.ID, junk, int(b.U))
					must(err)
				}
				must(pk.Finalize())
				body = w.Bytes()
			case "valid":
				var w bytes.Buffer
				pk := pack.NewPacker(repo.Key(), &w)
				// 4 length + 32 header crypto + 37 entry + 32 blob crypto
				plain := make([]byte, fi.Size()-105)
				rand.Read(plain)
				nonce := make([]byte, 16)
				rand.Read(nonce)
				_, err := pk.Add(restic.DataBlob, restic.Hash(plain), repo.Key().Seal(nonce, nonce, plain, nil), 0)
				must(err)
				must(pk.Finalize())
				body = w.Bytes()
			}
			if int64(len(body)) != fi.Size() {
				t.Fatalf("forged pack is %d bytes, want %d", len(body), fi.Size())
			}
			sum := sha256.Sum256(body)
			name := hex.EncodeToString(sum[:])
			must(os.MkdirAll(filepath.Join(dir, "data", name[:2]), 0o700))
			must(os.WriteFile(filepath.Join(dir, "data", name[:2], name), body, 0o600))
			p.ID = name
			forged = append(forged, p)
		}
	}
	buf, err := json.Marshal(forged)
	must(err)
	must(os.WriteFile(list, buf, 0o600))
}
