package serve

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/kradalby/tsrestic/remote"
)

// requestTime bounds a request from its start, with waiting and the storage.
const requestTime = 15 * time.Minute

var maxSize = map[string]int64{
	typConfig:   64 << 10,
	typKeys:     64 << 10,
	"data":      256 << 20,
	"index":     64 << 20,
	"snapshots": 64 << 20,
	typLocks:    64 << 10,
}

// upload stores a new object. A nil error means that the storage has it, from
// this request or from an earlier one with the same content.
func (r *repository) upload(req *http.Request, t target) (added int64, err error) {
	size := req.ContentLength

	switch {
	case t.typ == typCreate: // has no content
	case size < 0:
		return 0, errNoLength
	case size == 0:
		return 0, errContent
	case size > maxSize[t.typ]:
		return 0, errTooLarge
	}

	w := r.writesTo(r.name)

	done, err := r.beginWrite(req.Context(), w, true)
	if err != nil {
		return 0, err
	}
	defer done()

	claimed := t
	if t.isInit() {
		// So that no config arrives between the look for one and the store.
		claimed = target{typ: typConfig}
	}

	release, err := w.claim(claimed)
	if err != nil {
		return 0, err
	}
	defer release()

	if t.typ == typLocks && !r.local {
		if err := w.roomForLock(); err != nil {
			return 0, err
		}
	}

	asked := false

	defer func() {
		if err == nil {
			// If the disk went away meanwhile, this is on the one below.
			err = r.checkMounted()
		}

		switch {
		case err != nil:
			if asked {
				w.doubt(t, r.local)
			}
		case t.typ == typLocks:
			w.addLock(t.id, time.Now(), r.local)

			if !r.local {
				w.begin()
			}
		default:
			w.note(t.typ, t.id, there, r.local)
		}
	}()

	ctx, cancel := detach(req.Context())
	defer cancel()

	if err := r.mayWrite(ctx, t); err != nil {
		return 0, err
	}

	if t.typ == typCreate {
		return 0, r.create(ctx, t)
	}

	if f, _ := w.fact(t.typ, t.id); f == gone && r.distrust != nil {
		// What is there, or comes now, may still go by the delete.
		return 0, fmt.Errorf("%w: this run deleted it", errBusy)
	}

	switch have, err := r.stat(ctx, t); {
	case err != nil:
		return 0, err
	case have == size:
		return 0, r.replay(ctx, req.Body, t, size)
	case have >= 0:
		return 0, errExists
	}

	if err := r.mayStore(ctx, w, t); err != nil {
		return 0, err
	}

	b := &body{r: req.Body, left: size}
	out := t.request(http.MethodPost).WithContext(ctx)
	out.Body, out.ContentLength = io.NopCloser(b), size

	var res result

	asked = true

	err = r.storage.Serve(&res, out)
	if err != nil || b.err != nil || b.left != 0 || res.status() != http.StatusOK {
		return 0, failure(b, err, res.status())
	}

	switch {
	case t.typ == typConfig:
		err = r.sync(t)
	case r.local:
		// The restic of a prune deletes the old copy next.
		err = r.readBack(ctx, t, t.id)
	}

	return size, err
}

// isInit says whether t is part of making a repository. restic sends create,
// then a key, and the config last.
func (t target) isInit() bool { return t.typ == typCreate || t.typ == typKeys || t.typ == typConfig }

// mayWrite keeps init and everything else apart. The config ends init for good,
// or a client could add a password of its own. Only a clean answer of the storage
// says that there is none.
func (r *repository) mayWrite(ctx context.Context, t target) error {
	switch size, err := r.stat(ctx, target{typ: typConfig}); {
	case err != nil:
		return err
	case size < 0 && !t.isInit():
		return errNoConfig
	case size >= 0 && t.isInit() && t.typ != typConfig: // that one may be a retry
		return errRule
	default:
		return nil
	}
}

// mayStore is the last look ahead of a new object.
func (r *repository) mayStore(ctx context.Context, w *writes, t target) error {
	switch {
	case t.isInit() && r.root == "":
		// Any look for a config may have been wrong.
		return r.isUnused(ctx)
	case !t.isInit() && t.typ != typLocks && !r.local && w.isLate():
		return errLate
	default:
		return nil
	}
}

// isUnused returns an error if anything says that somebody uses the repository. A
// cloud would replace a config that it did not find a moment ago, and with it the
// key to all backups.
func (r *repository) isUnused(ctx context.Context) error {
	w := r.writesTo(r.name)

	for _, typ := range []string{"snapshots", "index", "data"} {
		if w.count(typ, there, seen, leaving, gone) > 0 {
			return errInUse
		}

		if err := r.each(ctx, typ, func(string, int64, time.Time) error { return errInUse }); err != nil {
			return err
		}
	}

	return nil
}

// create makes the directories of a repository. A cloud needs none.
func (r *repository) create(ctx context.Context, t target) error {
	if r.root == "" {
		return r.isUnused(ctx)
	}

	var res result
	if err := r.storage.Serve(&res, t.request(http.MethodPost).WithContext(ctx)); err != nil {
		return fmt.Errorf("%w: create: %w", errBackend, err)
	}

	if code := res.status(); code != http.StatusOK {
		return fmt.Errorf("%w: create answered %d", errBackend, code)
	}

	return nil
}

// failure says why an upload was not stored, or not for certain.
func failure(b *body, err error, code int) error {
	switch {
	case b.err != nil:
		return b.err
	case err != nil:
		return fmt.Errorf("%w: upload: %w", errBackend, err)
	case code == http.StatusBadRequest:
		return errContent
	case code == http.StatusForbidden:
		// It was missing a moment ago. An earlier upload has landed, and the
		// next try finds out whether it is the same.
		return fmt.Errorf("%w: it has just appeared", errBusy)
	case code == http.StatusInsufficientStorage:
		return errFull
	default:
		return fmt.Errorf("%w: upload answered %d", errBackend, code)
	}
}

// remove deletes an object. For clients action lets it be a lock.
func (r *repository) remove(ctx context.Context, t target) (err error) {
	w := r.writesTo(r.name)

	done, err := r.beginWrite(ctx, w, false)
	if err != nil {
		return err
	}
	defer done()

	// Not while the same object is on its way in.
	release, err := w.claim(t)
	if err != nil {
		return err
	}
	defer release()

	if t.typ == typLocks {
		if !r.local {
			w.wake(t.id)
		}

		// Ahead of the storage, or a prune would miss it in a list.
		if at, known := w.dropLock(t.id); known {
			defer func() {
				if err != nil {
					w.addLock(t.id, at, false)
				}
			}()
		}
	}

	ctx, cancel := detach(ctx)
	defer cancel()

	if err := r.mayWrite(ctx, t); err != nil {
		return err
	}

	before := w.note(t.typ, t.id, leaving, r.local)

	var res result
	if err := r.storage.Serve(&res, t.request(http.MethodDelete).WithContext(ctx)); err != nil {
		return fmt.Errorf("%w: delete: %w", errBackend, err)
	}

	switch code := res.status(); {
	case code != http.StatusOK && code != http.StatusNotFound:
		return fmt.Errorf("%w: delete answered %d", errBackend, code)
	case code == http.StatusNotFound && before == there && r.distrust != nil:
		// It is lost, or the answer is wrong: the lists of the next prune settle
		// that. Without before it is a retry.
		return r.distrust(fmt.Errorf("%w: %s/%s is missing", errChanged, t.typ, t.id))
	}

	w.note(t.typ, t.id, gone, r.local)

	return nil
}

// detach lets the storage finish when the client is gone, or nobody would know
// what became of the object. The deadline stays.
func detach(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, _ := ctx.Deadline()

	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// beginWrite returns once the write may start.
func (r *repository) beginWrite(ctx context.Context, w *writes, adds bool) (func(), error) {
	done := func() {}

	if !r.local {
		var err error
		if done, err = w.admit(ctx, adds); err != nil {
			return nil, err
		}
	}

	if err := r.checkMounted(); err != nil {
		done()

		return nil, err
	}

	return done, nil
}

// stat returns the size of an object, or -1 if there is none.
func (r *repository) stat(ctx context.Context, t target) (int64, error) {
	var res result
	if err := r.storage.Serve(&res, t.request(http.MethodHead).WithContext(ctx)); err != nil {
		return 0, fmt.Errorf("%w: head: %w", errBackend, err)
	}

	switch code := res.status(); code {
	case http.StatusOK:
		size, err := strconv.ParseInt(res.Header().Get("Content-Length"), 10, 64)
		if err != nil || size < 0 {
			return 0, fmt.Errorf("%w: no size for an object", errBackend)
		}

		return size, nil
	case http.StatusNotFound:
		return -1, nil
	default:
		return 0, fmt.Errorf("%w: head answered %d", errBackend, code)
	}
}

// replay answers an upload whose object is there already. A 200 tells restic
// that it may build on the object, so that is read back: the disk may have
// lost it, or another server may have stored it unchecked.
func (r *repository) replay(ctx context.Context, sent io.Reader, t target, size int64) error {
	hash := sha256.New()
	if _, err := io.CopyN(hash, sent, size); err != nil {
		return fmt.Errorf("%w: %w", errAborted, err)
	}

	got := hex.EncodeToString(hash.Sum(nil))
	if t.typ != typConfig && got != t.id {
		return errExists
	}

	switch err := r.readBack(ctx, t, got); {
	case errors.Is(err, errDamaged) && t.typ == typConfig:
		return errExists
	case err != nil:
		return err
	}

	// The first try may have failed here, or been killed.
	return r.sync(t)
}

// readBack returns an error unless the storage has an object whose content has
// the hash.
func (r *repository) readBack(ctx context.Context, t target, want string) error {
	hash := sha256.New()
	res := result{body: hash}

	if err := r.storage.Serve(&res, t.request(http.MethodGet).WithContext(ctx)); err != nil {
		return fmt.Errorf("%w: reading back: %w", errBackend, err)
	}

	if code := res.status(); code != http.StatusOK {
		return fmt.Errorf("%w: reading back answered %d", errBackend, code)
	}

	if hex.EncodeToString(hash.Sum(nil)) != want {
		return errDamaged
	}

	return nil
}

// body is an upload on its way to a storage. It tells an upload that the client
// broke off from one that the storage did not want.
type body struct {
	r    io.Reader
	left int64
	err  error
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.left -= int64(n)

	if err != nil && b.left > 0 {
		b.err = fmt.Errorf("%w: %w", errAborted, err)

		return n, b.err
	}

	return n, err
}

// result keeps the status and header of a storage's answer, and passes the
// rest to body if there is one.
type result struct {
	body   io.Writer
	header http.Header
	code   int
}

func (r *result) Header() http.Header {
	if r.header == nil {
		r.header = http.Header{}
	}

	return r.header
}

func (r *result) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
}

func (r *result) Write(p []byte) (int, error) {
	r.WriteHeader(http.StatusOK)

	if r.body != nil {
		return r.body.Write(p)
	}

	return len(p), nil
}

func (r *result) status() int {
	if r.code == 0 {
		return http.StatusOK
	}

	return r.code
}

// refusal is an error with the answer it gets.
type refusal struct {
	code   int
	reason string
	text   string
}

func (e *refusal) Error() string { return e.text }

var (
	errPath     = &refusal{http.StatusBadRequest, "path", "not a path of a repository"}
	errIdentity = &refusal{http.StatusUnauthorized, "identity", "caller is not known"}
	errCap      = &refusal{http.StatusForbidden, "cap", "action on the repository is not granted"}
	errRule     = &refusal{http.StatusForbidden, "rule", "this server only adds: no delete, no overwrite"}
	errNoRepo   = &refusal{http.StatusNotFound, "rule", "no such repository"}
	// Not a 404, of which restic says that the object does not exist.
	errNoConfig   = &refusal{http.StatusForbidden, "rule", "repository has no config: init comes first"}
	errInUse      = &refusal{http.StatusForbidden, "rule", "the config of a repository in use is missing: a person has to look"}
	errSent       = &refusal{http.StatusForbidden, "rule", "restic does not delete what it sends again"}
	errLate       = &refusal{http.StatusForbidden, "rule", "the lock of a backup expired and a prune removed it: run the backup again"}
	errBrowser    = &refusal{http.StatusForbidden, "rule", "not for web pages"}
	errListV1     = &refusal{http.StatusBadRequest, "rule", "only version 2 of the list API"}
	errExists     = &refusal{http.StatusForbidden, "rule", "object exists"}
	errNoLength   = &refusal{http.StatusLengthRequired, "rule", "Content-Length is required"}
	errTooLarge   = &refusal{http.StatusRequestEntityTooLarge, "rule", "object is too large"}
	errContent    = &refusal{http.StatusBadRequest, "rule", "content does not match the name"}
	errHeld       = &refusal{http.StatusServiceUnavailable, "held", "repository is held for a prune: try again later"}
	errPruning    = &refusal{http.StatusConflict, "held", "a prune of the repository is running"}
	errPlain      = &refusal{http.StatusForbidden, "rule", "a prune needs https"}
	errNoPrune    = &refusal{http.StatusForbidden, "rule", "the server has no prune rules for the repository"}
	errNoPassword = &refusal{http.StatusBadRequest, "rule", "no password"}
	errUnmounted  = &refusal{http.StatusServiceUnavailable, "unmounted", "store is not there"}
	errBusy       = &refusal{http.StatusServiceUnavailable, "busy", "try again soon"}
	errAborted    = &refusal{http.StatusBadRequest, "aborted", "upload ended early"}
	errWhoIs      = &refusal{http.StatusServiceUnavailable, "whois", "caller cannot be looked up"}
	errFull       = &refusal{http.StatusInsufficientStorage, "full", "storage is full"}
	errDamaged    = &refusal{http.StatusBadGateway, "damaged", "stored object is damaged"}
	errCutShort   = &refusal{http.StatusBadGateway, "cut_short", "download ended early"}
	errBackend    = &refusal{http.StatusBadGateway, "storage", "storage failed"}
	// Nobody gets an answer to these two.
	errConns       = &refusal{http.StatusServiceUnavailable, "connections", "too many connections"}
	errClientConns = &refusal{http.StatusServiceUnavailable, "client_connections", "too many connections from one client"}
)

// refusals has one of each reason.
var refusals = []*refusal{
	errPath, errIdentity, errCap, errRule, errHeld, errUnmounted, errBusy, errAborted,
	errWhoIs, errFull, errDamaged, errCutShort, errBackend, errConns, errClientConns,
}

func asRefusal(err error) *refusal {
	if errors.Is(err, remote.ErrUnavailable) {
		return errUnmounted
	}

	if r, ok := errors.AsType[*refusal](err); ok {
		return r
	}

	return errBackend
}
