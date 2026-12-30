package serve

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/kradalby/tsrestic/remote"
)

var (
	// errChanged means that the storage contradicts what this server knows.
	errChanged = errors.New("the storage does not say what has to be there")
	// errNoSnapshots is more likely a wrong answer than a repository to empty.
	errNoSnapshots = errors.New("no snapshots: a prune would delete all data")
	// errUnread means that restic would go on without an object that is there.
	errUnread = errors.New("not all could be read")
	// errForgot means that a list may lack what nobody would miss.
	errForgot = errors.New("the server could not remember all names: restart it, and prune before the next backup")
)

// fact is what the server knows of an object, from its own work and from lists.
// The zero value is nothing.
type fact uint8

const (
	there fact = iota + 1
	// seen was only in a list of a client or of the metric, which may be wrong.
	seen
	// leaving is an object whose delete had no clear answer, or an index or a pack of
	// a prune whose store had none.
	leaving
	gone
)

// objectKey is a name in half of the space, because there may be millions.
type objectKey [sha256.Size]byte

func keyOf(name string) (objectKey, bool) {
	b, err := hex.DecodeString(name)
	if err != nil || len(b) != sha256.Size {
		return objectKey{}, false
	}

	return objectKey(b), true
}

// noFacts has the types of which the server always remembers what it learns: an
// old name in a list of these spoils a backup, and a missing one a prune. Data is
// only there during a prune.
func noFacts() map[string]map[objectKey]fact {
	return map[string]map[objectKey]fact{"snapshots": {}, "index": {}}
}

// note sets what is known of an object, and returns what was. force is for a
// prune: a client cannot fill the memory with names. A deleted snapshot gives way,
// because an old name does no harm there.
func (w *writes) note(typ, id string, f fact, force bool) (before fact) {
	w.mu.Lock()
	defer w.mu.Unlock()

	facts, key, ok := w.of(typ, id)
	if !ok {
		return 0
	}

	before = facts[key]
	if before == 0 && !force {
		if len(facts) >= maxArrivals && typ == "snapshots" {
			dropGone(facts)
		}

		if len(facts) >= maxArrivals {
			w.forgot = true

			return 0
		}
	}

	facts[key] = f

	return before
}

// doubt notes an index whose store had no good answer. If it lands after a prune
// that deleted its packs, no backup may build on it. The first list of that prune
// settles whether it is there. A pack of a prune may be damaged, and is in no index:
// the next run deletes it.
func (w *writes) doubt(t target, force bool) {
	if f, _ := w.fact(t.typ, t.id); (t.typ == "index" || t.typ == "data") && f != there && f != gone {
		w.note(t.typ, t.id, leaving, force)
	}
}

func dropGone(facts map[objectKey]fact) {
	maps.DeleteFunc(facts, func(_ objectKey, f fact) bool { return f == gone })
}

// fact returns what is known of an object, and false if the server does not keep
// track of it.
func (w *writes) fact(typ, id string) (fact, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	facts, key, tracked := w.of(typ, id)

	return facts[key], tracked
}

// of returns false for what the server does not keep track of. The caller has the
// lock.
func (w *writes) of(typ, id string) (map[objectKey]fact, objectKey, bool) {
	facts := w.known[typ]
	key, ok := keyOf(id) // restic ignores any other name too

	return facts, key, ok && facts != nil
}

// count returns how many objects of a type are known to be one of facts.
func (w *writes) count(typ string, facts ...fact) int {
	w.mu.Lock()
	defer w.mu.Unlock()

	n := 0

	for _, known := range w.known[typ] {
		if slices.Contains(facts, known) {
			n++
		}
	}

	return n
}

// each is the only way to list a repository, for clients, for restic and for the
// server. A list that contradicts what is known fails at its end or before, and
// restic uses none that is not complete.
func (r *repository) each(ctx context.Context, typ string, visit remote.Visit) error {
	// Without an entry nobody has written, so there is nothing to contradict. A
	// name in the list proves the repository, which then may have one.
	w := r.writesOf(r.name)
	// Nobody else writes while a prune has its notes, so it knows every name.
	complete := r.distrust != nil
	// Later ones of a prune are held against its first.
	first := r.local && !complete
	listed, unknown, locked, hidden := 0, 0, false, false

	var (
		visitErr error
		fresh    []objectKey
	)

	err := r.storage.Each(ctx, typ, func(name string, size int64, at time.Time) error {
		if w == nil {
			w = r.writesTo(r.name)
		}

		if r.hides(w, typ, name) {
			hidden = true

			return nil
		}

		switch f, tracked := w.fact(typ, name); {
		case !tracked:
		case f == there:
			listed++
		case f == gone && !first:
			return fmt.Errorf("%w: a list has %s/%s, which a prune deleted", errChanged, typ, name)
		case f == 0 && complete:
			unknown++
		case f == seen && !first:
		case first || f == 0 && len(fresh) < maxArrivals:
			key, _ := keyOf(name)
			fresh = append(fresh, key)
		}

		locked = locked || typ == typLocks && w.isPruneLock(name)
		visitErr = visit(name, size, at)

		return visitErr
	})

	switch {
	case visitErr != nil:
		return err
	case errors.Is(ctx.Err(), context.Canceled): // nobody waits for it
		return ctx.Err()
	case w == nil:
		return err
	case err == nil && r.local:
		err = r.compare(ctx, w, typ, listed, unknown, fresh)
	case err == nil:
		err = w.mayUse(typ, listed, locked, hidden)
	}

	switch {
	case err != nil && complete:
		return r.distrust(err)
	case err == nil && len(fresh) > 0:
		w.learn(typ, fresh, first)
	}

	return err
}

// mayUse returns an error if a client has to ask for a list again.
func (w *writes) mayUse(typ string, listed int, locked, hidden bool) error {
	switch {
	case typ == typLocks && !locked && w.isHeld():
		// restic would take it for free, and then give up on its uploads. After
		// this it asks again, and once it sees the lock it waits for that.
		return errHeld
	case hidden && listed < w.count(typ, there):
		// It is from before the prune: restic would send all data again.
		return fmt.Errorf("%w: an old list of %s", errChanged, typ)
	default:
		return nil
	}
}

// hides says whether a list leaves an object out. A client gets nothing that a prune
// deleted: with an old index its backup would build on packs that are gone. Without
// an index it only sends data again. A prune leaves out a pack that was deleted, and
// that the storage may still delete, or one that a prune could not store. If restic
// saw it, it could drop a good copy of the same content for it.
func (r *repository) hides(w *writes, typ, name string) bool {
	f, _ := w.fact(typ, name)
	if !r.local {
		return f == gone
	}

	return r.distrust != nil && typ == "data" && f == leaving
}

// compare returns an error if a list of the server has not all that is known. fresh
// has its other names. If it lacks one that was only seen, one of the lists was
// wrong. The next run starts without that name only if the storage has no such file
// either: a list can be wrong for longer than one run.
func (r *repository) compare(ctx context.Context, w *writes, typ string, listed, unknown int, fresh []objectKey) error {
	unseen := w.unseen(typ, fresh)
	missing := w.count(typ, there) - listed + len(unseen)

	for key := range unseen {
		size, err := r.stat(ctx, target{typ: typ, id: hex.EncodeToString(key[:])})
		if err != nil || size >= 0 || r.checkMounted() != nil {
			break
		}

		w.mu.Lock()
		if typ == "index" {
			// If it turns up after all, the next run may have deleted its packs.
			w.known[typ][key] = gone
		} else {
			delete(w.known[typ], key)
		}
		w.mu.Unlock()
	}

	if missing != 0 || unknown != 0 {
		return fmt.Errorf("%w: a list of %s lacks %d and has %d others", errChanged, typ, missing, unknown)
	}

	return nil
}

// unseen returns the names that are only seen, without those in listed.
func (w *writes) unseen(typ string, listed []objectKey) map[objectKey]bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	names := map[objectKey]bool{}

	for key, f := range w.known[typ] {
		if f == seen {
			names[key] = true
		}
	}

	for _, key := range listed {
		delete(names, key)
	}

	return names
}

// learn takes names from a list that is good. During a hold only the first list of
// the prune teaches: it could not tell an index that turns up later from its own.
func (w *writes) learn(typ string, names []objectKey, first bool) {
	f := there

	if !first {
		f = seen

		if !w.uploads.TryAcquire(1) {
			return
		}
		defer w.uploads.Release(1)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	facts := w.known[typ]
	if facts == nil { // data, once the prune is over
		return
	}

	for _, key := range names {
		if first || facts[key] == 0 && len(facts) < maxArrivals {
			facts[key] = f
		}
	}
}

// returned is an object that a first list has, and that no good run had. For a pack
// it means that a run deleted it, or could not store it.
type returned struct {
	typ, name string
	before    fact
}

// takeInventory notes what is there. From here on only this run changes it. What a
// delete has left is there again, and this run deletes it once more.
func (p *pruner) takeInventory(ctx context.Context) error {
	if err := p.checkMounted(); err != nil {
		return err
	}

	w := p.writesTo(p.name)
	w.mu.Lock()
	w.known["data"] = maps.Clone(w.deleted)
	forgot := w.forgot
	w.mu.Unlock()

	if forgot {
		return errForgot
	}

	for typ := range w.known {
		if err := p.each(ctx, typ, func(name string, _ int64, _ time.Time) error {
			if f, _ := w.fact(typ, name); f != there && (f != 0 || typ != "data") {
				p.returned = append(p.returned, returned{typ, name, f})
			}

			return nil
		}); err != nil {
			return fmt.Errorf("the first list (after a change by hand, restart the server): %w", cmp.Or(context.Cause(ctx), err))
		}
	}

	w.mu.Lock()
	for typ, facts := range w.known {
		for key, f := range facts {
			switch {
			case typ == "data" && f != there:
				delete(facts, key) // the storage did it
			case f == leaving:
				facts[key] = gone
			}
		}
	}
	w.mu.Unlock()

	for _, r := range p.returned {
		if r.typ == "data" {
			w.note(r.typ, r.name, leaving, true)
		}
	}

	if n := w.count("data", leaving); n > 0 {
		p.sayf("%d packs are there that an earlier run deleted or could not store: restic does not get to see them", n)
	}

	if w.count("snapshots", there) == 0 {
		return errNoSnapshots
	}

	p.distrust = p.contradicted

	return nil
}

// endInventory returns an error if a delete had no good answer. What clients may
// contradict stays, unless it is more than the server may hold.
func (p *pruner) endInventory() error {
	w := p.writesTo(p.name)

	for _, r := range p.returned {
		if f, _ := w.fact(r.typ, r.name); r.typ == "index" && r.before == gone {
			// Packs of it may be gone since its first delete, so no backup may see it.
			w.note(r.typ, r.name, gone, true)
		} else if f == there && !p.whole {
			// The list may have been old, and restic did not get to read all of it.
			w.note(r.typ, r.name, seen, true)
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if data := w.known["data"]; data != nil {
		w.deleted = map[objectKey]fact{}

		for key, f := range data {
			if f != there {
				w.deleted[key] = f
			}
		}
	}

	delete(w.known, "data")
	clear(w.pruneLocks)

	for typ, facts := range w.known {
		if len(facts) > maxArrivals/2 { // clients need room until the next run
			dropGone(facts)
		}

		if len(facts) > maxArrivals {
			w.known[typ] = map[objectKey]fact{}
			w.forgot = true
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// After a contradiction the server itself refused them.
	if left := len(p.undeleted); left > 0 && p.wrong == nil {
		return fmt.Errorf("%w: %d files are left", errDeletes, left)
	}

	return nil
}

// contradicted ends the run. Until restic is gone, mayChange stops it. The error
// must not be one for which a client gets a 404: restic takes that for an empty
// list.
func (p *pruner) contradicted(err error) error {
	if !errors.Is(err, errChanged) {
		err = fmt.Errorf("%w: %v", errChanged, err) //nolint:errorlint // see above
	}

	p.mu.Lock()
	p.wrong = cmp.Or(p.wrong, err)
	p.mu.Unlock()

	p.end(err)

	return err
}

// mayChange returns an error if restic must not change an object. Its locks it
// may always remove.
func (p *pruner) mayChange(ctx context.Context, method string, t target) error {
	if t.typ == typLocks {
		return nil
	}

	p.mu.Lock()
	wrong, unread, sent := p.wrong, len(p.unread), p.sent[t.object()]
	p.mu.Unlock()

	switch {
	case wrong != nil || method != http.MethodDelete:
		return wrong
	case sent:
		// After an upload that failed, restic deletes what may be there and sends
		// the same again. A cloud that deletes late would take that one.
		return errSent
	case unread > 0:
		// repair leaves a pack that it cannot read out of the new index, and
		// deletes the old one, which has it.
		return p.contradicted(fmt.Errorf("%w: %w: %d files", errChanged, errUnread, unread))
	case t.typ != "data":
		return nil
	}

	// An index that was replaced and is still there would tell the next backup
	// that it can build on this pack.
	p.indexMu.Lock()
	defer p.indexMu.Unlock()

	if p.indexChecked {
		return nil
	}

	if p.writesTo(p.name).count("index", leaving) > 0 {
		return p.contradicted(fmt.Errorf("%w: an old index is left", errDeletes))
	}

	if err := p.each(ctx, "index", func(string, int64, time.Time) error { return nil }); err != nil {
		return fmt.Errorf("looking for old indexes: %w", err)
	}

	p.indexChecked = true

	return nil
}

// wasRead keeps track of the objects that restic could not read. It gives up on a
// read that hangs, which is no error, so only a whole answer counts.
func (p *pruner) wasRead(w *counted, t target, err error) {
	if f, _ := p.writesTo(p.name).fact(t.typ, t.id); f != there {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if err == nil && w.failed == nil && w.code/100 == 2 && !w.short() {
		delete(p.unread, t.object())
	} else {
		p.unread[t.object()] = true
	}
}
