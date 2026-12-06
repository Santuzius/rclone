// Package eventlog keeps what a backend's live event stream reported on its current connection, so Syncative can ask once per sync what changed since a position, as it asks Google Drive's change log (ChangesStartToken, ChangesSince). Added for Syncative; Koofr's and Jottacloud's backends use it.
//
// The servers keep nothing for a client: a position names the connection it was taken on, and one of an earlier connection isn't known, so the caller lists instead.
//
// A stream can also stay open without reporting what happens. The backend's own changes check it: each one is expected as an event (Expect), and one that doesn't come within ExpectWithin makes the log drop the connection, so its positions are unknown and the caller lists.
package eventlog

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"golang.org/x/text/unicode/norm"
)

const (
	// Kept bounds the changes kept per connection; a position older than them isn't known.
	Kept = 4096
	// Wait bounds the wait for a stream to connect and subscribe, and a backend's wait for a ping's answer.
	Wait = 20 * time.Second
	// RetryMax bounds the pause between attempts to connect.
	RetryMax = time.Minute
	// ExpectWithin is how long the event of the backend's own change may take.
	ExpectWithin = time.Minute
)

// Change is one path a stream reported, from the backend's root. Relist: the event doesn't tell what changed.
type Change struct {
	Path   string
	Kind   fs.EntryType
	Relist bool
}

// Log is what a stream reported on its current connection.
type Log struct {
	ctx   context.Context
	stop  context.CancelFunc
	start sync.Once

	mu sync.Mutex
	// conn names the current connection, live while it is open and subscribed.
	conn string
	live bool
	// first is the number of the first change kept in changes, counted from the connection's start.
	first   int
	changes []Change
	// failures counts the attempts to connect that failed or ended, err tells why the last one did.
	failures int
	err      error
	// changed is closed and replaced whenever live or failures change.
	changed chan struct{}
	// expected are the backend's own changes not reported yet, with when they were made.
	expected []*expectation
	// drop ends the current connection.
	drop context.CancelFunc
	// now is the clock, replaced in tests.
	now func() time.Time
	// root is the root of the backend that follows the stream, which its changes' paths start from.
	root string
}

// expectation is a change the stream has yet to report.
type expectation struct {
	path string
	// at is when the change returned; zero while it runs.
	at time.Time
}

// New returns an empty log, not following any stream yet.
func New() *Log {
	ctx, stop := context.WithCancel(context.Background())
	return &Log{ctx: ctx, stop: stop, changed: make(chan struct{}), now: time.Now}
}

// signal wakes the callers waiting in Position; l.mu is held.
func (l *Log) signal() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// Connected starts a new connection's log.
func (l *Log) Connected() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conn = strconv.FormatInt(time.Now().UnixNano(), 36)
	l.live = true
	l.first = 0
	l.changes = nil
	l.expected = nil
	l.signal()
}

// Ended records that an attempt to connect failed, or that the connection ended, with err.
func (l *Log) Ended(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.live = false
	l.changes = nil
	l.expected = nil
	l.failures++
	l.err = err
	l.signal()
}

// Add appends changes to the current connection's log.
func (l *Log) Add(changes []Change) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range changes {
		p := path.Join(l.root, c.Path)
		l.expected = slices.DeleteFunc(l.expected, func(e *expectation) bool { return samePath(e.path, p) })
	}
	l.changes = append(l.changes, changes...)
	if over := len(l.changes) - Kept; over > 0 {
		l.changes = slices.Delete(l.changes, 0, over)
		l.first += over
	}
}

// following holds per remote name the log that follows its stream, so every backend of the remote (each folder opened is one) checks the same stream with its changes.
var following = struct {
	sync.Mutex
	logs map[string]*Log
}{logs: map[string]*Log{}}

// Expect records that backend f is about to change the items at remotes (from its root), and returns the function to call with the change's outcome. Once it succeeded, the stream of its remote should report it within ExpectWithin; the report may come before the change returns. Nothing is recorded while no stream is followed.
func Expect(f fs.Info, remotes ...string) (done func(error)) {
	following.Lock()
	l := following.logs[f.Name()]
	following.Unlock()
	if l == nil {
		return func(error) {}
	}
	paths := make([]string, 0, len(remotes))
	for _, r := range remotes {
		paths = append(paths, path.Join(f.Root(), r))
	}
	return l.expect(paths...)
}

// expect records that the items at paths (from the remote's top) are about to change, and returns the function to call with the outcome.
func (l *Log) expect(paths ...string) (done func(error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.live {
		return func(error) {}
	}
	var mine []*expectation
	for _, p := range paths {
		e := &expectation{path: p}
		mine = append(mine, e)
		l.expected = append(l.expected, e)
	}
	return func(err error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, e := range mine {
			if err != nil {
				l.expected = slices.DeleteFunc(l.expected, func(o *expectation) bool { return o == e })
			} else {
				e.at = l.now()
			}
		}
	}
}

// samePath tells whether an event's path names the item at p: the servers ignore case and may store names in another Unicode form.
func samePath(p, event string) bool {
	return strings.EqualFold(norm.NFC.String(p), norm.NFC.String(event))
}

// overdueLocked returns the path of an expected change the stream didn't report in time; l.mu is held.
func (l *Log) overdueLocked() (string, bool) {
	for _, e := range l.expected {
		// A change still running has no time yet.
		if !e.at.IsZero() && l.now().Sub(e.at) > ExpectWithin {
			return e.path, true
		}
	}
	return "", false
}

// positionLocked is where the log stands now; l.mu is held.
func (l *Log) positionLocked() string {
	return l.conn + "." + strconv.Itoa(l.first+len(l.changes))
}

// Position returns where the log stands now, once the stream is live; an error when the next attempt to connect fails or none succeeds within Wait.
func (l *Log) Position(ctx context.Context) (string, error) {
	timer := time.NewTimer(Wait)
	defer timer.Stop()
	l.mu.Lock()
	failures := l.failures
	for {
		if l.live {
			defer l.mu.Unlock()
			return l.positionLocked(), nil
		}
		if l.failures > failures {
			defer l.mu.Unlock()
			return "", fmt.Errorf("event stream: %w", l.err)
		}
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return "", ctx.Err()
		case <-timer.C:
			return "", errors.New("event stream: not connected")
		}
		l.mu.Lock()
	}
}

// Since returns the changes after position at and the position after them; ok false when the log doesn't reach back to it (another connection, too old, or the stream is down).
func (l *Log) Since(at string) (changes []Change, next string, ok bool) {
	conn, n, found := strings.Cut(at, ".")
	count, err := strconv.Atoi(n)
	if !found || err != nil {
		return nil, "", false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.live || conn != l.conn || count < l.first || count > l.first+len(l.changes) {
		return nil, "", false
	}
	if p, ok := l.overdueLocked(); ok {
		// The stream misses events: start a new connection, whose positions the caller has to list for.
		fs.Logf(nil, "Event stream: no event for the change of %q within %v, connecting again", p, ExpectWithin)
		l.live = false
		l.changes = nil
		l.expected = nil
		if l.drop != nil {
			l.drop()
		}
		return nil, "", false
	}
	return slices.Clone(l.changes[count-l.first:]), l.positionLocked(), true
}

// StartToken is ChangesStartToken for a backend whose stream connect follows: it starts following the stream on the first call, and returns where the log stands now.
func (l *Log) StartToken(ctx context.Context, f fs.Info, connect func(ctx context.Context) error) (string, error) {
	l.start.Do(func() {
		l.mu.Lock()
		l.root = f.Root()
		l.mu.Unlock()
		following.Lock()
		following.logs[f.Name()] = l
		following.Unlock()
		go l.follow(f, connect)
	})
	return l.Position(ctx)
}

// ChangesSince calls notifyFunc for every path the stream reported after position since, as ChangeNotify does, and returns the position after them; "" when the stream can't tell: since is of an earlier connection or too old, the stream is down, or an event didn't say what changed.
func (l *Log) ChangesSince(notifyFunc func(string, fs.EntryType), since string) string {
	changes, next, ok := l.Since(since)
	if !ok {
		return ""
	}
	for _, c := range changes {
		if c.Relist {
			return ""
		}
	}
	for _, c := range changes {
		notifyFunc(c.Path, c.Kind)
	}
	return next
}

// Stop stops following the stream.
func (l *Log) Stop() {
	l.stop()
	following.Lock()
	for name, other := range following.logs {
		if other == l {
			delete(following.logs, name)
		}
	}
	following.Unlock()
}

// follow keeps a connection open with connect until the log is stopped, connecting again after a pause when it drops; connect returns when its connection ends, and calls Connected once it is subscribed.
func (l *Log) follow(f fs.Info, connect func(ctx context.Context) error) {
	ctx := l.ctx
	pause := time.Second
	for ctx.Err() == nil {
		begun := time.Now()
		conn, drop := context.WithCancel(ctx)
		l.mu.Lock()
		l.drop = drop
		l.mu.Unlock()
		err := connect(conn)
		drop()
		l.Ended(err)
		if ctx.Err() != nil {
			return
		}
		fs.Debugf(f, "Event stream: %v", err)
		if time.Since(begun) > RetryMax {
			pause = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		pause = min(2*pause, RetryMax)
	}
}
