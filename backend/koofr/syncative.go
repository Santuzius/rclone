package koofr

// Added for Syncative: Koofr's event stream, followed in the background from the first ChangesStartToken on, and one-off queries of what it reported (ChangesSince), as Syncative asks Google Drive's change log once per sync. The stream is the one Koofr's open-source Vault app follows (vault-core/src/eventstream in github.com/koofr/vault): wss://<endpoint>/events?wsauth=true, an "auth" message carrying the HTTP Authorization header, a "register" of a mount and a path, then "event" messages naming changed files by their path below it. The server keeps nothing for a client: a position names the connection it was taken on, and one of an earlier connection isn't known.

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fshttp"
)

const (
	// eventsKept bounds the changes kept per connection; a position older than them isn't known.
	eventsKept = 4096
	// eventsPing is how often the connection is checked, as often as Vault pings.
	eventsPing = 30 * time.Second
	// eventsWait bounds the wait for the stream to connect, authenticate and register, and for a ping's answer.
	eventsWait = 20 * time.Second
	// eventsRetryMax bounds the pause between attempts to connect.
	eventsRetryMax = time.Minute
)

// eventChange is one path the stream reported, from the root. relist: the event doesn't tell what changed (fileRefreshed: something below its path; an unknown type).
type eventChange struct {
	path   string
	kind   fs.EntryType
	relist bool
}

// eventLog is what the stream reported on its current connection.
type eventLog struct {
	ctx   context.Context
	stop  context.CancelFunc
	start sync.Once

	mu sync.Mutex
	// conn names the current connection, live while it is open and registered.
	conn string
	live bool
	// first is the number of the first change kept in changes, counted from the connection's start.
	first   int
	changes []eventChange
	// failures counts the attempts to connect that failed or ended, err tells why the last one did.
	failures int
	err      error
	// changed is closed and replaced whenever live or failures change.
	changed chan struct{}
}

func newEventLog() *eventLog {
	ctx, stop := context.WithCancel(context.Background())
	return &eventLog{ctx: ctx, stop: stop, changed: make(chan struct{})}
}

// signal wakes the callers waiting in position; l.mu is held.
func (l *eventLog) signal() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// connected starts a new connection's log.
func (l *eventLog) connected() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conn = strconv.FormatInt(time.Now().UnixNano(), 36)
	l.live = true
	l.first = 0
	l.changes = nil
	l.signal()
}

// ended records that an attempt to connect failed, or that the connection ended, with err.
func (l *eventLog) ended(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.live = false
	l.changes = nil
	l.failures++
	l.err = err
	l.signal()
}

func (l *eventLog) add(changes []eventChange) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.changes = append(l.changes, changes...)
	if over := len(l.changes) - eventsKept; over > 0 {
		l.changes = slices.Delete(l.changes, 0, over)
		l.first += over
	}
}

// positionLocked is where the log stands now; l.mu is held.
func (l *eventLog) positionLocked() string {
	return l.conn + "." + strconv.Itoa(l.first+len(l.changes))
}

// position returns where the log stands now, once the stream is live; an error when the next attempt to connect fails or none succeeds within eventsWait.
func (l *eventLog) position(ctx context.Context) (string, error) {
	timer := time.NewTimer(eventsWait)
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

// since returns the changes after position `at` and the position after them; ok false when the log doesn't reach back to it (another connection, too old, or the stream is down).
func (l *eventLog) since(at string) (changes []eventChange, next string, ok bool) {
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
	return slices.Clone(l.changes[count-l.first:]), l.positionLocked(), true
}

// ChangesStartToken returns where the event stream stands now, for ChangesSince; the first call starts following it.
func (f *Fs) ChangesStartToken(ctx context.Context) (string, error) {
	l := f.events
	l.start.Do(func() { go f.followEvents(l.ctx) })
	return l.position(ctx)
}

// ChangesSince calls notifyFunc for every path below the root that the stream reported after position since, as ChangeNotify does, and returns the position after them; "" when the stream can't tell: since is of an earlier connection or too old, the stream is down, or an event didn't say what changed.
func (f *Fs) ChangesSince(ctx context.Context, notifyFunc func(string, fs.EntryType), since string) (string, error) {
	changes, next, ok := f.events.since(since)
	if !ok {
		return "", nil
	}
	for _, c := range changes {
		if c.relist {
			return "", nil
		}
	}
	for _, c := range changes {
		notifyFunc(c.path, c.kind)
	}
	return next, nil
}

// Shutdown stops following the event stream.
func (f *Fs) Shutdown(ctx context.Context) error {
	f.events.stop()
	return nil
}

// followEvents keeps a connection to the event stream open until ctx ends, connecting again after a pause when it drops.
func (f *Fs) followEvents(ctx context.Context) {
	pause := time.Second
	for ctx.Err() == nil {
		begun := time.Now()
		err := f.followConnection(ctx)
		f.events.ended(err)
		if ctx.Err() != nil {
			return
		}
		fs.Debugf(f, "Event stream: %v", err)
		if time.Since(begun) > eventsRetryMax {
			pause = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		pause = min(2*pause, eventsRetryMax)
	}
}

// eventMessage is a message of the event stream, of those fields Syncative reads.
type eventMessage struct {
	Action     string `json:"action"`
	RequestID  int    `json:"requestId"`
	ListenerID int64  `json:"listenerId"`
	Event      struct {
		Type    string `json:"type"`
		Path    string `json:"path"`
		NewPath string `json:"newPath"`
		File    struct {
			Type string `json:"type"`
		} `json:"file"`
	} `json:"event"`
}

// eventsURL is the address of the event stream of f's endpoint.
func (f *Fs) eventsURL() (string, error) {
	u, err := url.Parse(f.opt.Endpoint)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/events"
	u.RawQuery = "wsauth=true"
	return u.String(), nil
}

// followConnection opens one connection, registers for the root and records its events until it fails or ctx ends.
func (f *Fs) followConnection(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	address, err := f.eventsURL()
	if err != nil {
		return err
	}
	dialCtx, dialCancel := context.WithTimeout(ctx, eventsWait)
	conn, _, err := websocket.Dial(dialCtx, address, &websocket.DialOptions{HTTPClient: fshttp.NewClient(ctx)})
	dialCancel()
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)
	send := func(message any) error {
		sendCtx, sendCancel := context.WithTimeout(ctx, eventsWait)
		defer sendCancel()
		return wsjson.Write(sendCtx, conn, message)
	}
	err = send(map[string]string{"action": "auth", "authorization": f.client.HTTPClient.Headers.Get("Authorization")})
	if err != nil {
		return fmt.Errorf("authenticate: %w", err)
	}
	// Until registered, every message has to come within eventsWait.
	setup, setupCancel := context.WithTimeout(ctx, eventsWait)
	defer setupCancel()
	const requestID = 1
	var listener int64
	registered := false
	for {
		readCtx := ctx
		if !registered {
			readCtx = setup
		}
		var message eventMessage
		err := wsjson.Read(readCtx, conn, &message)
		if err != nil {
			if !registered && setup.Err() != nil {
				return errors.New("no answer to the sign-in or registration")
			}
			return err
		}
		switch message.Action {
		case "authenticated":
			err := send(map[string]any{"action": "register", "requestId": requestID, "mountId": f.mountID, "path": f.fullPath("")})
			if err != nil {
				return fmt.Errorf("register: %w", err)
			}
		case "registered":
			if message.RequestID != requestID || registered {
				continue
			}
			registered, listener = true, message.ListenerID
			setupCancel()
			f.events.connected()
			fs.Debugf(f, "Event stream connected")
			go f.pingEvents(ctx, cancel, conn, send)
		case "event":
			if registered && message.ListenerID == listener {
				f.events.add(f.eventChanges(message))
			}
		}
	}
}

// pingEvents checks the connection every eventsPing until ctx ends, and cancels it when a ping goes unanswered. Like Vault it also sends the stream's own "ping" message.
func (f *Fs) pingEvents(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn, send func(any) error) {
	ticker := time.NewTicker(eventsPing)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		pingCtx, pingCancel := context.WithTimeout(ctx, eventsWait)
		err := conn.Ping(pingCtx)
		pingCancel()
		if err == nil {
			err = send(map[string]string{"action": "ping"})
		}
		if err != nil {
			fs.Debugf(f, "Event stream: ping: %v", err)
			cancel()
			return
		}
	}
}

// eventChanges are the paths event message m names, from the root. Event paths are relative to the registered path, which is the root (Vault joins them the same way).
func (f *Fs) eventChanges(m eventMessage) []eventChange {
	kind := fs.EntryObject
	if m.Event.File.Type == "dir" {
		kind = fs.EntryDirectory
	}
	at := func(p string) eventChange {
		return eventChange{path: f.opt.Enc.ToStandardPath(strings.Trim(p, "/")), kind: kind}
	}
	switch m.Event.Type {
	case "fileCreated", "fileRemoved":
		return []eventChange{at(m.Event.Path)}
	case "fileCopied":
		return []eventChange{at(m.Event.NewPath)}
	case "fileMoved":
		return []eventChange{at(m.Event.Path), at(m.Event.NewPath)}
	case "fileTagsUpdated", "fileSyncDone":
		return nil
	}
	fs.Debugf(f, "Event stream: %q event for %q, the next query lists", m.Event.Type, m.Event.Path)
	return []eventChange{{relist: true}}
}

// Check the interfaces are satisfied
var _ fs.Shutdowner = (*Fs)(nil)
