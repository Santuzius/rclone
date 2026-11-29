package koofr

// Added for Syncative: Koofr's event stream, followed in the background from the first ChangesStartToken on, and one-off queries of what it reported (ChangesSince), as Syncative asks Google Drive's change log once per sync; lib/eventlog keeps what it reported. The stream is the one Koofr's open-source Vault app follows (vault-core/src/eventstream in github.com/koofr/vault): wss://<endpoint>/events?wsauth=true, an "auth" message carrying the HTTP Authorization header, a "register" of a mount and a path, then "event" messages naming changed files by their path below it.

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/lib/eventlog"
)

// eventsPing is how often the connection is checked, as often as Vault pings.
const eventsPing = 30 * time.Second

// ChangesStartToken returns where the event stream stands now, for ChangesSince; the first call starts following it.
func (f *Fs) ChangesStartToken(ctx context.Context) (string, error) {
	return f.events.StartToken(ctx, f, f.followConnection)
}

// ChangesSince calls notifyFunc for every path below the root that the stream reported after position since, as ChangeNotify does, and returns the position after them; "" when the stream can't tell: since is of an earlier connection or too old, the stream is down, or an event didn't say what changed.
func (f *Fs) ChangesSince(ctx context.Context, notifyFunc func(string, fs.EntryType), since string) (string, error) {
	return f.events.ChangesSince(notifyFunc, since), nil
}

// Shutdown stops following the event stream.
func (f *Fs) Shutdown(ctx context.Context) error {
	f.events.Stop()
	return nil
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
	dialCtx, dialCancel := context.WithTimeout(ctx, eventlog.Wait)
	conn, _, err := websocket.Dial(dialCtx, address, &websocket.DialOptions{HTTPClient: fshttp.NewClient(ctx)})
	dialCancel()
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)
	send := func(message any) error {
		sendCtx, sendCancel := context.WithTimeout(ctx, eventlog.Wait)
		defer sendCancel()
		return wsjson.Write(sendCtx, conn, message)
	}
	err = send(map[string]string{"action": "auth", "authorization": f.client.HTTPClient.Headers.Get("Authorization")})
	if err != nil {
		return fmt.Errorf("authenticate: %w", err)
	}
	// Until registered, every message has to come within eventlog.Wait.
	setup, setupCancel := context.WithTimeout(ctx, eventlog.Wait)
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
			f.events.Connected()
			fs.Debugf(f, "Event stream connected")
			go f.pingEvents(ctx, cancel, conn, send)
		case "event":
			if registered && message.ListenerID == listener {
				f.events.Add(f.eventChanges(message))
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
		pingCtx, pingCancel := context.WithTimeout(ctx, eventlog.Wait)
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
func (f *Fs) eventChanges(m eventMessage) []eventlog.Change {
	kind := fs.EntryObject
	if m.Event.File.Type == "dir" {
		kind = fs.EntryDirectory
	}
	at := func(p string) eventlog.Change {
		return eventlog.Change{Path: f.opt.Enc.ToStandardPath(strings.Trim(p, "/")), Kind: kind}
	}
	switch m.Event.Type {
	case "fileCreated", "fileRemoved":
		return []eventlog.Change{at(m.Event.Path)}
	case "fileCopied":
		return []eventlog.Change{at(m.Event.NewPath)}
	case "fileMoved":
		return []eventlog.Change{at(m.Event.Path), at(m.Event.NewPath)}
	case "fileTagsUpdated", "fileSyncDone":
		return nil
	}
	fs.Debugf(f, "Event stream: %q event for %q, the next query lists", m.Event.Type, m.Event.Path)
	return []eventlog.Change{{Relist: true}}
}

// Check the interfaces are satisfied
var _ fs.Shutdowner = (*Fs)(nil)
