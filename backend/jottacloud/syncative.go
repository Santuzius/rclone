package jottacloud

// Added for Syncative: Jottacloud's event stream, followed in the background from the first ChangesStartToken on, and one-off queries of what it reported (ChangesSince), as Syncative asks Google Drive's change log once per sync; lib/eventlog keeps what it reported. The stream is the one Jottacloud's own desktop client follows (package jnote of jottad, from the CLI's binary): wss://websocket.jottacloud.com/ws/{user}/{OAuth access token}, {"SUBSCRIBE":{"PATH":"ALL","UA":…}}, answered with a "SUBSCRIBE" message, then "EVENT" messages naming changed files by their absolute path (/{user}/{device}/{mountpoint}/…), and {"PING":"Ok"} answered with "PONG". The message format follows ttyridal's "Jotta protocol" wiki (github.com/ttyridal/jottalib) and the crate akeamc/jotta (jotta/src/events.rs).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/lib/eventlog"
)

const (
	// eventsURL is the address of the event stream, followed by the user name and the access token.
	eventsURL = "wss://websocket.jottacloud.com/ws/"
	// eventsPing is how often the connection is checked; the server answers every ping.
	eventsPing = 20 * time.Second
)

// ChangesStartToken returns where the event stream stands now, for ChangesSince; the first call starts following it.
func (f *Fs) ChangesStartToken(ctx context.Context) (string, error) {
	return f.events.StartToken(ctx, f, f.followConnection)
}

// ChangesSince calls notifyFunc for every path below the root that the stream reported after position since, as ChangeNotify does, and returns the position after them; "" when the stream can't tell: since is of an earlier connection or too old, the stream is down, or an event didn't say what changed.
func (f *Fs) ChangesSince(ctx context.Context, notifyFunc func(string, fs.EntryType), since string) (string, error) {
	return f.events.ChangesSince(notifyFunc, since), nil
}

// eventMessage is a message of the event stream, of those fields Syncative reads.
type eventMessage struct {
	Error     string          `json:"error"`
	Subscribe json.RawMessage `json:"SUBSCRIBE"`
	Pong      json.RawMessage `json:"PONG"`
	Event     *struct {
		Type string `json:"ST"`
		Data struct {
			From string `json:"FROM"`
			To   string `json:"TO"`
		} `json:"D"`
	} `json:"EVENT"`
}

// followConnection opens one connection with the current access token, subscribes and records its events until it fails or ctx ends.
func (f *Fs) followConnection(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	token, err := f.tokenSource.Token()
	if err != nil {
		return fmt.Errorf("token: %w", err)
	}
	dialCtx, dialCancel := context.WithTimeout(ctx, eventlog.Wait)
	conn, _, err := websocket.Dial(dialCtx, eventsURL+url.PathEscape(f.user)+"/"+url.PathEscape(token.AccessToken), &websocket.DialOptions{HTTPClient: fshttp.NewClient(ctx)})
	dialCancel()
	if err != nil {
		// The error names the address, which holds the access token.
		return errors.New("connect: " + strings.ReplaceAll(err.Error(), url.PathEscape(token.AccessToken), "…"))
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)
	send := func(message any) error {
		data, err := json.Marshal(message)
		if err != nil {
			return err
		}
		sendCtx, sendCancel := context.WithTimeout(ctx, eventlog.Wait)
		defer sendCancel()
		// Not wsjson.Write, whose trailing newline the server takes for no ping.
		return conn.Write(sendCtx, websocket.MessageText, data)
	}
	err = send(map[string]any{"SUBSCRIBE": map[string]string{"PATH": "ALL", "UA": fs.GetConfig(ctx).UserAgent}})
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	// Until subscribed, every message has to come within eventlog.Wait.
	setup, setupCancel := context.WithTimeout(ctx, eventlog.Wait)
	defer setupCancel()
	subscribed := false
	var lastRead atomic.Int64
	for {
		readCtx := ctx
		if !subscribed {
			readCtx = setup
		}
		var message eventMessage
		err := wsjson.Read(readCtx, conn, &message)
		if err != nil {
			if !subscribed && setup.Err() != nil {
				return errors.New("no answer to the subscription")
			}
			return err
		}
		lastRead.Store(time.Now().UnixNano())
		switch {
		case message.Error != "":
			return fmt.Errorf("server: %s", message.Error)
		case message.Subscribe != nil && !subscribed:
			subscribed = true
			setupCancel()
			f.events.Connected()
			fs.Debugf(f, "Event stream connected")
			go f.pingEvents(ctx, cancel, send, &lastRead)
		case message.Event != nil && subscribed:
			f.events.Add(f.eventChanges(message.Event.Type, message.Event.Data.From, message.Event.Data.To))
		}
	}
}

// pingEvents sends the stream's ping every eventsPing until ctx ends, and cancels the connection when nothing came for longer than a ping's answer may take.
func (f *Fs) pingEvents(ctx context.Context, cancel context.CancelFunc, send func(any) error, lastRead *atomic.Int64) {
	ticker := time.NewTicker(eventsPing)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if silent := time.Since(time.Unix(0, lastRead.Load())); silent > eventsPing+eventlog.Wait {
			fs.Debugf(f, "Event stream: nothing for %v", silent.Round(time.Second))
			cancel()
			return
		}
		if err := send(map[string]string{"PING": "Ok"}); err != nil {
			fs.Debugf(f, "Event stream: ping: %v", err)
			cancel()
			return
		}
	}
}

// relative is absolute event path p from the root, below says whether p is the root or below it, above whether p holds the root.
func (f *Fs) relative(p string) (rel string, below, above bool) {
	base := f.filePathRaw("", true)
	switch {
	case p == base:
		return "", true, false
	case strings.HasPrefix(p, base+"/"):
		return f.opt.Enc.ToStandardPath(p[len(base)+1:]), true, false
	case p != "" && strings.HasPrefix(base, strings.TrimSuffix(p, "/")+"/"):
		return "", false, true
	}
	return "", false, false
}

// eventChanges are the paths below the root that an event of type typ names with its paths from and to. Paths outside the root are left out; a change to a folder that holds the root, or an event of another type naming a path below it, makes the next query list.
func (f *Fs) eventChanges(typ, from, to string) []eventlog.Change {
	var kind fs.EntryType
	var paths []string
	switch typ {
	case "NEW_UPLOAD", "DELETE", "RESTORE", "HARD_DELETE", "HARD_DELETE_FILE":
		kind, paths = fs.EntryObject, []string{from}
	case "MOVE_FILE":
		kind, paths = fs.EntryObject, []string{from, to}
	case "COPY":
		kind, paths = fs.EntryObject, []string{to}
	case "CREATE_DIR", "DELETE_DIR", "RESTORE_DIR", "HARD_DELETE_DIR":
		kind, paths = fs.EntryDirectory, []string{from}
	case "MOVE_DIR":
		kind, paths = fs.EntryDirectory, []string{from, to}
	}
	var changes []eventlog.Change
	for _, p := range paths {
		rel, below, above := f.relative(p)
		switch {
		case below:
			changes = append(changes, eventlog.Change{Path: rel, Kind: kind})
		case above && kind == fs.EntryDirectory:
			fs.Debugf(f, "Event stream: %s of a folder holding the root, the next query lists", typ)
			return []eventlog.Change{{Relist: true}}
		}
	}
	if paths == nil {
		for _, p := range []string{from, to} {
			if _, below, _ := f.relative(p); below {
				fs.Debugf(f, "Event stream: %q event below the root, the next query lists", typ)
				return []eventlog.Change{{Relist: true}}
			}
		}
	}
	return changes
}
