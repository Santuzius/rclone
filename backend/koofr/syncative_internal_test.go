package koofr

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/encoder"
)

func testEventFs() *Fs {
	return &Fs{opt: Options{Enc: encoder.Display | encoder.EncodeBackSlash | encoder.EncodeInvalidUtf8}, events: newEventLog()}
}

func eventOf(typ, path, newPath, fileType string) eventMessage {
	var m eventMessage
	m.Action = "event"
	m.Event.Type = typ
	m.Event.Path = path
	m.Event.NewPath = newPath
	m.Event.File.Type = fileType
	return m
}

type notified struct {
	path string
	kind fs.EntryType
}

func changesSince(t *testing.T, f *Fs, since string) ([]notified, string) {
	t.Helper()
	var got []notified
	next, err := f.ChangesSince(context.Background(), func(p string, kind fs.EntryType) {
		got = append(got, notified{p, kind})
	}, since)
	if err != nil {
		t.Fatal(err)
	}
	return got, next
}

func TestEventChanges(t *testing.T) {
	f := testEventFs()
	l := f.events
	l.connected()
	start, err := l.position(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	l.add(f.eventChanges(eventOf("fileCreated", "/Docs/a.txt", "", "file")))
	l.add(f.eventChanges(eventOf("fileMoved", "/Docs/Old", "/Other/New", "dir")))
	l.add(f.eventChanges(eventOf("fileTagsUpdated", "/Docs/a.txt", "", "file")))
	l.add(f.eventChanges(eventOf("fileCopied", "/Docs/a.txt", "/b.txt", "file")))
	got, next := changesSince(t, f, start)
	want := []notified{
		{"Docs/a.txt", fs.EntryObject},
		{"Docs/Old", fs.EntryDirectory},
		{"Other/New", fs.EntryDirectory},
		{"b.txt", fs.EntryObject},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	if again, same := changesSince(t, f, next); len(again) != 0 || same != next {
		t.Fatalf("nothing new: got %v, %q", again, same)
	}

	// A change nobody can name makes the next query list.
	l.add(f.eventChanges(eventOf("fileRefreshed", "/Docs", "", "")))
	if _, next := changesSince(t, f, next); next != "" {
		t.Fatalf("after fileRefreshed: got position %q", next)
	}
}

func TestEventPositions(t *testing.T) {
	f := testEventFs()
	l := f.events
	l.connected()
	start, _ := l.position(context.Background())
	for range eventsKept + 1 {
		l.add(f.eventChanges(eventOf("fileRemoved", "/x", "", "file")))
	}
	if _, next := changesSince(t, f, start); next != "" {
		t.Fatalf("older than the kept changes: got %q", next)
	}
	now, _ := l.position(context.Background())
	if _, next := changesSince(t, f, now); next != now {
		t.Fatalf("current position: got %q, want %q", next, now)
	}

	// A dropped connection forgets its positions, also once it is back.
	l.ended(errors.New("dropped"))
	if _, next := changesSince(t, f, now); next != "" {
		t.Fatalf("stream down: got %q", next)
	}
	l.connected()
	if _, next := changesSince(t, f, now); next != "" {
		t.Fatalf("earlier connection: got %q", next)
	}
	for _, bad := range []string{"", "x", "x.y"} {
		if _, next := changesSince(t, f, bad); next != "" {
			t.Fatalf("%q: got %q", bad, next)
		}
	}
}

func TestEventPositionWaits(t *testing.T) {
	l := newEventLog()
	done := make(chan error, 1)
	go func() {
		_, err := l.position(context.Background())
		done <- err
	}()
	// Failures recorded before the wait began don't count, so keep failing until it returns.
	for waiting := true; waiting; {
		l.ended(errors.New("refused"))
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("a failed attempt gave no error")
			}
			waiting = false
		case <-time.After(10 * time.Millisecond):
		}
	}
	go func() {
		_, err := l.position(context.Background())
		done <- err
	}()
	l.connected()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestEventsURL(t *testing.T) {
	for endpoint, want := range map[string]string{
		"https://app.koofr.net":      "wss://app.koofr.net/events?wsauth=true",
		"http://localhost:8080/x/":   "ws://localhost:8080/x/events?wsauth=true",
		"https://storage.rcs-rds.ro": "wss://storage.rcs-rds.ro/events?wsauth=true",
	} {
		f := &Fs{opt: Options{Endpoint: endpoint}}
		got, err := f.eventsURL()
		if err != nil || got != want {
			t.Errorf("%s: got %q, %v, want %q", endpoint, got, err, want)
		}
	}
}
