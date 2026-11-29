package koofr

import (
	"context"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/eventlog"
)

func testEventFs() *Fs {
	return &Fs{opt: Options{Enc: encoder.Display | encoder.EncodeBackSlash | encoder.EncodeInvalidUtf8}, events: eventlog.New()}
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
	l.Connected()
	start, err := l.Position(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	l.Add(f.eventChanges(eventOf("fileCreated", "/Docs/a.txt", "", "file")))
	l.Add(f.eventChanges(eventOf("fileMoved", "/Docs/Old", "/Other/New", "dir")))
	l.Add(f.eventChanges(eventOf("fileTagsUpdated", "/Docs/a.txt", "", "file")))
	l.Add(f.eventChanges(eventOf("fileCopied", "/Docs/a.txt", "/b.txt", "file")))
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
	l.Add(f.eventChanges(eventOf("fileRefreshed", "/Docs", "", "")))
	if _, next := changesSince(t, f, next); next != "" {
		t.Fatalf("after fileRefreshed: got position %q", next)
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
