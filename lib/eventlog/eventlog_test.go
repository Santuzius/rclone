package eventlog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
)

// since is ChangesSince of l, with the paths it notified.
func since(l *Log, at string) ([]string, string) {
	var got []string
	next := l.ChangesSince(func(p string, _ fs.EntryType) { got = append(got, p) }, at)
	return got, next
}

func TestChangesSince(t *testing.T) {
	l := New()
	l.Connected()
	start, err := l.Position(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	l.Add([]Change{{Path: "a"}, {Path: "b", Kind: fs.EntryDirectory}})
	got, next := since(l, start)
	if len(got) != 2 || got[0] != "a" || got[1] != "b" || next == "" {
		t.Fatalf("got %v, %q", got, next)
	}
	if again, same := since(l, next); len(again) != 0 || same != next {
		t.Fatalf("nothing new: got %v, %q", again, same)
	}

	// A change nobody can name makes the next query list.
	l.Add([]Change{{Relist: true}})
	if got, next := since(l, next); next != "" || len(got) != 0 {
		t.Fatalf("after a relist: got %v, %q", got, next)
	}
}

func TestPositions(t *testing.T) {
	l := New()
	l.Connected()
	start, _ := l.Position(context.Background())
	for range Kept + 1 {
		l.Add([]Change{{Path: "x"}})
	}
	if _, next := since(l, start); next != "" {
		t.Fatalf("older than the kept changes: got %q", next)
	}
	now, _ := l.Position(context.Background())
	if _, next := since(l, now); next != now {
		t.Fatalf("current position: got %q, want %q", next, now)
	}

	// A dropped connection forgets its positions, also once it is back.
	l.Ended(errors.New("dropped"))
	if _, next := since(l, now); next != "" {
		t.Fatalf("stream down: got %q", next)
	}
	l.Connected()
	if _, next := since(l, now); next != "" {
		t.Fatalf("earlier connection: got %q", next)
	}
	for _, bad := range []string{"", "x", "x.y"} {
		if _, next := since(l, bad); next != "" {
			t.Fatalf("%q: got %q", bad, next)
		}
	}
}

func TestPositionWaits(t *testing.T) {
	l := New()
	done := make(chan error, 1)
	go func() {
		_, err := l.Position(context.Background())
		done <- err
	}()
	// Failures recorded before the wait began don't count, so keep failing until it returns.
	for waiting := true; waiting; {
		l.Ended(errors.New("refused"))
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
		_, err := l.Position(context.Background())
		done <- err
	}()
	l.Connected()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
