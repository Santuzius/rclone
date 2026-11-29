package jottacloud

import (
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/eventlog"
)

func TestEventChanges(t *testing.T) {
	f := &Fs{user: "u", root: "Docs", opt: Options{Device: "Jotta", Mountpoint: "Archive", Enc: encoder.Display}}
	f.setEndpoints()
	const base = "/u/Jotta/Archive"
	for _, c := range []struct {
		typ, from, to string
		want          []eventlog.Change
	}{
		{"NEW_UPLOAD", base + "/Docs/a.txt", "", []eventlog.Change{{Path: "a.txt", Kind: fs.EntryObject}}},
		{"MOVE_FILE", base + "/Docs/a.txt", base + "/Docs/sub/b.txt", []eventlog.Change{{Path: "a.txt", Kind: fs.EntryObject}, {Path: "sub/b.txt", Kind: fs.EntryObject}}},
		{"MOVE_FILE", base + "/Docs/a.txt", base + "/Other/a.txt", []eventlog.Change{{Path: "a.txt", Kind: fs.EntryObject}}},
		{"COPY", base + "/Other/a.txt", base + "/Docs/a.txt", []eventlog.Change{{Path: "a.txt", Kind: fs.EntryObject}}},
		{"MOVE_DIR", base + "/Docs/sub", base + "/Docs/sub2", []eventlog.Change{{Path: "sub", Kind: fs.EntryDirectory}, {Path: "sub2", Kind: fs.EntryDirectory}}},
		{"CREATE_DIR", base + "/Docs", "", []eventlog.Change{{Path: "", Kind: fs.EntryDirectory}}},
		{"DELETE", base + "/Docs2/a.txt", "", nil},
		{"NEW_UPLOAD", "/u/Jotta/Sync/Docs/a.txt", "", nil},
		// A move of a folder above the root, and an event Syncative doesn't know below it, make the next query list.
		{"MOVE_DIR", "/u/Jotta/Archive", "/u/Jotta/Old", []eventlog.Change{{Relist: true}}},
		{"SOMETHING_NEW", base + "/Docs/a.txt", "", []eventlog.Change{{Relist: true}}},
		{"SUBSCRIPTION_CHANGE", "", "", nil},
	} {
		got := f.eventChanges(c.typ, c.from, c.to)
		if len(got) != len(c.want) {
			t.Errorf("%s %s: got %v, want %v", c.typ, c.from, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s %s: got %v, want %v", c.typ, c.from, got, c.want)
			}
		}
	}
}
