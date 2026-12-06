package drive

import (
	"testing"

	"google.golang.org/api/drive/v3"
)

func TestDirLeftPath(t *testing.T) {
	parents := map[string]string{"root": "", "a": "A", "b": "B"}
	parentPath := func(id string) (string, bool) {
		p, ok := parents[id]
		return p, ok
	}
	same := func(s string) string { return s }
	folder := func(name string, parent string) *drive.Change {
		return &drive.Change{File: &drive.File{Name: name, Parents: []string{parent}, MimeType: driveFolderType}}
	}
	trashed := folder("x", "a")
	trashed.File.Trashed = true
	for _, c := range []struct {
		name   string
		change *drive.Change
		cached string
		left   bool
	}{
		{"unchanged", folder("x", "a"), "A/x", false},
		{"unchanged at the root", folder("A", "root"), "A", false},
		{"renamed", folder("y", "a"), "A/x", true},
		{"moved", folder("x", "b"), "A/x", true},
		{"moved out of the known folders", folder("x", "elsewhere"), "A/x", true},
		{"trashed", trashed, "A/x", true},
		{"deleted", &drive.Change{Removed: true}, "A/x", true},
	} {
		if got := dirLeftPath(c.change, c.cached, parentPath, same); got != c.left {
			t.Errorf("%s: got %v, want %v", c.name, got, c.left)
		}
	}
}

func TestChangePaths(t *testing.T) {
	c := newChangePaths()
	c.saw("A/file.txt", &drive.File{Id: "f1", MimeType: "text/plain"})
	c.saw("A", &drive.File{Id: "d1", MimeType: driveFolderType})
	c.saw("A/link.txt", &drive.File{Id: joinID("t1", "s1"), MimeType: "text/plain"})
	c.saw("A/linked", &drive.File{Id: joinID("t2", "s2"), MimeType: driveFolderType})

	paths := func(id string) map[knownPath]bool {
		out := map[knownPath]bool{}
		for _, p := range c.pathsOf(id) {
			out[p] = true
		}
		return out
	}
	for _, w := range []struct {
		id   string
		want []knownPath
	}{
		{"f1", []knownPath{{path: "A/file.txt"}}},
		{"d1", nil},
		{"s1", []knownPath{{path: "A/link.txt", target: "t1"}}},
		{"t1", []knownPath{{path: "A/link.txt"}}},
		{"s2", []knownPath{{path: "A/linked", isDir: true, target: "t2"}}},
		{"t2", []knownPath{{path: "A/linked", isDir: true}}},
	} {
		got := paths(w.id)
		if len(got) != len(w.want) {
			t.Errorf("%s: got %v, want %v", w.id, got, w.want)
		}
		for _, p := range w.want {
			if !got[p] {
				t.Errorf("%s: %v missing from %v", w.id, p, got)
			}
		}
	}
	if got := c.folderShortcuts("t2"); len(got) != 1 || got[0] != "A/linked" {
		t.Errorf("folder shortcuts to t2: %v", got)
	}

	// A move to a known folder keeps the file; one out of every known folder, and a removal, forget it.
	c.changed(&drive.Change{FileId: "f1", File: &drive.File{Name: "file.txt"}}, []string{"B/file.txt"})
	if got := c.pathsOf("f1"); len(got) != 1 || got[0].path != "B/file.txt" {
		t.Errorf("moved: %v", got)
	}
	c.changed(&drive.Change{FileId: "f1", File: &drive.File{Name: "file.txt"}}, nil)
	if got := c.pathsOf("f1"); len(got) != 0 {
		t.Errorf("moved out: %v", got)
	}
	c.saw("A/file.txt", &drive.File{Id: "f1", MimeType: "text/plain"})
	c.changed(&drive.Change{FileId: "f1", Removed: true}, nil)
	if got := c.pathsOf("f1"); len(got) != 0 {
		t.Errorf("removed: %v", got)
	}

	// A file new to the log is learnt, so its later deletion for good is placed.
	c.changed(&drive.Change{FileId: "f2", File: &drive.File{Name: "new.txt", MimeType: "text/plain"}}, []string{"A/new.txt"})
	c.changed(&drive.Change{FileId: "f2", Removed: true}, nil)
	if got := c.pathsOf("f2"); len(got) != 0 {
		t.Errorf("new file removed: %v", got)
	}
	c.changed(&drive.Change{FileId: "f2", File: &drive.File{Name: "new.txt", MimeType: "text/plain"}}, []string{"A/new.txt"})
	if got := c.pathsOf("f2"); len(got) != 1 || got[0].path != "A/new.txt" {
		t.Errorf("new file: %v", got)
	}

	// A shortcut new to the log names its target's changes; moving it moves that path, removing it drops it.
	shortcut := func() *drive.Change {
		return &drive.Change{FileId: "s3", File: &drive.File{Name: "l3", MimeType: shortcutMimeType, ShortcutDetails: &drive.FileShortcutDetails{TargetId: "t3", TargetMimeType: driveFolderType}}}
	}
	c.changed(shortcut(), []string{"A/l3"})
	if got := c.folderShortcuts("t3"); len(got) != 1 || got[0] != "A/l3" {
		t.Errorf("new folder shortcut: %v", got)
	}
	c.changed(shortcut(), []string{"B/l3"})
	if got := c.folderShortcuts("t3"); len(got) != 1 || got[0] != "B/l3" {
		t.Errorf("moved folder shortcut: %v", got)
	}
	c.changed(&drive.Change{FileId: "s3", Removed: true}, nil)
	if got := c.pathsOf("t3"); len(got) != 0 {
		t.Errorf("removed shortcut: %v", got)
	}

	// Folders stay with the directory cache.
	c.changed(&drive.Change{FileId: "d2", File: &drive.File{Name: "D", MimeType: driveFolderType}}, []string{"D"})
	if got := c.pathsOf("d2"); len(got) != 0 {
		t.Errorf("folder: %v", got)
	}
}
