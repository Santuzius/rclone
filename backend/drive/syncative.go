package drive

// Added for Syncative: what the change log needs beyond the directory cache to name every path a change touches. The log names a change by the item's ID and its parents' IDs, and ChangeNotify places it through the directory cache, which knows folders only. A file deleted for good (the log gives no parents then) or moved where no known folder holds it would go unnamed, and so would a change to a shortcut's target, which listings show at the shortcut's path. changePaths remembers where listings and the log itself saw files and shortcuts.

import (
	"path"
	"sync"

	"google.golang.org/api/drive/v3"
)

// changePaths maps IDs to the paths listings and the change log gave them.
type changePaths struct {
	mu sync.Mutex
	// items maps the ID of a file, or of a shortcut (its own ID), to its path.
	items map[string]knownPath
	// targets maps the ID of a shortcut's target to the paths of the shortcuts pointing to it.
	targets map[string]map[string]bool
}

// knownPath is where an item was seen, and whether it is a folder (for a shortcut: whether its target is one).
type knownPath struct {
	path  string
	isDir bool
	// target is the ID of a shortcut's target; "" for other items.
	target string
}

func newChangePaths() *changePaths {
	return &changePaths{items: map[string]knownPath{}, targets: map[string]map[string]bool{}}
}

// saw records that a listing gave item info the path remote. Folders are left to the directory cache, except folder shortcuts, which it knows by their composite ID only.
func (c *changePaths) saw(remote string, info *drive.File) {
	isDir := info.MimeType == driveFolderType
	actual, shortcut := splitID(info.Id)
	if isDir && shortcut == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if shortcut == "" {
		c.items[actual] = knownPath{path: remote}
		return
	}
	c.setLocked(shortcut, knownPath{path: remote, isDir: isDir, target: actual})
}

// setLocked records item id at known, replacing where it was before.
func (c *changePaths) setLocked(id string, known knownPath) {
	c.forgetLocked(id)
	c.items[id] = known
	if known.target == "" {
		return
	}
	if c.targets[known.target] == nil {
		c.targets[known.target] = map[string]bool{}
	}
	c.targets[known.target][known.path] = known.isDir
}

// forgetLocked drops item id, and a shortcut's entry under its target.
func (c *changePaths) forgetLocked(id string) {
	old, ok := c.items[id]
	if !ok {
		return
	}
	delete(c.items, id)
	if old.target == "" {
		return
	}
	delete(c.targets[old.target], old.path)
	if len(c.targets[old.target]) == 0 {
		delete(c.targets, old.target)
	}
}

// pathsOf returns where item id was seen, and the paths of the shortcuts to it.
func (c *changePaths) pathsOf(id string) []knownPath {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []knownPath
	if known, ok := c.items[id]; ok {
		out = append(out, known)
	}
	for p, isDir := range c.targets[id] {
		out = append(out, knownPath{path: p, isDir: isDir})
	}
	return out
}

// folderShortcuts returns the paths of the folder shortcuts pointing to folder id.
func (c *changePaths) folderShortcuts(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for p, isDir := range c.targets[id] {
		if isDir {
			out = append(out, p)
		}
	}
	return out
}

// changed records where an item is after change, which the log placed at newPaths: a file or shortcut new to the log is added, one that left every known folder is forgotten. Folders stay with the directory cache.
func (c *changePaths) changed(change *drive.Change, newPaths []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := change.File
	if change.Removed || f == nil || f.Trashed || len(newPaths) == 0 {
		c.forgetLocked(change.FileId)
		return
	}
	known := knownPath{path: newPaths[0]}
	if f.MimeType == shortcutMimeType && f.ShortcutDetails != nil && f.ShortcutDetails.TargetId != "" {
		known.isDir = f.ShortcutDetails.TargetMimeType == driveFolderType
		known.target = f.ShortcutDetails.TargetId
	} else if f.MimeType == driveFolderType {
		return
	}
	c.setLocked(change.FileId, known)
}

// changeTargetPaths returns the paths below folder shortcuts that a change to an item with parent `parent` and standard name `name` names.
func (f *Fs) changeTargetPaths(parent, name string) []string {
	var out []string
	for _, p := range f.changePaths.folderShortcuts(parent) {
		out = append(out, path.Join(p, name))
	}
	return out
}
