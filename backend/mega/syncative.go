package mega

// Added for Syncative: one-off queries of the account's event stream, which go-mega follows in the background to keep its node tree current (its change log, changelog.go in github.com/Santuzius/go-mega). ItemChangesSince reports the changed nodes by handle, as listings name them (Object.ID); ChangesSince names the folders that changed by path, for mounts. A position of an earlier run isn't known: go-mega fetches the tree anew at login.

import (
	"context"
	"fmt"
	"path"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/t3rm1n4l/go-mega"
)

// ItemChange is one node of the change log as it is now, named by handle as listings name it.
type ItemChange struct {
	ID string
	// ParentID is the handle of the folder holding the node.
	ParentID string
	// Name in rclone's standard encoding, as listings give it.
	Name    string
	IsDir   bool
	ModTime time.Time
	// Gone: deleted, in the rubbish bin, or an older version of a file, with everything below it.
	Gone bool
}

// ChangesRoot returns the handle of folder dir below the root; fs.ErrorDirNotFound when it is missing.
func (f *Fs) ChangesRoot(ctx context.Context, dir string) (string, error) {
	node, err := f.lookupDir(ctx, dir)
	if err != nil {
		return "", err
	}
	return node.GetHash(), nil
}

// LatestItemEvent returns where the change log stands now, for ItemChangesSince.
func (f *Fs) LatestItemEvent(ctx context.Context) (string, error) {
	return f.ChangesStartToken(ctx)
}

// ItemChangesSince returns the nodes that changed after position since, and the position after them. relist: the log doesn't reach back to since; next is then where it stands now.
func (f *Fs) ItemChangesSince(ctx context.Context, since string) (next string, relist bool, items []ItemChange, err error) {
	if err := f.streamError(); err != nil {
		return "", false, nil, err
	}
	next, changes, ok := f.srv.ChangesSince(since)
	if !ok {
		return next, true, nil, nil
	}
	for _, c := range changes {
		items = append(items, f.itemChange(c.Hash))
	}
	return next, false, items, nil
}

// itemChange is node `hash` as ItemChangesSince reports it.
func (f *Fs) itemChange(hash string) ItemChange {
	node := f.srv.FS.HashLookup(hash)
	parents, ok := f.inDrive(node)
	if !ok {
		return ItemChange{ID: hash, Gone: true}
	}
	change := ItemChange{
		ID:       hash,
		ParentID: parents[0].GetHash(),
		Name:     f.opt.Enc.ToStandardName(node.GetName()),
		IsDir:    node.GetType() != mega.FILE,
		// The time listings give (List, Object.ModTime).
		ModTime: node.GetTimeStamp(),
	}
	if t, ok := node.GetModTime(); ok && !change.IsDir {
		change.ModTime = t
	}
	return change
}

// inDrive returns the nodes above node, nearest first, when it is a file or folder of the cloud drive: not deleted, not in the rubbish bin, not an older version (a child of a file).
func (f *Fs) inDrive(node *mega.Node) ([]*mega.Node, bool) {
	if node == nil {
		return nil, false
	}
	parents, attached := f.srv.FS.Parents(node)
	if !attached || len(parents) == 0 || parents[len(parents)-1] != f.srv.FS.GetRoot() {
		return nil, false
	}
	for _, p := range parents {
		if p.GetType() == mega.FILE {
			return nil, false
		}
	}
	return parents, true
}

// ChangesStartToken returns where the change log stands now, for ChangesSince.
func (f *Fs) ChangesStartToken(ctx context.Context) (string, error) {
	if err := f.streamError(); err != nil {
		return "", err
	}
	return f.srv.ChangePosition(), nil
}

// streamError tells why the node tree stopped following the event stream (the session ended); nil while it follows.
func (f *Fs) streamError() error {
	if err := f.srv.StreamError(); err != nil {
		return fmt.Errorf("mega: the node tree no longer follows the account's changes: %w", err)
	}
	return nil
}

// ChangesSince calls notifyFunc for the folders below the root that changed after position since: the folder a changed node left, the folder holding it now, and a changed folder itself. Returns the position after them; "" when the log doesn't reach back to since.
func (f *Fs) ChangesSince(ctx context.Context, notifyFunc func(string, fs.EntryType), since string) (string, error) {
	if err := f.streamError(); err != nil {
		return "", err
	}
	next, changes, ok := f.srv.ChangesSince(since)
	if !ok {
		return "", nil
	}
	root, err := f.findRoot(ctx, false)
	if err != nil {
		return "", err
	}
	for _, c := range changes {
		if c.OldParent != "" {
			if dir, ok := f.pathBelow(root, f.srv.FS.HashLookup(c.OldParent)); ok {
				notifyFunc(dir, fs.EntryDirectory)
			}
		}
		node := f.srv.FS.HashLookup(c.Hash)
		if p, ok := f.pathBelow(root, node); ok {
			notifyFunc(parentDir(p), fs.EntryDirectory)
			if node.GetType() != mega.FILE {
				notifyFunc(p, fs.EntryDirectory)
			}
		}
	}
	return next, nil
}

// pathBelow returns the path of node from root, when it is root or below it in the cloud drive; "" for root itself.
func (f *Fs) pathBelow(root, node *mega.Node) (string, bool) {
	if node == root {
		return "", node != nil
	}
	parents, ok := f.inDrive(node)
	if !ok {
		return "", false
	}
	names := []string{f.opt.Enc.ToStandardName(node.GetName())}
	for _, p := range parents {
		if p == root {
			for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
				names[i], names[j] = names[j], names[i]
			}
			return path.Join(names...), true
		}
		names = append(names, f.opt.Enc.ToStandardName(p.GetName()))
	}
	return "", false
}

// parentDir is the folder holding p, "" for the root.
func parentDir(p string) string {
	if dir := path.Dir(p); dir != "." {
		return dir
	}
	return ""
}
