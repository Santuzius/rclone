package filen

// Added for Syncative: queries of the account's event log (POST /v3/user/events), which Filen keeps across sessions and which names the item of each file and folder event by UUID (info.uuid, as listings name items). ItemChangesSince reports those items as they are now, read with /v3/file and /v3/dir, so Syncative can place them by the folders it knows without listing.
//
// The log answers newest first, 100 events per page, each older than the given Unix second; event IDs aren't in time order. A position is therefore a second and the UUIDs of the events since it already seen. It reaches back overlap seconds before the newest event seen, so an event written a little late with an earlier second (by another of Filen's servers, or still being stored) is still found.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/FilenCloudDienste/filen-sdk-go/filen/client"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/crypto"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/types"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/util"
	"github.com/rclone/rclone/fs"
	"golang.org/x/sync/errgroup"
)

// ItemChange is one item of the event log as it is now, named by UUID as listings name it (Object.ID, Directory.ID).
type ItemChange struct {
	ID string
	// ParentID is the UUID of the folder holding the item.
	ParentID string
	// Name in rclone's standard encoding, as listings give it.
	Name    string
	IsDir   bool
	ModTime time.Time
	// Gone: trashed, deleted or replaced by a newer version, with everything below it.
	Gone bool
}

// ChangesRoot returns the UUID of folder dir below the root, as listings name it; fs.ErrorDirNotFound when it is missing.
func (f *Fs) ChangesRoot(ctx context.Context, dir string) (string, error) {
	directory, err := f.filen.FindDirectory(ctx, f.resolvePath(f.Enc.FromStandardPath(dir)))
	if err != nil {
		return "", err
	}
	if directory == nil {
		return "", fs.ErrorDirNotFound
	}
	return directory.GetUUID(), nil
}

// LatestItemEvent returns where the event log stands now, for ItemChangesSince.
func (f *Fs) LatestItemEvent(ctx context.Context) (string, error) {
	page, err := f.eventPage(ctx, newestBound())
	if err != nil {
		return "", err
	}
	return position{}.after(page).String(), nil
}

// ItemChangesSince returns the items of the events after position since, and the position after them. relist: the log can't be followed from since (too many events, or all files were deleted at once); next is then where it stands now.
func (f *Fs) ItemChangesSince(ctx context.Context, since string) (next string, relist bool, items []ItemChange, err error) {
	from, err := parsePosition(since)
	if err != nil {
		return "", false, nil, err
	}
	var found []event
	// reached: the log reaches back to the position, by an event older than it or one it already saw. A log that ends before lost the events in between.
	reached := from.empty()
	bound := newestBound()
	for pages := 0; ; pages++ {
		if pages == maxEventPages {
			next, err = f.LatestItemEvent(ctx)
			return next, true, nil, err
		}
		page, err := f.eventPage(ctx, bound)
		if err != nil {
			return "", false, nil, err
		}
		older := false
		for _, e := range page {
			if e.Timestamp < from.from {
				older = true
				continue
			}
			if from.seen(e) {
				reached = true
				continue
			}
			if !slices.ContainsFunc(found, func(o event) bool { return o.UUID == e.UUID }) {
				found = append(found, e)
			}
		}
		if older {
			reached = true
			break
		}
		if len(page) < eventPageSize {
			break
		}
		// The next page repeats the oldest second of this one, which may go on beyond it; a page of one second only can't be followed further.
		oldest := page[len(page)-1].Timestamp
		if oldest+1 >= bound {
			next, err = f.LatestItemEvent(ctx)
			return next, true, nil, err
		}
		bound = oldest + 1
	}
	if !reached {
		fs.Debugf(f, "Event log: ends before position %s, events in between are gone", since)
		next, err = f.LatestItemEvent(ctx)
		return next, true, nil, err
	}
	for _, e := range found {
		if e.Type == "deleteAll" {
			next, err = f.LatestItemEvent(ctx)
			return next, true, nil, err
		}
	}
	items, err = f.itemsOf(ctx, found)
	if err != nil {
		return "", false, nil, err
	}
	return from.after(found).String(), false, items, nil
}

const (
	eventPageSize = 100
	// maxEventPages bounds a query to 5000 events; more since a position cost more requests than a listing.
	maxEventPages = 50
	// itemLookups is how many items are looked up at once.
	itemLookups = 8
	// overlap is how many seconds before the newest event seen a position reaches back.
	overlap = 60
	// maxSeen bounds the events a position keeps; with more in the overlap, it reaches back less far.
	maxSeen = 500
)

// newestBound is the bound of the log's first page: a day ahead, so a clock behind the server's still sees the newest events.
func newestBound() int64 {
	return time.Now().Unix() + 24*60*60
}

// event is one entry of the event log.
type event struct {
	UUID      string `json:"uuid"`
	Timestamp int64  `json:"timestamp"`
	Type      string `json:"type"`
	Info      struct {
		// UUID of the file or folder the event is about.
		UUID string `json:"uuid"`
	} `json:"info"`
}

// eventPage returns the newest events older than Unix second bound, newest first.
func (f *Fs) eventPage(ctx context.Context, bound int64) ([]event, error) {
	var out struct {
		Events []event `json:"events"`
	}
	err := f.pacer.Call(func() (bool, error) {
		_, err := f.filen.Client.RequestData(ctx, "POST", client.GatewayURL("/v3/user/events"), map[string]any{"filter": "all", "timestamp": bound}, &out)
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return nil, fmt.Errorf("filen: event log: %w", err)
	}
	slices.SortStableFunc(out.Events, func(a, b event) int { return int(b.Timestamp - a.Timestamp) })
	return out.Events, nil
}

// position is where the event log was read up to: every event older than second from was seen, and of the later ones those in known, by second.
type position struct {
	from  int64
	known map[int64][]string
}

// parsePosition reads a position, "from;second=uuid,uuid;second=…", or one of the earlier form "second:uuid,uuid" with the events of one second.
func parsePosition(s string) (position, error) {
	bad := fmt.Errorf("filen: bad event log position %q", s)
	if second, uuids, ok := strings.Cut(s, ":"); ok {
		n, err := strconv.ParseInt(second, 10, 64)
		if err != nil {
			return position{}, bad
		}
		p := position{from: n, known: map[int64][]string{}}
		if uuids != "" {
			p.known[n] = strings.Split(uuids, ",")
		}
		return p, nil
	}
	parts := strings.Split(s, ";")
	n, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return position{}, bad
	}
	p := position{from: n, known: map[int64][]string{}}
	for _, part := range parts[1:] {
		second, uuids, ok := strings.Cut(part, "=")
		n, err := strconv.ParseInt(second, 10, 64)
		if !ok || err != nil || uuids == "" {
			return position{}, bad
		}
		p.known[n] = strings.Split(uuids, ",")
	}
	return p, nil
}

func (p position) String() string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(p.from, 10))
	for _, second := range p.seconds() {
		fmt.Fprintf(&b, ";%d=%s", second, strings.Join(p.known[second], ","))
	}
	return b.String()
}

// seconds are the seconds with events seen, oldest first.
func (p position) seconds() []int64 {
	out := make([]int64, 0, len(p.known))
	for second := range p.known {
		out = append(out, second)
	}
	slices.Sort(out)
	return out
}

// empty: the position saw no event, as one of an empty log.
func (p position) empty() bool {
	return len(p.known) == 0
}

func (p position) seen(e event) bool {
	return e.Timestamp >= p.from && slices.Contains(p.known[e.Timestamp], e.UUID)
}

// after is the position once events, all at or after p.from, are seen too. It keeps the events of the overlap seconds before the newest, at most maxSeen of them.
func (p position) after(events []event) position {
	next := position{from: p.from, known: map[int64][]string{}}
	for second, uuids := range p.known {
		next.known[second] = slices.Clone(uuids)
	}
	for _, e := range events {
		if e.Timestamp >= next.from && !slices.Contains(next.known[e.Timestamp], e.UUID) {
			next.known[e.Timestamp] = append(next.known[e.Timestamp], e.UUID)
		}
	}
	seconds := next.seconds()
	if len(seconds) == 0 {
		return next
	}
	newest := seconds[len(seconds)-1]
	next.from = max(next.from, newest-overlap)
	count := 0
	for _, second := range seconds {
		count += len(next.known[second])
	}
	for _, second := range seconds {
		if second >= next.from && (count <= maxSeen || second == newest) {
			continue
		}
		if second >= next.from {
			// Every event of this second and before was seen; the position reaches back less far.
			next.from = second + 1
		}
		count -= len(next.known[second])
		delete(next.known, second)
	}
	return next
}

// itemKind tells whether an event of type t is about a file (false) or a folder (true); ok is false for events about no item, such as sign-ins.
func itemKind(t string) (isDir bool, ok bool) {
	switch t {
	case "fileUploaded", "fileVersioned", "fileRestored", "versionedFileRestored", "fileMoved", "fileRenamed", "fileMetadataChanged", "fileTrash", "fileRm", "deleteFilePermanently":
		return false, true
	case "folderTrash", "folderMoved", "folderRenamed", "folderMetadataChanged", "subFolderCreated", "baseFolderCreated", "folderRestored", "deleteFolderPermanently":
		return true, true
	}
	return false, false
}

// itemsOf returns the items events are about, as they are now, oldest event's item first.
func (f *Fs) itemsOf(ctx context.Context, events []event) ([]ItemChange, error) {
	type item struct {
		uuid  string
		isDir bool
	}
	var wanted []item
	for i := len(events) - 1; i >= 0; i-- {
		e := events[i]
		isDir, ok := itemKind(e.Type)
		if !ok || e.Info.UUID == "" {
			continue
		}
		it := item{e.Info.UUID, isDir}
		if !slices.Contains(wanted, it) {
			wanted = append(wanted, it)
		}
	}
	items := make([]ItemChange, len(wanted))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(itemLookups)
	for i, it := range wanted {
		g.Go(func() error {
			var err error
			if it.isDir {
				items[i], err = f.dirChange(gctx, it.uuid)
			} else {
				items[i], err = f.fileChange(gctx, it.uuid)
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return items, nil
}

// lookup posts {uuid} to the API's endpoint into out; gone: the item doesn't exist (any more).
func (f *Fs) lookup(ctx context.Context, endpoint, uuid string, out any) (gone bool, err error) {
	err = f.pacer.Call(func() (bool, error) {
		_, err := f.filen.Client.RequestData(ctx, "POST", client.GatewayURL(endpoint), map[string]any{"uuid": uuid}, out)
		if isNotFound(err) {
			return false, err
		}
		return shouldRetry(ctx, err)
	})
	if isNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("filen: %s %s: %w", endpoint, uuid, err)
	}
	return false, nil
}

// isNotFound: the API answered err for an item that doesn't exist, with code file_not_found or folder_not_found.
func isNotFound(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "file_not_found") || strings.Contains(err.Error(), "folder_not_found"))
}

func (f *Fs) fileChange(ctx context.Context, uuid string) (ItemChange, error) {
	var out struct {
		Parent    string `json:"parent"`
		Metadata  string `json:"metadata"`
		Trash     bool   `json:"trash"`
		Versioned bool   `json:"versioned"`
	}
	gone, err := f.lookup(ctx, "/v3/file", uuid, &out)
	if err != nil {
		return ItemChange{}, err
	}
	if gone || out.Trash || out.Versioned {
		return ItemChange{ID: uuid, Gone: true}, nil
	}
	decrypted, err := f.filen.DecryptMeta(crypto.EncryptedString(out.Metadata))
	if err != nil {
		return ItemChange{}, fmt.Errorf("filen: metadata of file %s: %w", uuid, err)
	}
	var meta types.FileMetadata
	if err := json.Unmarshal([]byte(decrypted), &meta); err != nil {
		return ItemChange{}, fmt.Errorf("filen: metadata of file %s: %w", uuid, err)
	}
	return ItemChange{
		ID:       uuid,
		ParentID: out.Parent,
		Name:     f.Enc.ToStandardName(meta.Name),
		ModTime:  util.TimestampToTime(int64(meta.LastModified)),
	}, nil
}

func (f *Fs) dirChange(ctx context.Context, uuid string) (ItemChange, error) {
	var out struct {
		Parent        string `json:"parent"`
		NameEncrypted string `json:"nameEncrypted"`
		Trash         bool   `json:"trash"`
	}
	gone, err := f.lookup(ctx, "/v3/dir", uuid, &out)
	if err != nil {
		return ItemChange{}, err
	}
	if gone || out.Trash {
		return ItemChange{ID: uuid, IsDir: true, Gone: true}, nil
	}
	decrypted, err := f.filen.DecryptMeta(crypto.EncryptedString(out.NameEncrypted))
	if err != nil {
		return ItemChange{}, fmt.Errorf("filen: name of folder %s: %w", uuid, err)
	}
	var meta types.DirectoryMetaData
	if err := json.Unmarshal([]byte(decrypted), &meta); err != nil {
		return ItemChange{}, fmt.Errorf("filen: name of folder %s: %w", uuid, err)
	}
	if meta.Name == "" {
		return ItemChange{}, errors.New("filen: folder " + uuid + " has no name")
	}
	return ItemChange{
		ID:       uuid,
		ParentID: out.Parent,
		Name:     f.Enc.ToStandardName(meta.Name),
		IsDir:    true,
	}, nil
}
