package filen

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPositionSkipsTheEventsAlreadySeen(t *testing.T) {
	p, err := parsePosition("100;100=a,b")
	require.NoError(t, err)
	assert.True(t, p.seen(event{UUID: "a", Timestamp: 100}))
	assert.False(t, p.seen(event{UUID: "c", Timestamp: 100}))
	assert.False(t, p.seen(event{UUID: "a", Timestamp: 101}))

	assert.Equal(t, "100;100=a,b,c", p.after([]event{{UUID: "c", Timestamp: 100}}).String())
	next := p.after([]event{{UUID: "d", Timestamp: 102}, {UUID: "e", Timestamp: 102}, {UUID: "c", Timestamp: 101}})
	assert.Equal(t, "100;100=a,b;101=c;102=d,e", next.String())
	assert.Equal(t, "100;100=a,b", p.after(nil).String())
}

// An event that shows up late with an earlier second than the newest seen is still found, as long as it is within the overlap.
func TestPositionReachesBackTheOverlap(t *testing.T) {
	p, err := parsePosition("100;100=a")
	require.NoError(t, err)
	p = p.after([]event{{UUID: "b", Timestamp: 130}})
	assert.False(t, p.seen(event{UUID: "late", Timestamp: 120}))
	assert.Equal(t, int64(100), p.from)

	p = p.after([]event{{UUID: "c", Timestamp: 200}})
	assert.Equal(t, int64(200-overlap), p.from)
	assert.Equal(t, fmt.Sprintf("%d;200=c", 200-overlap), p.String())
}

// With more events in the overlap than a position keeps, it reaches back less far, never past the newest second.
func TestPositionKeepsAtMostMaxSeen(t *testing.T) {
	var events []event
	for i := range maxSeen {
		events = append(events, event{UUID: fmt.Sprint("o", i), Timestamp: 150})
	}
	events = append(events, event{UUID: "n1", Timestamp: 160}, event{UUID: "n2", Timestamp: 160})
	p := position{from: 140}.after(events)
	assert.Equal(t, int64(151), p.from)
	assert.Equal(t, "151;160=n1,n2", p.String())
}

func TestPositionOfAnEmptyLog(t *testing.T) {
	assert.Equal(t, "0", position{}.after(nil).String())
	p, err := parsePosition("0")
	require.NoError(t, err)
	assert.True(t, p.empty())
	_, err = parsePosition("x")
	assert.Error(t, err)
	_, err = parsePosition("1;x")
	assert.Error(t, err)
}

// Positions of the earlier form, the newest second and its events, still parse.
func TestEarlierPositionsParse(t *testing.T) {
	p, err := parsePosition("100:a,b")
	require.NoError(t, err)
	assert.Equal(t, "100;100=a,b", p.String())
	p, err = parsePosition("0:")
	require.NoError(t, err)
	assert.True(t, p.empty())
}

func TestEventsNameTheirKindOfItem(t *testing.T) {
	isDir, ok := itemKind("fileMoved")
	assert.True(t, ok)
	assert.False(t, isDir)
	isDir, ok = itemKind("subFolderCreated")
	assert.True(t, ok && isDir)
	_, ok = itemKind("login")
	assert.False(t, ok)
}
