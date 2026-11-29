package filen

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPositionSkipsTheEventsOfItsSecondAlreadySeen(t *testing.T) {
	p, err := parsePosition("100:a,b")
	require.NoError(t, err)
	assert.True(t, p.seen(event{UUID: "a", Timestamp: 100}))
	assert.False(t, p.seen(event{UUID: "c", Timestamp: 100}))
	assert.False(t, p.seen(event{UUID: "a", Timestamp: 101}))

	next := p.after([]event{{UUID: "c", Timestamp: 100}})
	assert.Equal(t, "100:a,b,c", next.String())
	next = p.after([]event{{UUID: "d", Timestamp: 102}, {UUID: "e", Timestamp: 102}, {UUID: "c", Timestamp: 101}})
	assert.Equal(t, "102:d,e", next.String())
	assert.Equal(t, "100:a,b", p.after(nil).String())
}

func TestPositionOfAnEmptyLog(t *testing.T) {
	assert.Equal(t, "0:", position{}.after(nil).String())
	p, err := parsePosition("0:")
	require.NoError(t, err)
	assert.Empty(t, p.uuids)
	_, err = parsePosition("x")
	assert.Error(t, err)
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
