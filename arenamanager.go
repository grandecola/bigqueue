package bigqueue

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/grandecola/mmap"
)

const cArenaFileSuffix = "_arena.dat"

// arenaNode represents a file in queue order, even when it is not mapped.
// The ID is stable across restarts and is also used in the v1 metadata.
type arenaNode struct {
	id          int
	next        *arenaNode
	initialized bool // The file can be opened without allocating space.

	mapping   *mmap.File
	mappedIdx int // Valid only while mapping is non-nil.
}

type arenaCursor struct {
	node   *arenaNode
	offset int
}

func (c arenaCursor) before(other arenaCursor) bool {
	return c.node.id < other.node.id || (c.node == other.node && c.offset < other.offset)
}

// arenaIndex is used only during recovery. Consumer cursors must be in the
// contiguous suffix ending at the persisted tail. An earlier GC can leave
// holes among the older, already consumed files.
type arenaIndex struct {
	nodes         map[int]*arenaNode
	firstReadable int
}

// arenaManager owns the disk-ordered node list and its independent mmap cache.
// The queue lock protects both during normal operation.
type arenaManager struct {
	dir    string
	conf   *bqConfig
	first  *arenaNode
	mapped []*arenaNode
}

// newArenaManager rebuilds the node list without mapping message data. Files
// past the committed tail can be left by an interrupted write and will be
// reused if a later write reaches their IDs.
func newArenaManager(dir string, conf *bqConfig, tailID, tailOffset int) (*arenaManager, arenaIndex, error) {
	if tailID < 0 || tailOffset < 0 || tailOffset >= conf.arenaSize {
		return nil, arenaIndex{}, fmt.Errorf("invalid tail position (%d,%d)", tailID, tailOffset)
	}

	dir = filepath.Clean(dir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, arenaIndex{}, fmt.Errorf("reading arena directory: %w", err)
	}

	nodes := make(map[int]*arenaNode)
	var ids []int
	for _, entry := range entries {
		prefix, ok := strings.CutSuffix(entry.Name(), cArenaFileSuffix)
		if !ok || entry.IsDir() {
			continue
		}
		id, err := strconv.Atoi(prefix)
		if err != nil || id < 0 || id > tailID || strconv.Itoa(id) != prefix {
			continue
		}
		// A zero-offset tail has no committed bytes. A killed writer may
		// already have created its file but not yet extended it.
		nodes[id] = &arenaNode{id: id, initialized: id != tailID || tailOffset != 0}
		ids = append(ids, id)
	}

	if nodes[tailID] == nil {
		if tailOffset != 0 {
			err := fmt.Errorf("missing arena %d for tail at offset %d: %w", tailID, tailOffset, os.ErrNotExist)
			return nil, arenaIndex{}, err
		}
		nodes[tailID] = &arenaNode{id: tailID}
		ids = append(ids, tailID)
	}

	slices.Sort(ids)
	firstReadable := tailID
	for i := len(ids) - 2; i >= 0 && ids[i] == firstReadable-1; i-- {
		firstReadable = ids[i]
	}

	for i := 1; i < len(ids); i++ {
		nodes[ids[i-1]].next = nodes[ids[i]]
	}

	manager := &arenaManager{dir: dir, conf: conf, first: nodes[ids[0]]}
	return manager, arenaIndex{nodes: nodes, firstReadable: firstReadable}, nil
}

func (m *arenaManager) arenaPath(node *arenaNode) string {
	return filepath.Join(m.dir, strconv.Itoa(node.id)+cArenaFileSuffix)
}

// mapArena maps a node on demand, evicting one unprotected mapping when the
// configured limit is reached. Eviction preserves the node and the file.
func (m *arenaManager) mapArena(node, head, tail *arenaNode) error {
	if limit := m.conf.maxInMemArenas; limit > 0 && len(m.mapped) >= limit {
		// At most two distinct nodes are protected and a nonzero limit is at least three.
		for _, candidate := range m.mapped {
			if candidate == head || candidate == tail {
				continue
			}
			if err := m.unloadArena(candidate); err != nil {
				return err
			}
			break
		}
	}

	file := m.arenaPath(node)
	var err error
	if node.initialized {
		node.mapping, err = openArena(file, m.conf.arenaSize)
	} else {
		node.mapping, err = newArena(file, m.conf.arenaSize)
	}
	if err != nil {
		return err
	}

	node.initialized = true
	node.mappedIdx = len(m.mapped)
	m.mapped = append(m.mapped, node)
	return nil
}

// unloadArena removes the mapping from the cache only after a successful unmap.
func (m *arenaManager) unloadArena(node *arenaNode) error {
	if node.mapping == nil {
		return nil
	}
	if err := node.mapping.Unmap(); err != nil {
		return fmt.Errorf("unmapping arena %d: %w", node.id, err)
	}

	last := len(m.mapped) - 1
	replacement := m.mapped[last]
	m.mapped[node.mappedIdx] = replacement
	replacement.mappedIdx = node.mappedIdx
	m.mapped[last] = nil
	m.mapped = m.mapped[:last]
	node.mapping = nil
	return nil
}

// removeBefore reclaims the existing prefix below limitID. The caller must
// sync the new logical head before removing files. Leave a failed removal at
// the front so that the next GC can retry it.
func (m *arenaManager) removeBefore(limitID int) {
	for m.first != nil && m.first.id < limitID {
		node := m.first
		if err := m.unloadArena(node); err != nil {
			return
		}
		if err := os.Remove(m.arenaPath(node)); err != nil && !os.IsNotExist(err) {
			return
		}
		m.first = node.next
		node.next = nil
	}
}

func (m *arenaManager) flush() error {
	for _, node := range m.mapped {
		if err := node.mapping.Flush(syscall.MS_SYNC); err != nil {
			return fmt.Errorf("flushing arena %d: %w", node.id, err)
		}
	}
	return nil
}

func (m *arenaManager) close() error {
	var retErr error
	for len(m.mapped) != 0 {
		last := len(m.mapped) - 1
		node := m.mapped[last]
		if err := m.unloadArena(node); err != nil {
			retErr = err
			m.mapped[last] = nil
			m.mapped = m.mapped[:last]
		}
	}
	return retErr
}
