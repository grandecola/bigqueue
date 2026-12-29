package bigqueue

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/grandecola/mmap"
)

const (
	cInt64Size       = 8
	cFilePerm        = 0744
	cDefaultConsumer = "__default__"
)

var (
	// ErrInvalidArenaSize is returned when persisted arena size
	// doesn't match with desired arena size.
	ErrInvalidArenaSize = errors.New("mismatch in arena size")
	// ErrDifferentQueues is returned when caller wants to copy
	// offsets from a consumer from a different queue.
	ErrDifferentQueues = errors.New("consumers from different queues")
)

// MmapQueue implements Queue interface.
type MmapQueue struct {
	conf      *bqConfig
	am        *arenaManager
	md        *metadata
	consumers map[string]*consumerState
	dc        *consumerState
	head      arenaCursor // logical starting position for new consumers
	tail      arenaCursor // committed write position
	mutOps    int64
	lastFlush time.Time

	lock  sync.Mutex // protects bigqueue
	drain chan struct{}
	quit  chan struct{}
	wg    sync.WaitGroup

	br bytesReader
	sr stringReader
	bw bytesWriter
	sw stringWriter
}

// NewMmapQueue constructs a new persistent queue.
func NewMmapQueue(dir string, opts ...Option) (*MmapQueue, error) {
	complete := false

	conf := newConfig()
	for _, opt := range opts {
		if err := opt(conf); err != nil {
			return nil, err
		}
	}

	md, err := newMetadata(dir, conf.arenaSize)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !complete {
			_ = md.close()
		}
	}()

	existingSize := md.getArenaSize()
	if existingSize != 0 && existingSize != conf.arenaSize {
		return nil, ErrInvalidArenaSize
	}

	tailID, tailOffset := md.getTail()
	am, index, err := newArenaManager(dir, conf, tailID, tailOffset)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !complete {
			_ = am.close()
		}
	}()

	bq := &MmapQueue{
		conf:      conf,
		am:        am,
		md:        md,
		consumers: make(map[string]*consumerState, len(md.co)),
		tail:      arenaCursor{node: index.nodes[tailID], offset: tailOffset},
		drain:     make(chan struct{}, 1),
		quit:      make(chan struct{}),
	}
	if err := bq.restoreConsumers(index); err != nil {
		return nil, err
	}

	// Preserve eager allocation for a new queue. A reopened empty tail can
	// be created or extended on first write, including after a process crash.
	if existingSize == 0 || bq.tail.node.initialized {
		if err := am.mapArena(bq.tail.node, bq.head.node, bq.tail.node); err != nil {
			return nil, err
		}
	}
	if existingSize == 0 {
		md.putArenaSize(conf.arenaSize)
	}
	bq.dc, err = bq.consumer(cDefaultConsumer, bq.head)
	if err != nil {
		return nil, fmt.Errorf("initializing default consumer: %w", err)
	}
	bq.gc()
	bq.wg.Add(1)
	go bq.periodicFlush()

	complete = true
	return bq, nil
}

// restoreConsumers binds v1 offsets to the canonical arena nodes. If only an
// obsolete prefix is missing, existing consumers can still resume and GC can
// repair the logical head before new consumers are created.
func (q *MmapQueue) restoreConsumers(index arenaIndex) error {
	headID, headOffset := q.md.getHead()
	if headID >= index.firstReadable {
		head, err := q.restoreCursor(index, headID, headOffset)
		if err != nil {
			return fmt.Errorf("restoring global head: %w", err)
		}
		q.head = head
	}
	for name, base := range q.md.co {
		id, offset := q.md.getConsumerHead(base)
		position, err := q.restoreCursor(index, id, offset)
		if err != nil {
			return fmt.Errorf("restoring consumer %q: %w", name, err)
		}
		q.consumers[name] = &consumerState{base: base, position: position}
	}
	return nil
}

func (q *MmapQueue) restoreCursor(index arenaIndex, id, offset int) (arenaCursor, error) {
	node := index.nodes[id]
	if node == nil || id < index.firstReadable {
		err := fmt.Errorf("arena %d is outside the readable range starting at %d: %w",
			id, index.firstReadable, os.ErrNotExist)
		return arenaCursor{}, err
	}
	position := arenaCursor{node: node, offset: offset}
	if offset < 0 || offset >= q.conf.arenaSize || q.tail.before(position) {
		return arenaCursor{}, fmt.Errorf("invalid position (%d,%d)", id, offset)
	}
	return position, nil
}

// consumer finds shared state or initializes it at start. Callers must hold
// the queue lock after construction.
func (q *MmapQueue) consumer(name string, start arenaCursor) (*consumerState, error) {
	if state, ok := q.consumers[name]; ok {
		return state, nil
	}
	if start.node == nil {
		return nil, fmt.Errorf("consumer %q starts in an unavailable arena: %w", name, os.ErrNotExist)
	}
	base, err := q.md.getConsumer(name, start.node.id, start.offset)
	if err != nil {
		return nil, err
	}
	state := &consumerState{base: base, position: start}
	q.consumers[name] = state
	return state, nil
}

// NewConsumer creates a new consumer or finds an existing one with same name.
func (q *MmapQueue) NewConsumer(name string) (*Consumer, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	state, err := q.consumer(name, q.head)
	if err != nil {
		return nil, err
	}

	return &Consumer{mq: q, consumerState: state}, nil
}

// FromConsumer creates a new consumer or finds an existing one with same name.
// It also copies the offsets from the given consumer to this consumer.
func (q *MmapQueue) FromConsumer(name string, from *Consumer) (*Consumer, error) {
	if q != from.mq {
		return nil, ErrDifferentQueues
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	state, err := q.consumer(name, from.position)
	if err != nil {
		return nil, err
	}

	position := from.position
	q.md.putConsumerHead(state.base, position.node.id, position.offset)
	state.position = position

	return &Consumer{mq: q, consumerState: state}, nil
}

// getArena maps a node on demand. A cache miss triggers GC as in the v1
// queue, using committed cursors even if a write is still in progress.
func (q *MmapQueue) getArena(node *arenaNode) (*mmap.File, error) {
	if node.mapping == nil {
		if err := q.am.mapArena(node, q.head.node, q.tail.node); err != nil {
			return nil, err
		}
		q.gc()
	}
	return node.mapping, nil
}

// Close will close metadata and arena manager.
func (q *MmapQueue) Close() error {
	// wait for background go routines to finish.
	// we need to acquire lock afterwards so that we avoid a livelock
	// between periodic flush goroutine and Close() function.
	// A possible lock cycle is here:
	//        Close() after it has acquired the lock ->
	//     -> Close() waiting for periodic flush goroutine to stop ->
	//     -> Periodic flush goroutine is trying to acquire the lock ->
	//     -> Close() to release the lock
	close(q.quit)
	q.wg.Wait()

	q.lock.Lock()
	defer q.lock.Unlock()

	var retErr error
	if err := q.md.close(); err != nil {
		retErr = err
	}

	if err := q.am.close(); err != nil {
		retErr = err
	}

	return retErr
}

// Flush syncs the in memory content of bigqueue to disk.
func (q *MmapQueue) Flush() error {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.am.flush(); err != nil {
		return err
	}

	if err := q.md.flush(); err != nil {
		return err
	}

	q.mutOps = 0
	q.lastFlush = time.Now()
	return nil
}

func (q *MmapQueue) incrMutOps() {
	if q.conf.flushMutOps <= 0 {
		return
	}

	q.mutOps++
	if q.mutOps >= q.conf.flushMutOps {
		select {
		case q.drain <- struct{}{}:
		default:
		}
	}
}

// setupFlush sets up background go routine to periodically flush data.
func (q *MmapQueue) periodicFlush() {
	defer q.wg.Done()
	if q.conf.flushPeriod <= 0 && q.conf.flushMutOps <= 0 {
		return
	}

	timer := &time.Timer{C: make(chan time.Time)}
	if q.conf.flushPeriod > 0 {
		timer = time.NewTimer(q.conf.flushPeriod)
	}

	var drainFlag bool
	for {
		if q.conf.flushPeriod != 0 {
			if !drainFlag && !timer.Stop() {
				<-timer.C
			}

			timer.Reset(q.conf.flushPeriod)
			drainFlag = false
		}

		select {
		case <-q.quit:
			return
		case <-q.drain:
			_ = q.Flush()
		case <-timer.C:
			drainFlag = true
			_ = q.Flush()
		}
	}
}

// GC will trigger the garbage collection of the arena files.
func (q *MmapQueue) GC() {
	q.lock.Lock()
	defer q.lock.Unlock()

	q.gc()
}

// gc advances the persisted logical head before reclaiming the disk prefix.
// All registered consumers, including those without a live handle, pin data.
func (q *MmapQueue) gc() {
	keep := q.conf.maxArenasToKeep
	if keep <= 0 || len(q.consumers) == 0 {
		return
	}

	oldest := q.tail
	for _, consumer := range q.consumers {
		if consumer.position.before(oldest) {
			oldest = consumer.position
		}
	}
	q.head = oldest
	q.md.putHead(oldest.node.id, oldest.offset)
	if err := q.md.flush(); err != nil {
		return
	}
	q.am.removeBefore(oldest.node.id - keep)
}
