package bigqueue

import (
	"errors"
	"math"
)

var (
	// ErrEmptyQueue is returned when dequeue is performed on an empty queue.
	ErrEmptyQueue = errors.New("queue is empty")

	errRecordBeyondTail = errors.New("bigqueue: record exceeds the committed tail")
)

// IsEmpty returns true when queue is empty for the default consumer.
func (q *MmapQueue) IsEmpty() bool {
	return q.isEmpty(q.dc)
}

func (q *MmapQueue) isEmpty(state *consumerState) bool {
	q.lock.Lock()
	defer q.lock.Unlock()

	return state.position == q.tail
}

// Dequeue removes an element from the queue and returns it.
// This function uses the default consumer to consume from the queue.
func (q *MmapQueue) Dequeue() ([]byte, error) {
	return q.dequeue(q.dc)
}

func (q *MmapQueue) dequeue(state *consumerState) ([]byte, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.br, state); err != nil {
		q.br.b = nil
		return nil, err
	}
	r := q.br.b
	q.br.b = nil
	return r, nil
}

// DequeueString removes a string element from the queue and returns it.
// This function uses the default consumer to consume from the queue.
func (q *MmapQueue) DequeueString() (string, error) {
	return q.dequeueString(q.dc)
}

func (q *MmapQueue) dequeueString(state *consumerState) (string, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.sr, state); err != nil {
		q.sr.sb.Reset()
		return "", err
	}
	r := q.sr.sb.String()
	q.sr.sb.Reset()
	return r, nil
}

// dequeueReader reads a whole record before advancing the shared consumer
// cursor and its v1 metadata. The caller holds the queue lock.
func (q *MmapQueue) dequeueReader(r reader, state *consumerState) error {
	if state.position == q.tail {
		return ErrEmptyQueue
	}

	position, length, err := q.readLength(state.position)
	if err != nil {
		return err
	}
	if length > math.MaxInt || !q.canRead(position, length) {
		return errRecordBeyondTail
	}

	r.grow(int(length))
	position, err = q.readBytes(r, position, int(length))
	if err != nil {
		return err
	}

	q.md.putConsumerHead(state.base, position.node.id, position.offset)
	state.position = position
	q.incrMutOps()
	return nil
}

// canRead checks the committed boundary before allocating a payload buffer.
// Complete arena sizes make this check possible without walking the node list.
func (q *MmapQueue) canRead(position arenaCursor, length uint64) bool {
	if position.node == nil || position.node.id > q.tail.node.id {
		return false
	}
	end := uint64(position.offset) + length
	arenaSize := uint64(q.conf.arenaSize)
	endArena := end / arenaSize
	tailDistance := uint64(q.tail.node.id - position.node.id)
	return endArena < tailDistance || (endArena == tailDistance && end%arenaSize <= uint64(q.tail.offset))
}

// readLength skips any padding left at the end of an arena. The v1 format
// always keeps the entire length prefix in a single arena.
func (q *MmapQueue) readLength(position arenaCursor) (arenaCursor, uint64, error) {
	if q.conf.arenaSize-position.offset < cInt64Size {
		position = arenaCursor{node: position.node.next}
	}
	if !q.canRead(position, cInt64Size) {
		return arenaCursor{}, 0, errRecordBeyondTail
	}

	aa, err := q.getArena(position.node)
	if err != nil {
		return arenaCursor{}, 0, err
	}
	length := aa.ReadUint64At(int64(position.offset))
	position.offset += cInt64Size
	if position.offset == q.conf.arenaSize {
		position = arenaCursor{node: position.node.next}
	}
	return position, length, nil
}

// readBytes follows the node chain over a payload already checked against the
// committed tail. It does not need to map an empty logical tail.
func (q *MmapQueue) readBytes(r reader, position arenaCursor, length int) (arenaCursor, error) {
	for copied := 0; copied < length; {
		aa, err := q.getArena(position.node)
		if err != nil {
			return arenaCursor{}, err
		}

		bytesRead := r.readFrom(aa, position.offset, copied)
		copied += bytesRead
		position.offset += bytesRead
		if position.offset == q.conf.arenaSize {
			position = arenaCursor{node: position.node.next}
		}
	}
	return position, nil
}
