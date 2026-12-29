package bigqueue

// Enqueue adds a new slice of byte element to the tail of the queue.
func (q *MmapQueue) Enqueue(message []byte) error {
	q.lock.Lock()
	defer q.lock.Unlock()

	q.bw.b = message
	err := q.enqueue(&q.bw)
	q.bw.b = nil
	return err
}

// EnqueueString adds a new string element to the tail of the queue.
func (q *MmapQueue) EnqueueString(message string) error {
	q.lock.Lock()
	defer q.lock.Unlock()

	q.sw.s = message
	err := q.enqueue(&q.sw)
	q.sw.s = ""
	return err
}

// enqueue writes from a local copy of the tail cursor. Publish the tail only
// after both the length and payload are written. On failure, a retry starts
// at the committed tail and can reuse any arena files already allocated.
func (q *MmapQueue) enqueue(w writer) error {
	position, err := q.writeLength(q.tail, uint64(w.len()))
	if err != nil {
		return err
	}
	position, err = q.writeBytes(w, position)
	if err != nil {
		return err
	}

	q.md.putTail(position.node.id, position.offset)
	q.tail = position
	q.incrMutOps()
	return nil
}

// nextWriteArena advances across the current arena boundary. Keep an empty
// node at an exact-fit tail without creating its file until it is written.
func nextWriteArena(position arenaCursor) arenaCursor {
	node := position.node
	if node.next == nil {
		node.next = &arenaNode{id: node.id + 1}
	}
	return arenaCursor{node: node.next}
}

// writeLength leaves any partial length slot at the end of an arena unused,
// preserving the v1 layout.
func (q *MmapQueue) writeLength(position arenaCursor, length uint64) (arenaCursor, error) {
	if q.conf.arenaSize-position.offset < cInt64Size {
		position = nextWriteArena(position)
	}

	aa, err := q.getArena(position.node)
	if err != nil {
		return arenaCursor{}, err
	}
	aa.WriteUint64At(length, int64(position.offset))

	position.offset += cInt64Size
	if position.offset == q.conf.arenaSize {
		position = nextWriteArena(position)
	}
	return position, nil
}

// writeBytes fills successive nodes until the payload is complete.
func (q *MmapQueue) writeBytes(w writer, position arenaCursor) (arenaCursor, error) {
	length := w.len()
	for copied := 0; copied < length; {
		aa, err := q.getArena(position.node)
		if err != nil {
			return arenaCursor{}, err
		}

		bytesWritten := w.writeTo(aa, position.offset, copied)
		copied += bytesWritten
		position.offset += bytesWritten
		if position.offset == q.conf.arenaSize {
			position = nextWriteArena(position)
		}
	}
	return position, nil
}
