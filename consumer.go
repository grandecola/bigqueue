package bigqueue

// Consumer is a bigqueue consumer that allows reading data from bigqueue.
type Consumer struct {
	mq *MmapQueue
	*consumerState
}

// consumerState is shared by all handles for a single persisted consumer.
// Its cursor is protected by the owning queue's lock.
type consumerState struct {
	base     int64 // record offset in the v1 metadata file
	position arenaCursor
}

// IsEmpty returns true when queue is empty for the consumer.
func (c *Consumer) IsEmpty() bool {
	return c.mq.isEmpty(c.consumerState)
}

// Dequeue removes an element from the queue and returns it.
func (c *Consumer) Dequeue() ([]byte, error) {
	return c.mq.dequeue(c.consumerState)
}

// DequeueString removes a string element from the queue and returns it.
func (c *Consumer) DequeueString() (string, error) {
	return c.mq.dequeueString(c.consumerState)
}
