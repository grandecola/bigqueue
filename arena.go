package bigqueue

import (
	"fmt"
	"os"
	"syscall"

	"github.com/grandecola/mmap"
)

// newArena returns pointer to a mapped file. It takes a file location and mmaps it.
// If file location does not exist, it creates a file of given size.
func newArena(file string, size int) (*mmap.File, error) {
	fd, err := openOrCreateFile(file, int64(size))
	if err != nil {
		return nil, err
	}
	return mapArenaFile(fd, size)
}

// openArena remaps a committed file without creating or extending it. A missing
// or short file in the readable range is an I/O error, not an empty arena.
func openArena(file string, size int) (*mmap.File, error) {
	fd, err := os.OpenFile(file, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("opening arena: %w", err)
	}
	info, err := fd.Stat()
	if err != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("stat arena: %w", err)
	}
	if info.Size() < int64(size) {
		_ = fd.Close()
		return nil, fmt.Errorf("arena %q is shorter than %d bytes", file, size)
	}
	return mapArenaFile(fd, size)
}

// mapArenaFile takes ownership of fd and closes it after the mmap attempt.
func mapArenaFile(fd *os.File, size int) (*mmap.File, error) {
	m, err := mmap.NewSharedFileMmap(fd, 0, size, syscall.PROT_READ|syscall.PROT_WRITE)
	closeErr := fd.Close()
	if err != nil {
		return nil, fmt.Errorf("error in mmaping a file :: %w", err)
	}
	if closeErr != nil {
		_ = m.Unmap()
		return nil, fmt.Errorf("error in closing the fd :: %w", closeErr)
	}

	return m, nil
}

// openOrCreateFile opens the file if it exists,
// otherwise creates a new file of a given size.
func openOrCreateFile(file string, size int64) (*os.File, error) {
	fd, err := os.OpenFile(file, os.O_CREATE|os.O_RDWR, cFilePerm)
	if err != nil {
		return nil, fmt.Errorf("error in creating/opening file :: %w", err)
	}

	info, err := fd.Stat()
	if err != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("error in finding info for file :: %w", err)
	}

	if info.Size() < size {
		if err := fd.Truncate(size); err != nil {
			_ = fd.Close()
			return nil, fmt.Errorf("error in truncating file :: %w", err)
		}
	}

	return fd, nil
}
