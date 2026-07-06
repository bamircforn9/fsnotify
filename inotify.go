//go:build linux
// +build linux

package fsnotify

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Watcher watches a set of paths, delivering events to a channel.
type Watcher struct {
	// Events sends each event on the API.
	Events chan Event

	// Errors sends any errors.
	Errors chan error

	mu       sync.Mutex
	fd       int
	watches  map[string]*watch // path -> watch
	paths    map[int]string    // wd -> path
	done     chan struct{}

	atomicMu sync.Mutex
	atomic   map[string]time.Time
}

type watch struct {
	wd    int
	flags uint32
}

// NewWatcher establishes a new watcher with the underlying OS and returns a
// pointer to it.
func NewWatcher() (*Watcher, error) {
	fd, errno := unix.InotifyInit1(unix.IN_CLOEXEC)
	if fd == -1 {
		return nil, errno
	}
	w := &Watcher{
		fd:      fd,
		watches: make(map[string]*watch),
		paths:   make(map[int]string),
		done:    make(chan struct{}),
		atomic:  make(map[string]time.Time),
	}

	go w.readEvents()
	return w, nil
}

// Close removes all watches and closes the Go channels.
func (w *Watcher) Close() error {
	if w.isClosed() {
		return nil
	}

	close(w.done)

	w.mu.Lock()
	defer w.mu.Unlock()

	for _, watch := range w.watches {
		_, _ = unix.InotifyRmWatch(w.fd, uint32(watch.wd))
	}

	return unix.Close(w.fd)
}

// Add starts watching the named file or directory (preventively down to the actual directory).
func (w *Watcher) Add(name string) error {
	name = filepath.Clean(name)
	if w.isClosed() {
		return ErrClosed
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var flags uint32 = sys_IN_ALLEVENTS
	watchEntry, found := w.watches[name]
	if found {
		flags |= watchEntry.flags
	}

	wd, err := unix.InotifyAddWatch(w.fd, name, flags)
	if err != nil {
		return err
	}

	if !found {
		w.watches[name] = &watch{wd: wd, flags: flags}
		w.paths[wd] = name
	} else if watchEntry.wd != wd {
		delete(w.paths, watchEntry.wd)
		w.watches[name].wd = wd
		w.paths[wd] = name
	}

	return nil
}

// Remove stops watching the the named file or directory.
func (w *Watcher) Remove(name string) error {
	name = filepath.Clean(name)

	w.mu.Lock()
	defer w.mu.Unlock()

	watchEntry, ok := w.watches[name]
	if !ok {
		return fmt.Errorf("can't remove %q: %w", name, ErrNonExistentWatch)
	}

	success, err := unix.InotifyRmWatch(w.fd, uint32(watchEntry.wd))
	if success == -1 {
		return err
	}

	delete(w.paths, watchEntry.wd)
	delete(w.watches, name)

	return nil
}

// WatchList returns all paths currently being watched.
func (w *Watcher) WatchList() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	entries := make([]string, 0, len(w.watches))
	for path := range w.watches {
		entries = append(entries, path)
	}

	return entries
}

// readEvents reads from the inotify file descriptor, converts the
// messages, and sends them over the events channel.
func (w *Watcher) readEvents() {
	var (
		buf   [unix.SizeofInotifyEvent * 4096]byte
		errno error
	)

	for {
		n, err := unix.Read(w.fd, buf[:])
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			w.mu.Lock()
			closed := w.isClosed()
			w.mu.Unlock()
			if closed {
				return
			}
			select {
			case w.Errors <- err:
			case <-w.done:
				return
			}
			return
		}

		if n == 0 {
			return
		}

		var offset uint32
		for offset < uint32(n) {
			raw := (*unix.InotifyEvent)(unsafe.Pointer(&buf[offset]))

			mask := uint32(raw.Mask)
			nameLen := uint32(raw.Len)

			wd := int(raw.Wd)

			w.mu.Lock()
			name, ok := w.paths[wd]
			w.mu.Unlock()

			if !ok {
				offset += unix.SizeofInotifyEvent + nameLen
				continue
			}

			if nameLen > 0 {
				bytes := (*[unix.PathMax]byte)(unsafe.Pointer(&buf[offset+unix.SizeofInotifyEvent]))
				name = filepath.Join(name, strings.TrimRight(string(bytes[0:nameLen]), "\000"))
			}

			// Check if this is an obsolete watch descriptor.
			w.mu.Lock()
			activeWatch, hasWatch := w.watches[name]
			w.mu.Unlock()
			if hasWatch && activeWatch.wd != wd {
				if mask&unix.IN_IGNORED != 0 {
					w.mu.Lock()
					delete(w.paths, wd)
					w.mu.Unlock()
				}
				offset += unix.SizeofInotifyEvent + nameLen
				continue
			}

			if mask&unix.IN_IGNORED != 0 {
				w.mu.Lock()
				delete(w.paths, wd)
				if watch, ok := w.watches[name]; ok && watch.wd == wd {
					delete(w.watches, name)
				}
				w.mu.Unlock()
				offset += unix.SizeofInotifyEvent + nameLen
				continue
			}

			// Suppress IN_CLOSE_WRITE if it's part of an atomic replacement.
			if mask&unix.IN_CLOSE_WRITE != 0 {
				w.atomicMu.Lock()
				t, ok := w.atomic[name]
				w.atomicMu.Unlock()
				if ok && time.Since(t) < 100*time.Millisecond {
					offset += unix.SizeofInotifyEvent + nameLen
					continue
				}
			}

			// Handle atomic replacement watch re-association.
			if mask&unix.IN_MOVED_TO != 0 {
				w.atomicMu.Lock()
				now := time.Now()
				for k, t := range w.atomic {
					if now.Sub(t) > 5*time.Second {
						delete(w.atomic, k)
					}
				}
				w.atomic[name] = now
				w.atomicMu.Unlock()

				w.mu.Lock()
				oldWatch, watchedDirectly := w.watches[name]
				w.mu.Unlock()

				if watchedDirectly {
					wdNew, err := unix.InotifyAddWatch(w.fd, name, oldWatch.flags)
					if err == nil {
						w.mu.Lock()
						w.watches[name] = &watch{wd: wdNew, flags: oldWatch.flags}
						w.paths[wdNew] = name
						w.mu.Unlock()
					}
				}
			}

			if mask&unix.IN_MOVE_SELF != 0 || mask&unix.IN_DELETE_SELF != 0 {
				w.mu.Lock()
				oldWatch, watchedDirectly := w.watches[name]
				w.mu.Unlock()

				if watchedDirectly && oldWatch.wd == wd {
					wdNew, err := unix.InotifyAddWatch(w.fd, name, oldWatch.flags)
					if err == nil {
						w.mu.Lock()
						w.watches[name] = &watch{wd: wdNew, flags: oldWatch.flags}
						w.paths[wdNew] = name
						w.mu.Unlock()

						w.atomicMu.Lock()
						now := time.Now()
						for k, t := range w.atomic {
							if now.Sub(t) > 5*time.Second {
								delete(w.atomic, k)
							}
						}
						w.atomic[name] = now
						w.atomicMu.Unlock()
					}
				}
			}

			event := w.newEvent(name, mask)

			if mask&unix.IN_MOVED_TO != 0 {
				w.mu.Lock()
				_, watchedDirectly := w.watches[name]
				w.mu.Unlock()
				if watchedDirectly {
					event.Op &^= Create
					event.Op |= Write
				}
			}

			if event.Op != 0 {
				select {
				case w.Events <- event:
				case <-w.done:
					return
				}
			}

			offset += unix.SizeofInotifyEvent + nameLen
		}
	}
}

func (w *Watcher) isClosed() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

func (w *Watcher) newEvent(name string, mask uint32) Event {
	event := Event{Name: name}
	if mask&unix.IN_CREATE != 0 || mask&unix.IN_MOVED_TO != 0 {
		event.Op |= Create
		}
	if mask&unix.IN_DELETE_SELF != 0 || mask&unix.IN_DELETE != 0 {
		event.Op |= Remove
	}
	if mask&unix.IN_MODIFY != 0 || mask&unix.IN_CLOSE_WRITE != 0 {
		event.Op |= Write
	}
	if mask&unix.IN_MOVE_SELF != 0 || mask&unix.IN_MOVED_FROM != 0 {
		event.Op |= Rename
	}
	if mask&unix.IN_ATTRIB != 0 {
		event.Op |= Chmod
	}
	return event
}

const (
	// Options for inotify_add_watch
	sys_IN_ALLEVENTS = unix.IN_MOVED_TO | unix.IN_MOVED_FROM |
		unix.IN_CREATE | unix.IN_ATTRIB | unix.IN_MODIFY |
		unix.IN_MOVE_SELF | unix.IN_DELETE | unix.IN_DELETE_SELF |
		unix.IN_CLOSE_WRITE
)
