//go:build linux
// +build linux

package fsnotify

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAtomicWriteRename(t *testing.T) {
	// Test watching the parent directory
	t.Run("watch directory", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "fsnotify-test-atomic-dir")
		if err != nil {
			t.Fatalf("failed to create temp dir: %v", err)
		}
		defer os.RemoveAll(tmpDir)

		target := filepath.Join(tmpDir, "target.txt")
		if err := os.WriteFile(target, []byte("initial"), 0644); err != nil {
			t.Fatalf("failed to create target file: %v", err)
		}

		w, err := NewWatcher()
		if err != nil {
			t.Fatalf("failed to create watcher: %v", err)
		}
		defer w.Close()

		if err := w.Add(tmpDir); err != nil {
			t.Fatalf("failed to watch directory: %v", err)
		}

		// Perform atomic write
		tmpFile := target + ".tmp"
		if err := os.WriteFile(tmpFile, []byte("updated"), 0644); err != nil {
			t.Fatalf("failed to write temp file: %v", err)
		}
		if err := os.Rename(tmpFile, target); err != nil {
			t.Fatalf("failed to rename temp file: %v", err)
		}

		// Collect events
		var events []Event
		timer := time.After(200 * time.Millisecond)
	loop:
		for {
			select {
			case ev := <-w.Events:
				if filepath.Base(ev.Name) == "target.txt" {
					events = append(events, ev)
				}
			case err := <-w.Errors:
				t.Errorf("watcher error: %v", err)
			case <-timer:
				break loop
			}
		}

		// Count Write events
		writeCount := 0
		for _, ev := range events {
			if ev.Op&Write != 0 {
				writeCount++
			}
		}

		if writeCount > 1 {
			t.Errorf("expected at most 1 Write event, got %d: %v", writeCount, events)
		}
	})

	// Test watching the target file directly
	t.Run("watch file directly", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "fsnotify-test-atomic-file")
		if err != nil {
			t.Fatalf("failed to create temp dir: %v", err)
		}
		defer os.RemoveAll(tmpDir)

		target := filepath.Join(tmpDir, "target.txt")
		if err := os.WriteFile(target, []byte("initial"), 0644); err != nil {
			t.Fatalf("failed to create target file: %v", err)
		}

		w, err := NewWatcher()
		if err != nil {
			t.Fatalf("failed to create watcher: %v", err)
		}
		defer w.Close()

		if err := w.Add(target); err != nil {
			t.Fatalf("failed to watch target file: %v", err)
		}

		// Perform atomic write
		tmpFile := target + ".tmp"
		if err := os.WriteFile(tmpFile, []byte("updated"), 0644); err != nil {
			t.Fatalf("failed to write temp file: %v", err)
		}
		if err := os.Rename(tmpFile, target); err != nil {
			t.Fatalf("failed to rename temp file: %v", err)
		}

		// Collect events
		var events []Event
		timer := time.After(200 * time.Millisecond)
	loop:
		for {
			select {
			case ev := <-w.Events:
				if filepath.Base(ev.Name) == "target.txt" {
					events = append(events, ev)
				}
			case err := <-w.Errors:
				t.Errorf("watcher error: %v", err)
			case <-timer:
				break loop
			}
		}

		// Count Write events
		writeCount := 0
		for _, ev := range events {
			if ev.Op&Write != 0 {
				writeCount++
			}
		}

		if writeCount > 1 {
			t.Errorf("expected at most 1 Write event, got %d: %v", writeCount, events)
		}
	})
}
