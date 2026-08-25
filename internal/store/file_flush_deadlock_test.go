package store

import (
	"context"
	"runtime"
	"testing"
	"time"

	"go05-charity-project/internal/model"
)

func TestFlushDoesNotDeadlockWithConcurrentPersistentWrite(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)

	fs, err := NewFileStore(t.TempDir() + "/store.json")
	if err != nil {
		t.Fatal(err)
	}
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	fs.mem.SetPersistHook(func() {
		close(hookEntered)
		<-releaseHook
		fs.save()
	})

	writeDone := make(chan error, 1)
	go func() {
		_, err := fs.Store().CreateUser(context.Background(), model.User{
			Username: "shutdownwriter", Role: model.RoleDonor, Status: model.UserActive,
		})
		writeDone <- err
	}()
	<-hookEntered // writer holds mem.mu immediately before persistence.

	flushStarted := make(chan struct{})
	flushDone := make(chan error, 1)
	go func() {
		close(flushStarted)
		flushDone <- fs.Flush()
	}()
	<-flushStarted
	// With one P, Gosched runs Flush until its first blocking lock operation.
	// Buggy Flush now holds saveMu while waiting for mem.mu; a corrected Flush
	// waits for mem.mu without holding saveMu. The test does not inspect either
	// lock and therefore accepts any implementation whose public calls finish.
	runtime.Gosched()
	close(releaseHook)

	completed := 0
	timer := time.NewTimer(200 * time.Millisecond)
	defer timer.Stop()
	for completed < 2 {
		select {
		case err := <-writeDone:
			if err != nil {
				t.Fatalf("write: %v", err)
			}
			completed++
		case err := <-flushDone:
			if err != nil {
				t.Fatalf("flush: %v", err)
			}
			completed++
		case <-timer.C:
			t.Fatalf("CreateUser and Flush deadlocked at the fixed interleaving; completed=%d/2", completed)
		}
	}
}
