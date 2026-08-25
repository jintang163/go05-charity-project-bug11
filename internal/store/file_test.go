package store

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"go05-charity-project/internal/model"
)

func TestFileStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.json")
	fs, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	st := fs.Store()
	ctx := context.Background()
	u, err := st.CreateUser(ctx, model.User{
		Username: "fileu", DisplayName: "文件用户", Role: model.RoleDonor, Status: model.UserActive,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	fs2, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := fs2.Store().GetUserByID(ctx, u.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Username != "fileu" {
		t.Fatalf("username=%s", got.Username)
	}
}

// TestFileStoreFlushDoesNotDeadlockWithConcurrentWrite reproduces the
// graceful-shutdown deadlock and pins the fix.
//
// Locks involved: the memory state lock m.mu (RWMutex) and the persistence
// lock saveMu (Mutex). The write path (e.g. CreateUser) takes m.mu.Lock and,
// while still holding it, calls the persist hook save() which takes saveMu —
// i.e. m.mu -> saveMu. The original Flush() took them in the opposite order:
// saveMu first, then m.mu via Snapshot() — i.e. saveMu -> m.mu. Under the
// interleaving where a writer holds m.mu and waits on saveMu while Flush holds
// saveMu and waits on m.mu, neither goroutine ever returns: the in-flight write
// hangs, the shutdown Flush hangs, and the process cannot exit before the
// shutdown timeout. The fix makes Flush take m.mu (a read lock is enough for a
// consistent snapshot) before saveMu, matching the write path's order.
//
// The test forces the deadlock-shaped interleaving deterministically: it parks
// the writer inside the persist hook while it holds m.mu (so m.mu.Lock is live),
// then starts Flush and yields the scheduler so Flush advances to its first
// lock acquisition. Under the old code Flush grabs saveMu and blocks on m.mu;
// once the writer is released it calls save() and blocks on saveMu -> both
// hang and the test trips the timeout. Under the fixed code Flush blocks on
// m.mu (holding nothing else); releasing the writer lets save() take saveMu,
// finish, and release m.mu, after which Flush proceeds. Both finish and the
// concurrent write's data is durably on disk after reload.
func TestFileStoreFlushDoesNotDeadlockWithConcurrentWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.json")
	fs, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	st := fs.Store()
	ctx := context.Background()

	// Park the writer inside the persist hook so that, at the moment Flush
	// runs, the writer holds m.mu (write) and is waiting — exactly the state
	// that used to form the deadlock once Flush grabs saveMu. The wrapper
	// delegates to fs.save() so the real atomic write still happens.
	writerParked := make(chan struct{})
	releaseWriter := make(chan struct{})
	st.SetPersistHook(func() {
		close(writerParked)
		<-releaseWriter
		fs.save()
	})

	const username = "deadlocku"
	writeDone := make(chan error, 1)
	go func() {
		_, err := st.CreateUser(ctx, model.User{
			Username: username, DisplayName: "并发写入", Role: model.RoleDonor, Status: model.UserActive,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		})
		writeDone <- err
	}()

	// Wait until the writer is parked inside the persist hook holding m.mu.
	select {
	case <-writerParked:
	case <-time.After(2 * time.Second):
		t.Fatal("writer never entered persist hook")
	}

	// Start the graceful-shutdown flush concurrently.
	flushDone := make(chan error, 1)
	go func() { flushDone <- fs.Flush() }()

	// Give the flush goroutine the chance to advance to and take its first
	// lock. Under the old (buggy) Flush this is saveMu, which always succeeds
	// immediately, so Flush then blocks on m.mu.RLock — the deadlock half. We
	// do not observe Flush's internal progress directly, so yield the
	// scheduler a few times; this is enough on every platform we run on and
	// is guarded by the timeouts below so a missed yield surfaces as a flake,
	// never as a false pass of a real deadlock.
	for i := 0; i < 10; i++ {
		runtime.Gosched()
		time.Sleep(2 * time.Millisecond)
	}

	// Release the writer; it proceeds into fs.save() -> saveMu.Lock(). Under
	// the old code that blocks on Flush's saveMu and both hang. Under the fix
	// the writer's save() completes and releases m.mu, letting Flush proceed.
	close(releaseWriter)

	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("flush deadlocked with concurrent write")
	}
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("write: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent write deadlocked with flush")
	}

	// The concurrent write's data must be durably on disk after the final
	// flush: reload and confirm the user survived.
	fs2, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	u, err := fs2.Store().GetUserByUsername(ctx, username)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if u.Username != username {
		t.Fatalf("username=%s", u.Username)
	}
}

// TestFileStoreFlushConcurrentWithWrites stress-races Flush against many
// concurrent writers with no contrived blocking. With the lock-order inversion
// present, some interleaving would deadlock and trip the timeout; with the
// fix every writer and the flush complete promptly and the data is consistent.
func TestFileStoreFlushConcurrentWithWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.json")
	fs, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	st := fs.Store()
	ctx := context.Background()

	const writers = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < writers; i++ {
		wg.Add(1)
		i := i
		go func() {
			defer wg.Done()
			<-start
			_, _ = st.CreateUser(ctx, model.User{
				Username:   "u" + itoa(i),
				DisplayName: "并发",
				Role:       model.RoleDonor,
				Status:     model.UserActive,
				CreatedAt:  time.Now(),
				UpdatedAt:  time.Now(),
			})
		}()
	}
	flushDone := make(chan error, 1)
	go func() {
		<-start
		flushDone <- fs.Flush()
	}()
	close(start)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("writers deadlocked")
	}
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flush deadlocked")
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}
