package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// IndexReader represents a Lucene IndexReader
type IndexReader struct {
	refCount int32
	version  int64
}

func (r *IndexReader) IncRef() {
	atomic.AddInt32(&r.refCount, 1)
}

func (r *IndexReader) DecRef() {
	if atomic.AddInt32(&r.refCount, -1) < 0 {
		panic("refCount went negative")
	}
}

// IndexSearcher represents a Lucene IndexSearcher
type IndexSearcher struct {
	reader *IndexReader
}

func NewIndexSearcher(reader *IndexReader) *IndexSearcher {
	reader.IncRef()
	return &IndexSearcher{reader: reader}
}

func (s *IndexSearcher) Release() {
	s.reader.DecRef()
}

// IndexWriter represents a Lucene IndexWriter
type IndexWriter struct {
	mu      sync.Mutex
	version int64
}

func (w *IndexWriter) Commit() {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Simulate commit work
	time.Sleep(time.Millisecond * time.Duration(rand.Intn(5)+1))
	w.version++
}

func (w *IndexWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Simulate flush work
	time.Sleep(time.Millisecond * time.Duration(rand.Intn(2)+1))
	w.version++
}

// DirectoryReader represents DirectoryReader.openIfChanged
type DirectoryReader struct{}

func (dr *DirectoryReader) OpenIfChanged(r *IndexReader, w *IndexWriter) (*IndexReader, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.version > r.version {
		return &IndexReader{refCount: 1, version: w.version}, nil
	}
	return nil, nil
}

// SearcherManager manages IndexSearcher references
type SearcherManager struct {
	mu         sync.Mutex
	cond       *sync.Cond
	current    *IndexSearcher
	writer     *IndexWriter
	refreshing bool
	dirReader  *DirectoryReader
}

func NewSearcherManager(writer *IndexWriter) *SearcherManager {
	r := &IndexReader{refCount: 1, version: writer.version}
	sm := &SearcherManager{
		current:   NewIndexSearcher(r),
		writer:    writer,
		dirReader: &DirectoryReader{},
	}
	sm.cond = sync.NewCond(&sm.mu)
	r.DecRef()
	return sm
}

func (sm *SearcherManager) Acquire() *IndexSearcher {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	s := sm.current
	s.reader.IncRef()
	return s
}

func (sm *SearcherManager) Release(s *IndexSearcher) {
	s.Release()
}

func (sm *SearcherManager) MaybeRefresh() (bool, error) {
	sm.mu.Lock()
	if sm.refreshing {
		sm.mu.Unlock()
		return false, nil
	}
	sm.refreshing = true
	currSearcher := sm.current
	currReader := currSearcher.reader
	currReader.IncRef()
	sm.mu.Unlock()

	defer func() {
		currReader.DecRef()
		sm.mu.Lock()
		sm.refreshing = false
		sm.cond.Broadcast()
		sm.mu.Unlock()
	}()

	// OpenIfChanged is called OUTSIDE the SearcherManager lock to prevent deadlock
	newReader, err := sm.dirReader.OpenIfChanged(currReader, sm.writer)
	if err != nil {
		return false, err
	}
	if newReader == nil {
		return false, nil
	}

	newSearcher := NewIndexSearcher(newReader)
	newReader.DecRef()

	sm.mu.Lock()
	oldSearcher := sm.current
	sm.current = newSearcher
	sm.mu.Unlock()

	oldSearcher.Release()
	return true, nil
}

func main() {
	fmt.Println("Starting SearcherManager Deadlock Prevention Stress Test...")

	writer := &IndexWriter{version: 1}
	sm := NewSearcherManager(writer)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	var writeOps int64
	var readOps int64
	var refreshOps int64

	// 10 Writer threads
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					if rand.Float32() < 0.5 {
						writer.Commit()
					} else {
						writer.Flush()
					}
					atomic.AddInt64(&writeOps, 1)
					time.Sleep(time.Millisecond * time.Duration(rand.Intn(10)+5))
				}
			}
		}()
	}

	// 20 Reader threads
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					s := sm.Acquire()
					// Simulate search query
					_ = s.reader.version
					time.Sleep(time.Millisecond * time.Duration(rand.Intn(5)+1))
					sm.Release(s)
					atomic.AddInt64(&readOps, 1)
				}
			}
		}()
	}

	// 1 Refresh thread
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
				case <-ctx.Done():
					return
				default:
					_, err := sm.MaybeRefresh()
					if err != nil {
						fmt.Printf("Refresh error: %v\n", err)
					}
					atomic.AddInt64(&refreshOps, 1)
					time.Sleep(time.Millisecond * time.Duration(rand.Intn(40)+10))
				}
			}
	}()

	// Watchdog / Deadlock Detector
	watchdogDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		var lastWrite, lastRead, lastRefresh int64
		for {
			select {
			case <-ctx.Done():
				close(watchdogDone)
				return
			case <-ticker.C:
				w := atomic.LoadInt64(&writeOps)
				r := atomic.LoadInt64(&readOps)
				ref := atomic.LoadInt64(&refreshOps)
				if w == lastWrite && r == lastRead && ref == lastRefresh {
					fmt.Println("DEADLOCK DETECTED! No progress in 500ms.")
					buf := make([]byte, 1<<16)
					stackLen := runtime.Stack(buf, true)
					fmt.Printf("%s\n", buf[:stackLen])
					os.Exit(1)
				}
				lastWrite = w
				lastRead = r
				lastRefresh = ref
			}
		}
	}()

	// Wait for timeout
	<-ctx.Done()
	wg.Wait()
	<-watchdogDone

	fmt.Printf("Test completed successfully!\n")
	fmt.Printf("Total Write Operations: %d\n", atomic.LoadInt64(&writeOps))
	fmt.Printf("Total Read Operations: %d\n", atomic.LoadInt64(&readOps))
	fmt.Printf("Total Refresh Operations: %d\n", atomic.LoadInt64(&refreshOps))
}