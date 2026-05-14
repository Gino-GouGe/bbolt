package bbolt_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unsafe"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/common"
)

// ============================================================================
// HOW TO USE THIS FILE
// ============================================================================
//
// Run all lessons in order:
//   go test -v -run TestLesson ./explore_bbolt_test.go
//
// Run a single lesson:
//   go test -v -run TestLesson01 ./explore_bbolt_test.go
//
// Each lesson builds on concepts from previous ones. The print output IS the
// tutorial — read the test output, not just the code.

// ============================================================================
// LESSON 1: The Database File Layout
// ============================================================================
//
// bbolt (like LMDB) is a single-file, memory-mapped B+ tree database.
// The file is divided into fixed-size pages. On init, bbolt writes 4 pages:
//
//   Page 0: Meta page 0    (database header)
//   Page 1: Meta page 1    (database header, alternate)
//   Page 2: Freelist page  (tracks free pages)
//   Page 3: Root leaf page (empty root bucket)
//
// Two meta pages exist for crash safety — bbolt alternates writes between
// them (ping-pong). If a crash happens mid-write, the other meta page
// still has the last consistent state.

func TestLesson01_DatabaseFileLayout(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 1: Database File Layout ===")
	fmt.Println()

	// Read the raw file to examine page structure
	info, _ := os.Stat(db.Path())
	fmt.Printf("Database file: %s\n", db.Path())
	fmt.Printf("File size: %d bytes\n", info.Size())
	fmt.Printf("Page size: %d bytes (OS page size)\n", db.Info().PageSize)
	fmt.Printf("Total pages: %d\n", info.Size()/int64(db.Info().PageSize))
	fmt.Println()

	// Examine each page via a read transaction
	_ = db.View(func(tx *bolt.Tx) error {
		fmt.Println("Page map:")
		fmt.Println("  Page 0: meta   — database header (magic, version, root pointer, txid)")
		fmt.Println("  Page 1: meta   — alternate header (ping-pong for crash safety)")
		fmt.Println("  Page 2: freelist — tracks which pages are free for reuse")
		fmt.Println("  Page 3: leaf   — root bucket's B+ tree (initially empty)")
		fmt.Println()

		for i := 0; i < int(info.Size()/int64(db.Info().PageSize)); i++ {
			pi, err := tx.Page(i)
			if err != nil {
				continue
			}
			if pi == nil {
				break
			}
			fmt.Printf("  Page %d: type=%-10s count=%d overflow=%d\n",
				pi.ID, pi.Type, pi.Count, pi.OverflowCount)
		}
		return nil
	})

	fmt.Println()
	fmt.Println("KEY INSIGHT: Like LMDB, the entire DB file is mmap'd into memory.")
	fmt.Println("Reads are just pointer dereferences — zero copy, zero syscall.")
	fmt.Println("Unlike LMDB, bbolt is pure Go (no CGo).")
}

// ============================================================================
// LESSON 2: Meta Pages and MVCC
// ============================================================================
//
// The two meta pages implement a simple form of MVCC:
// - Each meta page stores a transaction ID (txid)
// - Write transactions increment the txid and write to the OPPOSITE meta page
// - Readers always see the meta page with the highest valid txid
//
// This is the same approach as LMDB's "double-buffered meta pages".

func TestLesson02_MetaPagesAndMVCC(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 2: Meta Pages and MVCC ===")
	fmt.Println()

	// Show initial state
	fmt.Println("--- After Open (no writes yet) ---")
	printMetaPages(t, db)

	// Write transaction 1
	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("users"))
		_ = b.Put([]byte("alice"), []byte("admin"))
		return nil
	})

	fmt.Println("--- After 1st write transaction ---")
	printMetaPages(t, db)

	// Write transaction 2
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("users"))
		_ = b.Put([]byte("bob"), []byte("user"))
		return nil
	})

	fmt.Println("--- After 2nd write transaction ---")
	printMetaPages(t, db)

	fmt.Println("KEY INSIGHT: Meta pages alternate — txid ping-pongs between page 0 and 1.")
	fmt.Println("Write goes to page (txid % 2). If crash mid-write, the other page is still valid.")
	fmt.Println("This is identical to LMDB's approach — no WAL needed.")
}

// ============================================================================
// LESSON 3: Buckets — The Top-Level Namespace
// ============================================================================
//
// Buckets are bbolt's equivalent of "databases" in LMDB or "tables" in SQL.
// The root of the database IS a bucket (the "root bucket"). Named buckets
// are just key-value entries in that root bucket where the value contains
// a bucket header (pointing to another B+ tree).
//
// Small buckets are "inlined" — their entire B+ tree is stored as the value
// in the parent bucket's leaf page, avoiding a separate page allocation.

func TestLesson03_BucketsAndInlining(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}

	fmt.Println("=== LESSON 3: Buckets and Inlining ===")
	fmt.Println()

	_ = db.Update(func(tx *bolt.Tx) error {
		// Create a small bucket (will be inlined)
		small, _ := tx.CreateBucket([]byte("small"))
		_ = small.Put([]byte("a"), []byte("1"))
		_ = small.Put([]byte("b"), []byte("2"))

		// Create a larger bucket (will get its own pages)
		big, _ := tx.CreateBucket([]byte("big"))
		for i := 0; i < 1000; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := fmt.Sprintf("value-%04d-padding-to-make-it-bigger", i)
			_ = big.Put([]byte(k), []byte(v))
		}

		return nil
	})

	_ = db.View(func(tx *bolt.Tx) error {
		small := tx.Bucket([]byte("small"))
		big := tx.Bucket([]byte("big"))

		smallStats := small.Stats()
		bigStats := big.Stats()

		fmt.Println("Small bucket (2 keys):")
		fmt.Printf("  Inline: %v (stored inside parent's leaf page)\n", smallStats.InlineBucketN > 0)
		fmt.Printf("  Leaf pages: %d, Branch pages: %d\n", smallStats.LeafPageN, smallStats.BranchPageN)
		fmt.Printf("  Depth: %d\n", smallStats.Depth)
		fmt.Println()

		fmt.Println("Big bucket (1000 keys):")
		fmt.Printf("  Inline: %v (has its own B+ tree pages)\n", bigStats.InlineBucketN > 0)
		fmt.Printf("  Leaf pages: %d, Branch pages: %d\n", bigStats.LeafPageN, bigStats.BranchPageN)
		fmt.Printf("  Depth: %d\n", bigStats.Depth)
		fmt.Printf("  Keys: %d\n", bigStats.KeyN)
		fmt.Printf("  Leaf utilization: %.1f%%\n",
			float64(bigStats.LeafInuse)/float64(bigStats.LeafAlloc)*100)
		fmt.Printf("  Branch utilization: %.1f%%\n",
			float64(bigStats.BranchInuse)/float64(bigStats.BranchAlloc)*100)
		fmt.Println()

		fmt.Println("Nested buckets are also supported:")
		return nil
	})

	_ = db.Update(func(tx *bolt.Tx) error {
		parent, _ := tx.CreateBucket([]byte("org"))
		child, _ := parent.CreateBucket([]byte("team-a"))
		_ = child.Put([]byte("member1"), []byte("alice"))
		return nil
	})

	_ = db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket([]byte("org")).Bucket([]byte("team-a")).Get([]byte("member1"))
		fmt.Printf("  org/team-a/member1 = %s\n", v)
		return nil
	})

	fmt.Println()
	fmt.Println("KEY INSIGHT: Inline buckets avoid page overhead for small datasets.")
	fmt.Printf("  Inline threshold: %d bytes (pageSize/4 = %d/4)\n",
		db.Info().PageSize/4, db.Info().PageSize)
	fmt.Println("  Bucket headers in LMDB are similar but stored in a fixed slot;")
	fmt.Println("  bbolt stores them as special leaf entries (BucketLeafFlag).")

	dumpAllPages(t, db)
}

// ============================================================================
// LESSON 4: The B+ Tree — Pages vs Nodes
// ============================================================================
//
// This is the core data structure. bbolt has TWO representations:
//
// 1. Pages (on disk / mmap) — the serialized, immutable form
//    - Branch pages: [header][branchElement0][branchElement1]...[key0][key1]...
//    - Leaf pages:   [header][leafElement0][leafElement1]...[key0val0][key1val1]...
//
// 2. Nodes (in memory) — the deserialized, mutable form
//    - Only materialized when a write transaction touches that part of the tree
//    - Contains an array of "inodes" (index nodes) with key/value/pgid
//
// Read-only transactions NEVER create nodes — they read directly from mmap'd pages.
// Write transactions "materialize" nodes only along the path they modify.

func TestLesson04_BPlusTree_PagesVsNodes(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 4: B+ Tree — Pages vs Nodes ===")
	fmt.Println()

	// Create a bucket with enough data to see the tree structure
	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("tree"))
		for i := 0; i < 500; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := fmt.Sprintf("val-%04d", i)
			_ = b.Put([]byte(k), []byte(v))
		}
		return nil
	})

	fmt.Println("Page layout on disk (serialized, mmap'd):")
	fmt.Println()
	fmt.Printf("  ┌─────────────────────────────────────────┐\n")
	fmt.Printf("  │ Page Header (16 bytes)                  │\n")
	fmt.Printf("  │   id:       page number (Pgid)          │\n")
	fmt.Printf("  │   flags:    0x01=branch, 0x02=leaf      │\n")
	fmt.Printf("  │   count:    number of elements          │\n")
	fmt.Printf("  │   overflow: extra pages if data > 1 page│\n")
	fmt.Printf("  ├─────────────────────────────────────────┤\n")
	fmt.Printf("  │ Element headers (fixed-size array)      │\n")
	fmt.Printf("  │   Branch: [pos, ksize, pgid] × count    │\n")
	fmt.Printf("  │   Leaf:   [flags, pos, ksize, vsize] × N│\n")
	fmt.Printf("  ├─────────────────────────────────────────┤\n")
	fmt.Printf("  │ Key/Value data (variable-length)        │\n")
	fmt.Printf("  │   Referenced by pos offsets above       │\n")
	fmt.Printf("  └─────────────────────────────────────────┘\n")
	fmt.Println()

	fmt.Printf("  PageHeader size:     %d bytes\n", common.PageHeaderSize)
	fmt.Printf("  BranchElement size:  %d bytes (pos + ksize + pgid)\n", common.BranchPageElementSize)
	fmt.Printf("  LeafElement size:    %d bytes (flags + pos + ksize + vsize)\n", common.LeafPageElementSize)
	fmt.Println()

	// Walk the tree to show its structure
	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("tree"))
		stats := b.Stats()

		fmt.Println("Tree structure for 'tree' bucket (500 keys):")
		fmt.Printf("  Depth:        %d levels\n", stats.Depth)
		fmt.Printf("  Branch pages: %d (internal routing nodes)\n", stats.BranchPageN)
		fmt.Printf("  Leaf pages:   %d (hold actual key-value data)\n", stats.LeafPageN)
		fmt.Printf("  Total keys:   %d\n", stats.KeyN)
		fmt.Println()

		fmt.Println("Read path (no node materialization):")
		fmt.Println("  1. tx.page(rootPgid) → pointer into mmap")
		fmt.Println("  2. Binary search branch page elements")
		fmt.Println("  3. Follow pgid to child page")
		fmt.Println("  4. Repeat until leaf page")
		fmt.Println("  5. Binary search leaf elements")
		fmt.Println("  6. Return pointer to mmap'd key/value — ZERO COPY")
		fmt.Println()

		fmt.Println("Write path (materializes nodes along the path):")
		fmt.Println("  1. cursor.seek(key) → find insertion point")
		fmt.Println("  2. cursor.node() → materialize leaf node from page")
		fmt.Println("     (walks up stack, materializing branch nodes too)")
		fmt.Println("  3. node.put(key, value) → insert into inode slice")
		fmt.Println("  4. On commit:")
		fmt.Println("     a. node.rebalance() — merge underfull nodes")
		fmt.Println("     b. node.spill() — split overfull nodes + write to new pages")
		fmt.Println("     c. Old pages freed → added to freelist")

		return nil
	})
}

// ============================================================================
// LESSON 5: Cursor — Walking the B+ Tree
// ============================================================================
//
// The Cursor maintains a stack of (page/node, index) pairs — one per level
// of the tree. This is how it tracks its position for sequential traversal.
//
// The cursor works with both pages (read-only path) and nodes (write path).

func TestLesson05_Cursor(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 5: Cursor — Walking the B+ Tree ===")
	fmt.Println()

	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("alphabet"))
		for _, letter := range "abcdefghijklmnopqrstuvwxyz" {
			_ = b.Put([]byte(string(letter)), []byte(fmt.Sprintf("letter-%c", letter)))
		}
		return nil
	})

	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("alphabet"))
		c := b.Cursor()

		fmt.Println("Cursor operations (all O(log n) seek + O(1) step):")
		fmt.Println()

		// First/Last
		k, v := c.First()
		fmt.Printf("  First():  k=%s, v=%s\n", k, v)
		k, v = c.Last()
		fmt.Printf("  Last():   k=%s, v=%s\n", k, v)
		fmt.Println()

		// Seek (finds exact match or NEXT key — like LMDB's MDB_SET_RANGE)
		k, v = c.Seek([]byte("m"))
		fmt.Printf("  Seek(m):  k=%s, v=%s  (exact match)\n", k, v)
		k, v = c.Seek([]byte("m1"))
		fmt.Printf("  Seek(m1): k=%s, v=%s  (no exact match → next key)\n", k, v)
		fmt.Println()

		// Sequential scan
		fmt.Print("  Full scan: ")
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			fmt.Print(string(k))
		}
		fmt.Println()
		fmt.Println()

		// Range scan
		fmt.Print("  Range [d, h]: ")
		for k, _ := c.Seek([]byte("d")); k != nil && bytes.Compare(k, []byte("h")) <= 0; k, _ = c.Next() {
			fmt.Print(string(k), " ")
		}
		fmt.Println()
		fmt.Println()

		// Reverse scan
		fmt.Print("  Reverse scan: ")
		for k, _ := c.Last(); k != nil; k, _ = c.Prev() {
			fmt.Print(string(k))
		}
		fmt.Println()

		return nil
	})

	fmt.Println()
	fmt.Println("KEY INSIGHT: Cursor.seek() does binary search at each tree level.")
	fmt.Println("The stack tracks position at every level, so Next()/Prev() are O(1)")
	fmt.Println("amortized — just increment the index, or pop up and move to next branch.")
	fmt.Println("This is the same cursor model as LMDB.")
}

// ============================================================================
// LESSON 6: Transactions and COW (Copy-On-Write)
// ============================================================================
//
// bbolt uses Copy-On-Write, NOT in-place updates (unlike LMDB which does
// in-place updates on the same pages). When a write transaction modifies
// a node, the node is written to NEW pages, and the old pages are freed.
//
// This means:
// - Readers never block writers (they see the old pages via mmap)
// - Writers never block readers
// - Only ONE writer at a time (serialized via rwlock)
// - Old pages can't be reclaimed until all read transactions using them close

func TestLesson06_TransactionsAndCOW(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 6: Transactions and Copy-On-Write ===")
	fmt.Println()

	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("data"))
		_ = b.Put([]byte("key1"), []byte("original"))
		return nil
	})

	stats1 := db.Stats()
	fmt.Printf("After initial write:\n")
	fmt.Printf("  Free pages:    %d\n", stats1.FreePageN)
	fmt.Printf("  Pending pages: %d (freed but waiting for readers)\n", stats1.PendingPageN)
	fmt.Printf("  Total writes:  %d\n", stats1.TxStats.GetWrite())
	fmt.Println()

	// Demonstrate COW: modifying a key writes NEW pages
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("data"))
		_ = b.Put([]byte("key1"), []byte("modified"))
		return nil
	})

	stats2 := db.Stats()
	fmt.Printf("After modifying key1 (COW):\n")
	fmt.Printf("  Free pages:    %d (old pages were freed)\n", stats2.FreePageN)
	fmt.Printf("  Pending pages: %d\n", stats2.PendingPageN)
	newWrites := stats2.TxStats.GetWrite() - stats1.TxStats.GetWrite()
	fmt.Printf("  New writes:    %d page writes for one key change\n", newWrites)
	fmt.Println()

	fmt.Println("Why multiple writes for one key change?")
	fmt.Println("  COW must rewrite the ENTIRE PATH from leaf to root:")
	fmt.Println("  1. The leaf page containing the key")
	fmt.Println("  2. Branch pages pointing to that leaf (if any)")
	fmt.Println("  3. The freelist page")
	fmt.Println("  4. The meta page")
	fmt.Println()

	// Demonstrate reader/writer independence.
	// We use a separate DB with a large InitialMmapSize so that the write
	// transaction won't need to remap (which would deadlock with the open reader).
	fmt.Println("--- Reader/Writer independence ---")

	mvccDB := openTestDBWithLargeMmap(t)
	_ = mvccDB.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("mvcc"))
		_ = b.Put([]byte("key2"), []byte("value2"))
		return nil
	})

	// Start a read transaction — snapshots the database
	readTx, _ := mvccDB.Begin(false)
	val := readTx.Bucket([]byte("mvcc")).Get([]byte("key2"))
	fmt.Printf("  Reader sees: key2=%s\n", val)

	// Write on a separate goroutine (avoids same-goroutine deadlock on rwlock)
	done := make(chan struct{})
	go func() {
		_ = mvccDB.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("mvcc"))
			return b.Put([]byte("key2"), []byte("UPDATED"))
		})
		close(done)
	}()
	<-done

	// Reader still sees old value (MVCC!)
	val = readTx.Bucket([]byte("mvcc")).Get([]byte("key2"))
	fmt.Printf("  After write, reader still sees: key2=%s  ← MVCC!\n", val)
	_ = readTx.Rollback()

	// New reader sees updated value
	_ = mvccDB.View(func(tx *bolt.Tx) error {
		val := tx.Bucket([]byte("mvcc")).Get([]byte("key2"))
		fmt.Printf("  New reader sees: key2=%s\n", val)
		return nil
	})

	fmt.Println()
	fmt.Println("KEY INSIGHT: bbolt is COW (like ZFS/btrfs), LMDB is in-place update.")
	fmt.Println("COW trades write amplification for simpler crash recovery.")
	fmt.Println("Both achieve MVCC — readers get a consistent snapshot without locks.")
}

// ============================================================================
// LESSON 7: The Freelist — Page Recycling
// ============================================================================
//
// When COW writes new pages, old pages become free. The freelist tracks them.
// bbolt has two freelist implementations:
//   - Array: simple sorted slice of free page IDs
//   - HashMap: groups free pages by size for faster allocation
//
// Pages freed by a transaction can't be reused until ALL read transactions
// that might reference them have closed. This is the "pending" vs "free" distinction.

func TestLesson07_Freelist(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 7: The Freelist ===")
	fmt.Println()

	// Fill the database
	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("scratch"))
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := make([]byte, 100)
			_ = b.Put([]byte(k), v)
		}
		return nil
	})

	s1 := db.Stats()
	fi1, _ := os.Stat(db.Path())
	fmt.Printf("After filling 200 keys:\n")
	fmt.Printf("  File size:    %d bytes (%d pages)\n", fi1.Size(), fi1.Size()/int64(db.Info().PageSize))
	fmt.Printf("  Free pages:   %d\n", s1.FreePageN)
	fmt.Println()

	// Delete half the keys
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("scratch"))
		for i := 0; i < 100; i++ {
			k := fmt.Sprintf("key-%04d", i)
			_ = b.Delete([]byte(k))
		}
		return nil
	})

	s2 := db.Stats()
	fi2, _ := os.Stat(db.Path())
	fmt.Printf("After deleting 100 keys:\n")
	fmt.Printf("  File size:    %d bytes (doesn't shrink!)\n", fi2.Size())
	fmt.Printf("  Free pages:   %d (ready for reuse)\n", s2.FreePageN)
	fmt.Printf("  Free bytes:   %d\n", s2.FreeAlloc)
	fmt.Println()

	// Add new data — should reuse free pages
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("scratch"))
		for i := 200; i < 300; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := make([]byte, 100)
			_ = b.Put([]byte(k), v)
		}
		return nil
	})

	s3 := db.Stats()
	fi3, _ := os.Stat(db.Path())
	fmt.Printf("After adding 100 new keys:\n")
	fmt.Printf("  File size:    %d bytes (reused free pages, minimal growth)\n", fi3.Size())
	fmt.Printf("  Free pages:   %d\n", s3.FreePageN)
	fmt.Println()

	fmt.Println("Freelist types:")
	fmt.Printf("  Current type: %s\n", db.FreelistType)
	fmt.Println("  Array:   sorted []pgid — simple, O(n) allocation")
	fmt.Println("  HashMap: map[size][]pgid — O(1) allocation, slightly more memory")
	fmt.Println()
	fmt.Println("KEY INSIGHT: The file never shrinks. Free pages are reused internally.")
	fmt.Println("This is a shared trait with LMDB. Use db.compact() to reclaim space.")
}

// ============================================================================
// LESSON 8: Split and Spill — How the Tree Grows
// ============================================================================
//
// This test traces exactly what happens from Put() to disk, step by step.
//
// During a write transaction, Put/Delete modify in-memory nodes with no size
// constraints. At Commit(), two passes run:
//   1. rebalance() — merge underfull nodes (from deletions)          [node.go:365]
//   2. spill()     — split overfull nodes + write dirty nodes to pages [node.go:295]
// Then dirty pages are flushed and the meta page is written atomically.
//
// We use db.Begin(true) / tx.Commit() manually to observe stats between phases.

func TestLesson08_SplitAndSpill(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spill.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}

	pageSize := db.Info().PageSize
	fmt.Println("=== LESSON 8: Split and Spill ===")
	fmt.Printf("Page size: %d, split threshold: %d (pageSize × 50%%)\n",
		pageSize, int(float64(pageSize)*bolt.DefaultFillPercent))
	fmt.Printf("Rebalance threshold: %d (pageSize × 25%%)\n\n",
		int(float64(pageSize)*bolt.DefaultFillPercent)/2)

	// ── STEP 1: Seed the bucket with a small inline dataset ────────
	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("data"))
		for i := 0; i < 5; i++ {
			_ = b.Put([]byte(fmt.Sprintf("key-%04d", i)), []byte("small"))
		}
		return nil
	})

	fmt.Println("── BEFORE: 5 keys, inline bucket (no separate pages) ──")
	printBucketTree(t, db, "data")

	// ── STEP 2: Insert 495 more keys — triggers split at commit ────
	fmt.Println("── PUT 495 more keys (manual tx to observe stats) ──")
	fmt.Println()

	// Phase A: bucket.Put() — in-memory only
	//   bucket.go:481  c := b.Cursor()
	//   cursor.go:162  c.search(key, rootPgid) — binary search pages
	//   cursor.go:389  c.node() — MATERIALIZE path: page → node (read inodes from mmap)
	//   node.go:117    node.put(key, key, value, 0, 0) — insert into inodes slice
	//   (no size check, no split — just a Go slice append)
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	b := tx.Bucket([]byte("data"))
	for i := 5; i < 500; i++ {
		k := fmt.Sprintf("key-%04d", i)
		v := fmt.Sprintf("value-%04d-padding-to-make-it-bigger", i)
		_ = b.Put([]byte(k), []byte(v))
	}

	stats := tx.Stats()
	fmt.Println("  After Put (before Commit):")
	fmt.Printf("    nodes materialized: %d   (cursor.node() called bucket.node())\n", stats.GetNodeCount())
	fmt.Printf("    cursors created:    %d   (one per Put)\n", stats.GetCursorCount())
	fmt.Printf("    splits: %d  spills: %d  rebalances: %d  writes: %d\n",
		stats.GetSplit(), stats.GetSpill(), stats.GetRebalance(), stats.GetWrite())
	fmt.Println("    → All zeros — nothing happens until Commit()")
	fmt.Println()

	// Phase B: tx.Commit() — rebalance, spill, split, write to disk
	//   tx.go:195  tx.root.rebalance()  — no-op (no deletions, no unbalanced nodes)
	//   tx.go:204  tx.root.spill()      — this is where the work happens:
	//     bucket.go:753  child.inlineable()? 500 keys = NO → child.spill()
	//     node.go:315    n.split(pageSize) — split the 500-inode node into ~3 pieces
	//     node.go:250    first split creates parent branch node
	//     node.go:319    freelist.Free(old page)
	//     node.go:324    tx.allocate() — get new pages (from freelist or grow file)
	//     node.go:334    node.write(page) → WriteInodeToPage() serializes inodes
	//     node.go:344    parent.put(key, pgid) — register child in parent's inodes
	//   tx.go:212  meta.root = tx.root.RootPage()
	//   tx.go:216  freelist.Free(old freelist page)
	//   tx.go:220  tx.commitFreelist() — write freelist to a new page
	//   tx.go:244  tx.write() — writeAt() each dirty page, then fdatasync()
	//   tx.go:267  tx.writeMeta() — write meta page (txid % 2), fdatasync() ← COMMIT POINT
	err = tx.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Read the committed stats from the DB
	_ = db.View(func(tx *bolt.Tx) error {
		s := db.Stats()
		fmt.Println("  After Commit:")
		fmt.Printf("    splits:     %d   (node.splitTwo split the oversized leaf)\n", s.TxStats.GetSplit())
		fmt.Printf("    spills:     %d   (each split piece + branch + root written to page)\n", s.TxStats.GetSpill())
		fmt.Printf("    rebalances: %d   (no deletions, nothing to merge)\n", s.TxStats.GetRebalance())
		fmt.Printf("    writes:     %d   (dirty pages flushed with writeAt + fdatasync)\n", s.TxStats.GetWrite())
		fmt.Printf("    page allocs: %d\n", s.TxStats.GetPageCount())
		return nil
	})
	fmt.Println()

	fmt.Println("── AFTER: tree on disk ──")
	printBucketTree(t, db, "data")

	// ── STEP 2b: Put ONE key — prove only the touched path is materialized ──
	fmt.Println("── PUT 1 key into middle leaf (verify partial materialization) ──")
	fmt.Println()
	fmt.Println("  Tree has 4 nodes: 1 branch + 3 leaves.")
	fmt.Println("  Putting key-0200 touches the branch (to route) + leaf page 3 only.")
	fmt.Println()

	tx2, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}

	b2 := tx2.Bucket([]byte("data"))

	// Before any Put — nothing materialized yet
	s0 := tx2.Stats()
	fmt.Printf("  Before Put:  nodes=%d  cursors=%d\n", s0.GetNodeCount(), s0.GetCursorCount())

	// Put one key that lands in the middle leaf (key-0138..key-0273 → page 3)
	_ = b2.Put([]byte("key-0200"), []byte("updated"))

	s1 := tx2.Stats()
	fmt.Printf("  After 1 Put: nodes=%d  cursors=%d\n", s1.GetNodeCount(), s1.GetCursorCount())
	fmt.Println()

	//   cursor.node() walks the stack and materializes each level:
	//     bucket.node(branchPgid=7, nil)     → node #1 (branch, root of "data")
	//     n.childAt(1)                       → node #2 (leaf page 3, key-0138..key-0273)
	//   Leaf pages 2 and 6 are NEVER touched — still raw mmap, no node created.
	fmt.Printf("  → Only %d nodes materialized (branch + 1 leaf), NOT all 4.\n", s1.GetNodeCount())
	fmt.Println("    Page 2 (key-0000..key-0137): untouched, still raw mmap")
	fmt.Println("    Page 6 (key-0274..key-0499): untouched, still raw mmap")
	fmt.Println()

	// Put another key that lands in a DIFFERENT leaf (page 2)
	_ = b2.Put([]byte("key-0050"), []byte("updated"))
	s2 := tx2.Stats()
	fmt.Printf("  After 2nd Put (different leaf): nodes=%d\n", s2.GetNodeCount())
	fmt.Printf("  → Now %d nodes: branch + 2 leaves. Page 6 still untouched.\n", s2.GetNodeCount())
	fmt.Println()

	err = tx2.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// ── STEP 3: Delete most keys — triggers rebalance at commit ────
	fmt.Println("── DELETE 490 keys (triggers rebalance) ──")
	fmt.Println()

	// Phase A: bucket.Delete() — in-memory only
	//   bucket.go:497  c := b.Cursor()
	//   cursor.go:162  c.seek(key) — find the key
	//   cursor.go:389  c.node() — materialize leaf node
	//   cursor.go:152  c.node().del(key) — remove from inodes
	//   node.go:158    n.unbalanced = true  ← FLAGS this node for rebalance
	dbStatsBefore := db.Stats()
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("data"))
		for i := 0; i < 490; i++ {
			_ = b.Delete([]byte(fmt.Sprintf("key-%04d", i)))
		}
		return nil
	})
	dbStatsAfter := db.Stats()

	// At Commit():
	//   tx.go:195  tx.root.rebalance()
	//     bucket.go:854  for each node in bucket.nodes: node.rebalance()
	//       node.go:366  if !n.unbalanced → skip
	//       node.go:376  if n.size() <= threshold(25%) OR n.inodes <= minKeys:
	//       node.go:418    merge with sibling → append sibling's inodes
	//       node.go:441    parent.del(sibling.key) → parent loses a child
	//       node.go:447    parent.rebalance() → cascade upward
	//     Eventually: all leaves merge into one, branch collapses
	//   tx.go:204  tx.root.spill()
	//     bucket.go:753  child.inlineable()? 10 keys, no sub-buckets, small = YES
	//     bucket.go:754    child.free() — release old pages to freelist
	//     bucket.go:755    child.write() — serialize as inline value in parent
	fmt.Println("  After Commit:")
	fmt.Printf("    rebalances: %d  (nodes merged because they fell below 25%% threshold)\n",
		dbStatsAfter.TxStats.GetRebalance()-dbStatsBefore.TxStats.GetRebalance())
	fmt.Printf("    node derefs: %d  (nodes freed during merge)\n",
		dbStatsAfter.TxStats.GetNodeDeref()-dbStatsBefore.TxStats.GetNodeDeref())
	fmt.Println()

	fmt.Println("── AFTER: tree collapsed back to inline ──")
	printBucketTree(t, db, "data")

	// ── STEP 4: Insert again — freelist pages reused ───────────────
	fmt.Println("── INSERT 500 more keys (pages reused from freelist) ──")
	_ = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("data"))
		for i := 500; i < 1000; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := fmt.Sprintf("value-%04d-padding-to-make-it-bigger", i)
			_ = b.Put([]byte(k), []byte(v))
		}
		return nil
	})

	// At spill time:
	//   node.go:324  tx.allocate() → db.go:1160 freelist.Allocate()
	//   Pages freed in step 3 are now available — file doesn't grow
	fmt.Println("── AFTER: tree grows again, reusing freed pages ──")
	printBucketTree(t, db, "data")

	db.Close()
}

func printBucketTree(t *testing.T, db *bolt.DB, bucketName string) {
	t.Helper()
	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		stats := b.Stats()
		fmt.Printf("  depth=%d  branches=%d  leaves=%d  keys=%d\n",
			stats.Depth, stats.BranchPageN, stats.LeafPageN, stats.KeyN)
		return nil
	})

	pageSize := db.Info().PageSize
	data, err := os.ReadFile(db.Path())
	if err != nil {
		t.Fatal(err)
	}

	getPage := func(id int) *common.Page {
		return (*common.Page)(unsafe.Pointer(&data[id*pageSize]))
	}

	meta0 := getPage(0).Meta()
	meta1 := getPage(1).Meta()
	meta := meta0
	if meta1.Txid() > meta0.Txid() {
		meta = meta1
	}

	rootPage := getPage(int(meta.RootBucket().RootPage()))

	var bucketPgid common.Pgid
	for i := uint16(0); i < rootPage.Count(); i++ {
		elem := rootPage.LeafPageElement(i)
		if elem.IsBucketEntry() && string(elem.Key()) == bucketName {
			bucket := (*common.InBucket)(unsafe.Pointer(&elem.Value()[0]))
			bucketPgid = bucket.RootPage()
			if bucketPgid == 0 {
				fmt.Printf("  → inline (pgid=0, data embedded in parent leaf)\n\n")
				return
			}
			break
		}
	}

	var walkTree func(pgid common.Pgid, depth int)
	walkTree = func(pgid common.Pgid, depth int) {
		p := getPage(int(pgid))
		indent := strings.Repeat("    ", depth)

		if p.IsBranchPage() {
			fmt.Printf("%s  BRANCH page=%d  children=%d\n", indent, p.Id(), p.Count())
			for i := uint16(0); i < p.Count(); i++ {
				elem := p.BranchPageElement(i)
				fmt.Printf("%s    [%d] key=%-10q → page %d\n", indent, i, elem.Key(), elem.Pgid())
			}
			for i := uint16(0); i < p.Count(); i++ {
				walkTree(p.BranchPageElement(i).Pgid(), depth+1)
			}
		} else if p.IsLeafPage() && p.Count() > 0 {
			first := p.LeafPageElement(0)
			last := p.LeafPageElement(p.Count() - 1)
			fmt.Printf("%s  LEAF   page=%d  keys=%d  [%q .. %q]\n",
				indent, p.Id(), p.Count(), first.Key(), last.Key())
		}
	}

	walkTree(bucketPgid, 0)
	fmt.Println()
}

// ============================================================================
// LESSON 9: Raw Page Byte Layout
// ============================================================================
//
// Let's read the actual bytes on disk to see exactly how each page is laid out.
// We dump the fresh 4-page DB first, then a DB after inserting some keys.
//
// Struct definitions (source locations):
//   Page              — internal/common/page.go:31
//   Meta              — internal/common/meta.go:12
//   InBucket          — internal/common/bucket.go:14
//   leafPageElement   — internal/common/page.go:261
//   branchPageElement — internal/common/page.go:225

func TestLesson09_RawPageByteLayout(t *testing.T) {
	fmt.Println("=== LESSON 9: Raw Page Byte Layout ===")
	fmt.Println()

	// Print struct definitions with byte offsets
	fmt.Println("--- Struct Definitions ---")
	fmt.Println()
	fmt.Println("Page header — internal/common/page.go:31")
	fmt.Println("  type Page struct {")
	fmt.Printf("      id       Pgid   // offset 0,  size %d  — page number\n", unsafe.Sizeof(common.Pgid(0)))
	fmt.Printf("      flags    uint16 // offset %d,  size 2  — 0x01=branch, 0x02=leaf, 0x04=meta, 0x10=freelist\n", unsafe.Sizeof(common.Pgid(0)))
	fmt.Printf("      count    uint16 // offset %d, size 2  — number of elements\n", unsafe.Sizeof(common.Pgid(0))+2)
	fmt.Printf("      overflow uint32 // offset %d, size 4  — extra pages if data > 1 page\n", unsafe.Sizeof(common.Pgid(0))+4)
	fmt.Printf("  }  // total: %d bytes\n", common.PageHeaderSize)
	fmt.Println()
	fmt.Println("Meta — internal/common/meta.go:12  (lives right after Page header in meta pages)")
	fmt.Println("  type Meta struct {")
	fmt.Println("      magic    uint32   // offset 0,  size 4  — 0xED0CDAED")
	fmt.Println("      version  uint32   // offset 4,  size 4  — format version (2)")
	fmt.Println("      pageSize uint32   // offset 8,  size 4")
	fmt.Println("      flags    uint32   // offset 12, size 4  — reserved")
	fmt.Println("      root     InBucket // offset 16, size 16 — root bucket header")
	fmt.Println("      freelist Pgid     // offset 32, size 8  — freelist page id")
	fmt.Println("      pgid     Pgid     // offset 40, size 8  — high water mark")
	fmt.Println("      txid     Txid     // offset 48, size 8  — transaction id")
	fmt.Println("      checksum uint64   // offset 56, size 8  — FNV-1a of above")
	fmt.Printf("  }  // total: %d bytes\n", unsafe.Sizeof(common.Meta{}))
	fmt.Println()
	fmt.Println("InBucket — internal/common/bucket.go:14")
	fmt.Println("  type InBucket struct {")
	fmt.Println("      root     Pgid   // offset 0, size 8 — root page of bucket's B+ tree")
	fmt.Println("      sequence uint64 // offset 8, size 8 — auto-increment counter")
	fmt.Printf("  }  // total: %d bytes\n", common.BucketHeaderSize)
	fmt.Println()
	fmt.Println("leafPageElement — internal/common/page.go:261")
	fmt.Println("  type leafPageElement struct {")
	fmt.Println("      flags uint32 // offset 0,  size 4 — 0x01 = bucket entry, 0x00 = normal kv")
	fmt.Println("      pos   uint32 // offset 4,  size 4 — relative offset from THIS element to key data")
	fmt.Println("      ksize uint32 // offset 8,  size 4 — key length")
	fmt.Println("      vsize uint32 // offset 12, size 4 — value length")
	fmt.Printf("  }  // total: %d bytes\n", common.LeafPageElementSize)
	fmt.Println()
	fmt.Println("branchPageElement — internal/common/page.go:225")
	fmt.Println("  type branchPageElement struct {")
	fmt.Println("      pos   uint32 // offset 0,  size 4 — relative offset from THIS element to key")
	fmt.Println("      ksize uint32 // offset 4,  size 4 — key length")
	fmt.Println("      pgid  Pgid   // offset 8,  size 8 — child page id")
	fmt.Printf("  }  // total: %d bytes\n", common.BranchPageElementSize)
	fmt.Println()

	// ---- Part A: Fresh DB ----
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println("PART A: Fresh database (no writes)")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println()

	db := openTestDB(t)
	pageSize := db.Info().PageSize
	path := db.Path()
	db.Close()

	data, _ := os.ReadFile(path)
	numPages := len(data) / pageSize

	for i := 0; i < numPages; i++ {
		fmt.Println(strings.Repeat("-", 70))
		pageData := data[i*pageSize : (i+1)*pageSize]
		dumpPage(pageData, i, pageSize)
	}

	// ---- Part B: After inserting data ----
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println("PART B: After inserting 3 key-value pairs into a 'users' bucket")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Println()

	db2 := openTestDB(t)
	_ = db2.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("users"))
		_ = b.Put([]byte("alice"), []byte("admin"))
		_ = b.Put([]byte("bob"), []byte("user"))
		_ = b.Put([]byte("charlie"), []byte("viewer"))
		return nil
	})
	pageSize2 := db2.Info().PageSize
	path2 := db2.Path()
	db2.Close()

	data2, _ := os.ReadFile(path2)
	numPages2 := len(data2) / pageSize2

	for i := 0; i < numPages2; i++ {
		fmt.Println(strings.Repeat("-", 70))
		pageData := data2[i*pageSize2 : (i+1)*pageSize2]
		dumpPage(pageData, i, pageSize2)
	}

	fmt.Println()
	fmt.Println("KEY INSIGHT: The `pos` field in each element is a RELATIVE offset from")
	fmt.Println("that element's own address to the start of its key data — NOT an absolute")
	fmt.Println("offset within the page. See leafPageElement.Key():")
	fmt.Println("  func (n *leafPageElement) Key() []byte {")
	fmt.Println("      return UnsafeByteSlice(unsafe.Pointer(n), 0, int(n.pos), int(n.pos)+int(n.ksize))")
	fmt.Println("  }")
	fmt.Println("This pointer arithmetic is defined in internal/common/page.go:310.")
	fmt.Println()
	fmt.Println("Unlike SQLite (which packs cells from the end of the page toward the front),")
	fmt.Println("bbolt packs key/value data sequentially RIGHT AFTER the element headers.")
	fmt.Println("See internal/common/inode.go:70 — WriteInodeToPage().")
}

// ============================================================================
// LESSON 10: Performance Characteristics and Comparison with LMDB
// ============================================================================

func TestLesson10_PerformanceAndLMDB(t *testing.T) {
	db := openTestDB(t)

	fmt.Println("=== LESSON 10: Performance and LMDB Comparison ===")
	fmt.Println()

	// Bulk insert benchmark
	n := 50000
	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("bench"))
		for i := 0; i < n; i++ {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(i))
			_ = b.Put(k, k)
		}
		return nil
	})

	_ = db.View(func(tx *bolt.Tx) error {
		stats := tx.Bucket([]byte("bench")).Stats()
		txStats := tx.Stats()
		fi, _ := os.Stat(db.Path())

		fmt.Printf("Bulk insert of %d keys:\n", n)
		fmt.Printf("  Tree depth:     %d\n", stats.Depth)
		fmt.Printf("  Branch pages:   %d\n", stats.BranchPageN)
		fmt.Printf("  Leaf pages:     %d\n", stats.LeafPageN)
		fmt.Printf("  File size:      %.1f MB\n", float64(fi.Size())/(1024*1024))
		fmt.Printf("  Leaf util:      %.1f%%\n", float64(stats.LeafInuse)/float64(stats.LeafAlloc)*100)
		fmt.Printf("  Page writes:    %d\n", txStats.GetWrite())
		fmt.Printf("  Page allocs:    %d\n", txStats.GetPageCount())
		return nil
	})

	fmt.Println()
	fmt.Println("┌─────────────────────┬────────────────────┬──────────────────────┐")
	fmt.Println("│                     │ bbolt              │ LMDB                 │")
	fmt.Println("├─────────────────────┼────────────────────┼──────────────────────┤")
	fmt.Println("│ Language            │ Pure Go            │ C                    │")
	fmt.Println("│ Write strategy      │ Copy-on-Write      │ Copy-on-Write        │")
	fmt.Println("│ Crash recovery      │ Dual meta (COW)    │ Dual meta (COW)      │")
	fmt.Println("│ Writers             │ 1 (serialized)     │ 1 (serialized)       │")
	fmt.Println("│ Readers             │ Many (lock-free)   │ Many (lock-free)     │")
	fmt.Println("│ File growth         │ Never shrinks      │ Never shrinks        │")
	fmt.Println("│ Nested buckets      │ Yes (sub-B+ trees) │ No (flat DBIs)       │")
	fmt.Println("│ Inline buckets      │ Yes (small values) │ No                   │")
	fmt.Println("│ Page size           │ OS page (4KB)      │ OS page (4KB)        │")
	fmt.Println("│ Freelist            │ Array or HashMap   │ B+ tree (freeDB)     │")
	fmt.Println("│ Read performance    │ Excellent (mmap)   │ Excellent (mmap)     │")
	fmt.Println("│ Write performance   │ Good               │ Better (C, no GC)    │")
	fmt.Println("│ Used by             │ etcd, Consul, ...  │ LDAP, Postfix, ...   │")
	fmt.Println("└─────────────────────┴────────────────────┴──────────────────────┘")
	fmt.Println()
	fmt.Println("KEY INSIGHT: Both use COW B+ trees with dual meta pages — same design.")
	fmt.Println("bbolt is a Go port of LMDB's architecture (via bolt). LMDB is faster")
	fmt.Println("mainly because it's C with no GC, not because of a different strategy.")
}

// ============================================================================
// LESSON 11: Inspect the Tree Structure Visually
// ============================================================================

func TestLesson11_TreeVisualization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vis.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}

	fmt.Println("=== LESSON 11: Tree Structure Visualization ===")
	fmt.Println()

	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("vis"))
		for i := 0; i < 1000; i++ {
			k := fmt.Sprintf("key-%04d", i)
			v := fmt.Sprintf("value-%04d-padding-to-make-it-bigger plus extra padding %v", i, strings.Repeat("=", 800))
			_ = b.Put([]byte(k), []byte(v))
		}
		return nil
	})

	pageSize := db.Info().PageSize
	db.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	getPage := func(id int) *common.Page {
		return (*common.Page)(unsafe.Pointer(&data[id*pageSize]))
	}

	// Find the active meta page
	meta0 := getPage(0).Meta()
	meta1 := getPage(1).Meta()
	meta := meta0
	if meta1.Txid() > meta0.Txid() {
		meta = meta1
	}

	rootPage := getPage(int(meta.RootBucket().RootPage()))

	// Find the "vis" bucket's root pgid from the root leaf page
	var visPgid common.Pgid
	for i := uint16(0); i < rootPage.Count(); i++ {
		elem := rootPage.LeafPageElement(i)
		if elem.IsBucketEntry() && string(elem.Key()) == "vis" {
			bucket := (*common.InBucket)(unsafe.Pointer(&elem.Value()[0]))
			visPgid = bucket.RootPage()
			break
		}
	}

	fmt.Printf("'vis' bucket root: page %d\n\n", visPgid)

	// Recursive tree walk
	var walkTree func(pgid common.Pgid, depth int)
	walkTree = func(pgid common.Pgid, depth int) {
		p := getPage(int(pgid))
		indent := strings.Repeat("  ", depth)

		if p.IsBranchPage() {
			fmt.Printf("%sBRANCH page=%d  children=%d\n", indent, p.Id(), p.Count())
			for i := uint16(0); i < p.Count(); i++ {
				elem := p.BranchPageElement(i)
				fmt.Printf("%s  [%d] key=%-8q → page %d\n", indent, i, elem.Key(), elem.Pgid())
			}
			fmt.Println()
			for i := uint16(0); i < p.Count(); i++ {
				elem := p.BranchPageElement(i)
				walkTree(elem.Pgid(), depth+1)
			}
		} else if p.IsLeafPage() && p.Count() > 0 {
			first := p.LeafPageElement(0)
			last := p.LeafPageElement(p.Count() - 1)
			fmt.Printf("%sLEAF   page=%d  keys=%d  [%q .. %q]\n",
				indent, p.Id(), p.Count(), first.Key(), last.Key())
		}
	}

	walkTree(visPgid, 0)
}

// ============================================================================
// LESSON 12: Full Commit Walkthrough
// ============================================================================
//
// Let's trace exactly what happens during a write transaction commit.
// This connects all the pieces: cursor, node, split, spill, freelist, meta.

func TestLesson12_CommitWalkthrough(t *testing.T) {
	db := openTestDB(t)
	db.StrictMode = true // enable consistency checking

	fmt.Println("=== LESSON 12: Full Commit Walkthrough ===")
	fmt.Println()

	_ = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("trace"))
		for i := 0; i < 100; i++ {
			_ = b.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v"))
		}
		return nil
	})

	fmt.Println("Tracing: db.Update(func(tx) { bucket.Put(\"new-key\", \"new-val\") })")
	fmt.Println()
	fmt.Println("1. db.Begin(writable=true)")
	fmt.Println("   ├─ Acquire rwlock (only one writer)")
	fmt.Println("   ├─ Copy current meta page → tx.meta (snapshot)")
	fmt.Println("   ├─ Increment tx.meta.txid")
	fmt.Println("   ├─ Initialize root bucket from meta.root")
	fmt.Println("   └─ freelist.ReleasePendingPages() (reclaim old tx pages)")
	fmt.Println()
	fmt.Println("2. bucket.Put(key, value)")
	fmt.Println("   ├─ cursor.seek(key)")
	fmt.Println("   │   ├─ search(key, rootPgid)")
	fmt.Println("   │   │   ├─ pageNode(pgid) → get page from mmap")
	fmt.Println("   │   │   ├─ binary search on branch elements")
	fmt.Println("   │   │   └─ recurse into child page")
	fmt.Println("   │   └─ nsearch(key) → binary search on leaf")
	fmt.Println("   ├─ cursor.node() → MATERIALIZE the path")
	fmt.Println("   │   ├─ Walk stack from root to leaf")
	fmt.Println("   │   ├─ For each level: bucket.node(pgid, parent)")
	fmt.Println("   │   │   ├─ Create node{} in memory")
	fmt.Println("   │   │   ├─ node.read(page) → copy inodes from page")
	fmt.Println("   │   │   └─ Cache in bucket.nodes[pgid]")
	fmt.Println("   │   └─ Returns the leaf node")
	fmt.Println("   └─ node.put(key, key, value, 0, 0)")
	fmt.Println("       └─ Binary search → insert into inodes slice")
	fmt.Println()
	fmt.Println("3. tx.Commit()")
	fmt.Println("   ├─ root.rebalance()")
	fmt.Println("   │   └─ For each touched node with deletions:")
	fmt.Println("   │       ├─ If underfull → merge with sibling")
	fmt.Println("   │       └─ If root branch has 1 child → collapse")
	fmt.Println("   ├─ root.spill()")
	fmt.Println("   │   ├─ Spill child buckets first (inline if small)")
	fmt.Println("   │   ├─ rootNode.spill():")
	fmt.Println("   │   │   ├─ Sort children, spill them recursively")
	fmt.Println("   │   │   ├─ Split oversized nodes")
	fmt.Println("   │   │   ├─ Free old page → freelist.Free(txid, page)")
	fmt.Println("   │   │   ├─ Allocate new page → tx.allocate()")
	fmt.Println("   │   │   └─ node.write(page) → serialize to page")
	fmt.Println("   │   └─ Update meta.root.rootPage")
	fmt.Println("   ├─ commitFreelist()")
	fmt.Println("   │   ├─ Allocate page for freelist")
	fmt.Println("   │   └─ freelist.Write(page)")
	fmt.Println("   ├─ db.grow() if high-water mark moved")
	fmt.Println("   ├─ tx.write() — flush dirty pages")
	fmt.Println("   │   ├─ Sort pages by ID")
	fmt.Println("   │   ├─ writeAt(buf, offset) for each page")
	fmt.Println("   │   └─ fdatasync() ← data durable here")
	fmt.Println("   ├─ tx.writeMeta() — THE COMMIT POINT")
	fmt.Println("   │   ├─ Write meta to page (txid % 2)")
	fmt.Println("   │   └─ fdatasync() ← commit visible to future txns")
	fmt.Println("   └─ tx.close()")
	fmt.Println("       ├─ Update freelist stats")
	fmt.Println("       ├─ Release rwlock")
	fmt.Println("       └─ Clear references")

	s := db.Stats()
	fmt.Println()
	fmt.Printf("Proof — TxStats after our writes:\n")
	fmt.Printf("  Page allocs:    %d\n", s.TxStats.GetPageCount())
	fmt.Printf("  Node allocs:    %d\n", s.TxStats.GetNodeCount())
	fmt.Printf("  Node derefs:    %d\n", s.TxStats.GetNodeDeref())
	fmt.Printf("  Rebalances:     %d\n", s.TxStats.GetRebalance())
	fmt.Printf("  Splits:         %d\n", s.TxStats.GetSplit())
	fmt.Printf("  Spills:         %d\n", s.TxStats.GetSpill())
	fmt.Printf("  Disk writes:    %d\n", s.TxStats.GetWrite())
}

// ============================================================================
// LESSON 13: Architecture Summary — Code Map
// ============================================================================

func TestLesson13_CodeMap(t *testing.T) {
	fmt.Println("=== LESSON 13: bbolt Code Map ===")
	fmt.Println()
	fmt.Println("Recommended reading order (top-down):")
	fmt.Println()
	fmt.Println("  1. doc.go              — Project overview")
	fmt.Println("  2. db.go               — DB struct, Open(), mmap, allocate, meta management")
	fmt.Println("  3. tx.go               — Transaction lifecycle, Commit(), write(), writeMeta()")
	fmt.Println("  4. bucket.go           — Bucket CRUD, inlining, spill(), rebalance()")
	fmt.Println("  5. cursor.go           — B+ tree traversal, seek, binary search")
	fmt.Println("  6. node.go             — In-memory B+ tree node, split, spill, put/del")
	fmt.Println()
	fmt.Println("  Internal packages:")
	fmt.Println("  7. internal/common/page.go  — Page struct, leaf/branch elements")
	fmt.Println("  8. internal/common/meta.go  — Meta page (magic, txid, root pointer)")
	fmt.Println("  9. internal/common/inode.go — Inode (in-memory element)")
	fmt.Println("  10. internal/freelist/      — Array and HashMap freelist implementations")
	fmt.Println()
	fmt.Println("Object hierarchy:")
	fmt.Println()
	fmt.Println("  DB (database file)")
	fmt.Println("  ├─ meta0, meta1         (two meta pages for crash safety)")
	fmt.Println("  ├─ freelist              (tracks free pages)")
	fmt.Println("  ├─ pagePool              (sync.Pool for page buffers)")
	fmt.Println("  └─ Tx (transaction)")
	fmt.Println("     ├─ meta               (snapshot of DB meta)")
	fmt.Println("     ├─ pages              (dirty page cache, write-tx only)")
	fmt.Println("     └─ root Bucket")
	fmt.Println("        ├─ InBucket        (header: root pgid, sequence)")
	fmt.Println("        ├─ rootNode *node  (materialized root, write-tx only)")
	fmt.Println("        ├─ nodes           (node cache by pgid)")
	fmt.Println("        ├─ buckets         (child bucket cache)")
	fmt.Println("        └─ Cursor")
	fmt.Println("           └─ stack []elemRef  (position at each tree level)")
	fmt.Println()
	fmt.Println("Data flow:")
	fmt.Println()
	fmt.Println("  READ:  mmap → Page → Cursor binary search → return pointer")
	fmt.Println("  WRITE: Page → Node (materialize) → modify inodes → spill → new Page → write")
}

// ============================================================================
// Helpers
// ============================================================================

func dumpAllPages(t *testing.T, db *bolt.DB) {
	t.Helper()
	pageSize := db.Info().PageSize
	path := db.Path()
	db.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	totalPages := len(data) / pageSize
	fmt.Println()
	fmt.Println("=== PAGE DUMP ===")
	fmt.Printf("File size: %d bytes (%d pages x %d bytes/page)\n\n", len(data), totalPages, pageSize)

	fmt.Println("PAGE MAP:")
	fmt.Println("┌───────┬────────────┬───────┬──────────┐")
	fmt.Println("│ Page  │ Type       │ Count │ Overflow │")
	fmt.Println("├───────┼────────────┼───────┼──────────┤")
	for i := 0; i < totalPages; i++ {
		offset := i * pageSize
		pageData := data[offset : offset+pageSize]
		p := (*common.Page)(unsafe.Pointer(&pageData[0]))
		typ := p.Typ()
		if !p.IsValidPage() && allZeros(pageData) {
			typ = "free"
		}
		fmt.Printf("│ %5d │ %-10s │ %5d │ %8d │\n", i, typ, p.Count(), p.Overflow())
	}
	fmt.Println("└───────┴────────────┴───────┴──────────┘")
	fmt.Println()

	for i := 0; i < totalPages; i++ {
		offset := i * pageSize
		pageData := data[offset : offset+pageSize]
		fmt.Printf("════════════════════════════════════════════════════════════════\n")
		dumpPage(pageData, i, pageSize)
	}
}

func openTestDB(t *testing.T) *bolt.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func openTestDBWithLargeMmap(t *testing.T) *bolt.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mvcc.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{
		InitialMmapSize: 1 << 20, // 1 MB — enough to avoid remap during small writes
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func printMetaPages(t *testing.T, db *bolt.DB) {
	t.Helper()
	pageSize := db.Info().PageSize
	data, err := os.ReadFile(db.Path())
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		offset := i * pageSize
		p := (*common.Page)(unsafe.Pointer(&data[offset]))
		m := p.Meta()
		fmt.Printf("  Meta page %d: txid=%d, root.pgid=%d, freelist.pgid=%d, hwm.pgid=%d\n",
			i, m.Txid(), m.RootBucket().RootPage(), m.Freelist(), m.Pgid())
	}
	fmt.Println()
}

func printBucketStructure(bs bolt.BucketStructure, depth int) {
	indent := ""
	for i := 0; i < depth; i++ {
		indent += "  "
	}
	fmt.Printf("  %s📦 %s (keys: %d)\n", indent, bs.Name, bs.KeyN)
	for _, child := range bs.Children {
		printBucketStructure(child, depth+1)
	}
}

// dumpPage prints a detailed byte-level layout of a single page.
func dumpPage(pageData []byte, pageNum, pageSize int) {
	p := (*common.Page)(unsafe.Pointer(&pageData[0]))

	switch {
	case p.IsMetaPage():
		dumpMetaPage(pageData, pageNum, pageSize)
	case p.IsFreelistPage():
		dumpFreelistPage(pageData, pageNum, pageSize)
	case p.IsLeafPage():
		dumpLeafPage(pageData, pageNum, pageSize)
	case p.IsBranchPage():
		dumpBranchPage(pageData, pageNum, pageSize)
	default:
		if allZeros(pageData) {
			fmt.Printf("PAGE %d: FREE (all zeros)\n\n", pageNum)
		} else {
			fmt.Printf("PAGE %d: unknown (flags=0x%02x)\n\n", pageNum, p.Flags())
		}
	}
}

func dumpMetaPage(pageData []byte, pageNum, pageSize int) {
	p := (*common.Page)(unsafe.Pointer(&pageData[0]))
	m := p.Meta()
	hdrSize := int(common.PageHeaderSize)
	metaSize := int(unsafe.Sizeof(common.Meta{}))
	usedBytes := hdrSize + metaSize

	fmt.Printf("PAGE %d: META  (file offset 0x%04x — 0x%04x)\n\n", pageNum, pageNum*pageSize, (pageNum+1)*pageSize-1)
	fmt.Printf("  ┌─ Page Header [0x%04x — 0x%04x] (%d bytes)\n", 0, hdrSize-1, hdrSize)
	fmt.Printf("  │   id:       %d\n", p.Id())
	fmt.Printf("  │   flags:    0x%04x (MetaPageFlag)\n", p.Flags())
	fmt.Printf("  │   count:    %d\n", p.Count())
	fmt.Printf("  │   overflow: %d\n", p.Overflow())
	fmt.Printf("  │\n")
	fmt.Printf("  ├─ Meta [0x%04x — 0x%04x] (%d bytes)\n", hdrSize, hdrSize+metaSize-1, metaSize)
	fmt.Printf("  │   magic:    0x%08X", m.Magic())
	if m.Magic() == common.Magic {
		fmt.Print("  (0xED0CDAED)")
	}
	fmt.Println()
	fmt.Printf("  │   version:  %d\n", m.Version())
	fmt.Printf("  │   pageSize: %d\n", m.PageSize())
	fmt.Printf("  │   flags:    0x%08x\n", m.Flags())
	fmt.Printf("  │   root:     InBucket{pgid=%d, seq=%d}\n", m.RootBucket().RootPage(), m.RootBucket().InSequence())
	fmt.Printf("  │   freelist: pgid=%d\n", m.Freelist())
	fmt.Printf("  │   pgid:     %d  (high water mark)\n", m.Pgid())
	fmt.Printf("  │   txid:     %d\n", m.Txid())
	fmt.Printf("  │   checksum: 0x%016x\n", m.Checksum())
	fmt.Printf("  │\n")
	fmt.Printf("  └─ Unused [0x%04x — 0x%04x] (%d bytes of zeros)\n\n", usedBytes, pageSize-1, pageSize-usedBytes)
	hexDump(pageData[:usedBytes], 4)
	fmt.Println()
}

func dumpFreelistPage(pageData []byte, pageNum, pageSize int) {
	p := (*common.Page)(unsafe.Pointer(&pageData[0]))
	hdrSize := int(common.PageHeaderSize)

	fmt.Printf("PAGE %d: FREELIST  (file offset 0x%04x — 0x%04x)\n\n", pageNum, pageNum*pageSize, (pageNum+1)*pageSize-1)
	fmt.Printf("  ┌─ Page Header [0x%04x — 0x%04x] (%d bytes)\n", 0, hdrSize-1, hdrSize)
	fmt.Printf("  │   id:       %d\n", p.Id())
	fmt.Printf("  │   flags:    0x%04x (FreelistPageFlag)\n", p.Flags())
	fmt.Printf("  │   count:    %d\n", p.Count())
	fmt.Printf("  │   overflow: %d\n", p.Overflow())

	if p.Count() > 0 {
		ids := p.FreelistPageIds()
		pgidSz := int(unsafe.Sizeof(common.Pgid(0)))
		endOffset := hdrSize + int(p.Count())*pgidSz
		fmt.Printf("  │\n")
		fmt.Printf("  ├─ Free Page IDs [0x%04x — 0x%04x] (%d × %d bytes)\n",
			hdrSize, endOffset-1, p.Count(), pgidSz)
		for i, id := range ids {
			fmt.Printf("  │   [%d] pgid=%d\n", i, id)
		}
		fmt.Printf("  │\n")
		fmt.Printf("  └─ Unused [0x%04x — 0x%04x] (%d bytes)\n\n", endOffset, pageSize-1, pageSize-endOffset)
		hexDump(pageData[:endOffset], 4)
	} else {
		fmt.Printf("  │\n")
		fmt.Printf("  └─ Unused [0x%04x — 0x%04x] (%d bytes — no free pages)\n\n", hdrSize, pageSize-1, pageSize-hdrSize)
		hexDump(pageData[:hdrSize], 4)
	}
	fmt.Println()
}

func dumpLeafPage(pageData []byte, pageNum, pageSize int) {
	p := (*common.Page)(unsafe.Pointer(&pageData[0]))
	hdrSize := int(common.PageHeaderSize)
	elemSize := int(common.LeafPageElementSize)

	fmt.Printf("PAGE %d: LEAF  (file offset 0x%04x — 0x%04x)\n\n", pageNum, pageNum*pageSize, (pageNum+1)*pageSize-1)
	fmt.Printf("  ┌─ Page Header [0x%04x — 0x%04x] (%d bytes)\n", 0, hdrSize-1, hdrSize)
	fmt.Printf("  │   id:       %d\n", p.Id())
	fmt.Printf("  │   flags:    0x%04x (LeafPageFlag)\n", p.Flags())
	fmt.Printf("  │   count:    %d\n", p.Count())
	fmt.Printf("  │   overflow: %d\n", p.Overflow())

	if p.Count() == 0 {
		fmt.Printf("  │\n")
		fmt.Printf("  └─ Unused [0x%04x — 0x%04x] (%d bytes — empty leaf)\n\n", hdrSize, pageSize-1, pageSize-hdrSize)
		hexDump(pageData[:hdrSize], 4)
		fmt.Println()
		return
	}

	elemArrayEnd := hdrSize + elemSize*int(p.Count())
	fmt.Printf("  │\n")
	fmt.Printf("  ├─ Element Headers [0x%04x — 0x%04x] (%d × %d bytes)\n",
		hdrSize, elemArrayEnd-1, p.Count(), elemSize)

	for i := uint16(0); i < p.Count(); i++ {
		elem := p.LeafPageElement(i)
		elemOffset := hdrSize + elemSize*int(i)

		flagStr := "0x00 (kv)"
		if elem.IsBucketEntry() {
			flagStr = "0x01 (BucketLeafFlag)"
		}

		keyAbsPos := elemOffset + int(elem.Pos())
		valAbsPos := keyAbsPos + int(elem.Ksize())

		fmt.Printf("  │   [%d] at 0x%04x:  flags=%s  pos=%d  ksize=%d  vsize=%d\n",
			i, elemOffset, flagStr, elem.Pos(), elem.Ksize(), elem.Vsize())
		fmt.Printf("  │       → key at 0x%04x: %q\n", keyAbsPos, elem.Key())

		if elem.IsBucketEntry() {
			val := elem.Value()
			if len(val) >= common.BucketHeaderSize {
				bucket := (*common.InBucket)(unsafe.Pointer(&val[0]))
				fmt.Printf("  │       → val at 0x%04x: InBucket{pgid=%d, seq=%d}", valAbsPos, bucket.RootPage(), bucket.InSequence())
				if len(val) > common.BucketHeaderSize {
					inlinePage := (*common.Page)(unsafe.Pointer(&val[common.BucketHeaderSize]))
					fmt.Printf(" + inline page (count=%d)", inlinePage.Count())
				}
				fmt.Println()
			}
		} else {
			val := elem.Value()
			if len(val) > 60 {
				fmt.Printf("  │       → val at 0x%04x: %q... (%d bytes)\n", valAbsPos, val[:60], len(val))
			} else {
				fmt.Printf("  │       → val at 0x%04x: %q\n", valAbsPos, val)
			}
		}
	}

	lastElem := p.LeafPageElement(p.Count() - 1)
	lastOff := hdrSize + elemSize*int(p.Count()-1)
	dataEnd := lastOff + int(lastElem.Pos()) + int(lastElem.Ksize()) + int(lastElem.Vsize())

	fmt.Printf("  │\n")
	fmt.Printf("  ├─ Key/Value Data [0x%04x — 0x%04x] (%d bytes)\n",
		elemArrayEnd, dataEnd-1, dataEnd-elemArrayEnd)
	fmt.Printf("  │\n")
	fmt.Printf("  └─ Unused [0x%04x — 0x%04x] (%d bytes)\n\n", dataEnd, pageSize-1, pageSize-dataEnd)

	// Visual layout
	fmt.Println("  Page layout:")
	fmt.Println("  ┌──────────────────────────────────────────────┐")
	fmt.Println("  │ Page Header  (16 bytes)                      │")
	fmt.Println("  ├──────────────────────────────────────────────┤")
	fmt.Printf("  │ leafElement[0..%d] (%d×16 bytes)              │\n", p.Count()-1, p.Count())
	fmt.Println("  ├──────────────────────────────────────────────┤")
	fmt.Println("  │ key0|val0|key1|val1|... (packed sequentially) │")
	fmt.Println("  ├──────────────────────────────────────────────┤")
	fmt.Println("  │ unused (zeros)                                │")
	fmt.Println("  └──────────────────────────────────────────────┘")
	fmt.Println()

	dumpEnd := dataEnd + 16
	if dumpEnd > pageSize {
		dumpEnd = pageSize
	}
	hexDump(pageData[:dumpEnd], 4)
	fmt.Println()
}

func dumpBranchPage(pageData []byte, pageNum, pageSize int) {
	p := (*common.Page)(unsafe.Pointer(&pageData[0]))
	hdrSize := int(common.PageHeaderSize)
	elemSize := int(common.BranchPageElementSize)

	fmt.Printf("PAGE %d: BRANCH  (file offset 0x%04x — 0x%04x)\n\n", pageNum, pageNum*pageSize, (pageNum+1)*pageSize-1)
	fmt.Printf("  ┌─ Page Header [0x%04x — 0x%04x] (%d bytes)\n", 0, hdrSize-1, hdrSize)
	fmt.Printf("  │   id:       %d\n", p.Id())
	fmt.Printf("  │   flags:    0x%04x (BranchPageFlag)\n", p.Flags())
	fmt.Printf("  │   count:    %d\n", p.Count())
	fmt.Printf("  │   overflow: %d\n", p.Overflow())

	if p.Count() == 0 {
		fmt.Printf("  │\n")
		fmt.Printf("  └─ Empty\n\n")
		return
	}

	elemArrayEnd := hdrSize + elemSize*int(p.Count())
	fmt.Printf("  │\n")
	fmt.Printf("  ├─ Element Headers [0x%04x — 0x%04x] (%d × %d bytes)\n",
		hdrSize, elemArrayEnd-1, p.Count(), elemSize)

	for i := uint16(0); i < p.Count(); i++ {
		elem := p.BranchPageElement(i)
		elemOffset := hdrSize + elemSize*int(i)
		keyAbsPos := elemOffset + int(elem.Pos())

		fmt.Printf("  │   [%d] at 0x%04x:  pos=%d  ksize=%d  pgid=%d (child)\n",
			i, elemOffset, elem.Pos(), elem.Ksize(), elem.Pgid())
		fmt.Printf("  │       → key at 0x%04x: %q\n", keyAbsPos, elem.Key())
	}
	fmt.Println()
}

func hexDump(data []byte, indent int) {
	prefix := strings.Repeat(" ", indent)
	for i := 0; i < len(data); i += 16 {
		end := i + 16
		if end > len(data) {
			end = len(data)
		}

		hexPart := ""
		for j := i; j < i+16; j++ {
			if j < end {
				hexPart += fmt.Sprintf("%02x ", data[j])
			} else {
				hexPart += "   "
			}
			if j == i+7 {
				hexPart += " "
			}
		}

		asciiPart := ""
		for j := i; j < end; j++ {
			if data[j] >= 0x20 && data[j] < 0x7f {
				asciiPart += string(data[j])
			} else {
				asciiPart += "."
			}
		}

		fmt.Printf("%s0x%04x: %s |%s|\n", prefix, i, hexPart, asciiPart)
	}
}

func allZeros(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}
