package store_treedb_test

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/graph/store_sqlite"
	"github.com/zzet/gortex/internal/graph/store_treedb"
)

type backendFactory struct {
	name string
	open func(tb testing.TB, dir string) (graph.Store, func() error)
}

func bothBackends() []backendFactory {
	return []backendFactory{
		{
			name: "sqlite",
			open: func(tb testing.TB, dir string) (graph.Store, func() error) {
				tb.Helper()
				s, err := store_sqlite.Open(filepath.Join(dir, "bench.sqlite"))
				if err != nil {
					tb.Fatalf("store_sqlite.Open: %v", err)
				}
				return s, s.Close
			},
		},
		{
			name: "treedb",
			open: func(tb testing.TB, dir string) (graph.Store, func() error) {
				tb.Helper()
				s, err := store_treedb.Open(filepath.Join(dir, "bench.treedb"))
				if err != nil {
					tb.Fatalf("store_treedb.Open: %v", err)
				}
				return s, s.Close
			},
		},
	}
}

func buildSyntheticGraph(numNodes, edgesPerNode int) ([]*graph.Node, []*graph.Edge) {
	nodes := make([]*graph.Node, numNodes)
	for i := 0; i < numNodes; i++ {
		file := fmt.Sprintf("repo/pkg%02d/file%03d.go", i%20, i/10)
		name := fmt.Sprintf("Sym%04d", i%500)
		id := fmt.Sprintf("%s::%s_%d", file, name, i)
		nodes[i] = &graph.Node{
			ID:         id,
			Kind:       graph.KindFunction,
			Name:       name,
			QualName:   fmt.Sprintf("pkg%02d.%s_%d", i%20, name, i),
			FilePath:   file,
			StartLine:  (i%100)*5 + 1,
			EndLine:    (i%100)*5 + 4,
			Language:   "go",
			RepoPrefix: "repo",
		}
	}
	edges := make([]*graph.Edge, 0, numNodes*edgesPerNode)
	for i := 0; i < numNodes; i++ {
		for j := 0; j < edgesPerNode; j++ {
			var to string
			if j == edgesPerNode-1 && i%4 == 0 {
				to = fmt.Sprintf("unresolved::Sym%04d", (i+j*13)%500)
			} else {
				to = nodes[(i+j*7+1)%numNodes].ID
			}
			edges = append(edges, &graph.Edge{
				From:       nodes[i].ID,
				To:         to,
				Kind:       graph.EdgeCalls,
				FilePath:   nodes[i].FilePath,
				Line:       nodes[i].StartLine + j,
				Confidence: 0.9,
				Origin:     "ast",
			})
		}
	}
	return nodes, edges
}

func dirSizeBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func BenchmarkStore_BulkIngest(b *testing.B) {
	const numNodes, edgesPerNode = 5000, 4 // 5k nodes, 20k edges
	nodes, edges := buildSyntheticGraph(numNodes, edgesPerNode)

	for _, bf := range bothBackends() {
		b.Run(bf.name, func(b *testing.B) {
			var lastBytes int64
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				dir := b.TempDir()
				s, closeFn := bf.open(b, dir)
				b.StartTimer()

				s.AddBatch(nodes, edges)

				b.StopTimer()
				if cp, ok := s.(interface{ Checkpoint() error }); ok {
					_ = cp.Checkpoint()
				}
				lastBytes = dirSizeBytes(dir)
				_ = closeFn()
			}
			b.ReportMetric(float64(lastBytes)/(1024*1024), "MB_disk")
		})
	}
}

func BenchmarkStore_PointLookups(b *testing.B) {
	const numNodes, edgesPerNode = 10000, 4 // 10k nodes, 40k edges
	nodes, edges := buildSyntheticGraph(numNodes, edgesPerNode)

	sampleIDs := make([]string, 64)
	sampleNames := make([]string, 32)
	for i := range sampleIDs {
		sampleIDs[i] = nodes[(i*137)%numNodes].ID
	}
	for i := range sampleNames {
		sampleNames[i] = fmt.Sprintf("Sym%04d", (i*17)%500)
	}

	for _, bf := range bothBackends() {
		dir := b.TempDir()
		s, closeFn := bf.open(b, dir)
		s.AddBatch(nodes, edges)

		b.Run(bf.name+"/GetNode_Single", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := s.GetNode(sampleIDs[i%len(sampleIDs)]); got == nil {
					b.Fatal("nil node")
				}
			}
		})
		b.Run(bf.name+"/GetNodesByIDs_64", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := s.GetNodesByIDs(sampleIDs); len(got) != len(sampleIDs) {
					b.Fatalf("got %d", len(got))
				}
			}
		})
		b.Run(bf.name+"/FindNodesByName_Single", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := s.FindNodesByName(sampleNames[i%len(sampleNames)]); len(got) == 0 {
					b.Fatal("empty")
				}
			}
		})
		b.Run(bf.name+"/FindNodesByNames_32", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := s.FindNodesByNames(sampleNames); len(got) == 0 {
					b.Fatal("empty")
				}
			}
		})
		_ = closeFn()
	}
}

func BenchmarkStore_AdjacencyAndTraversal(b *testing.B) {
	const numNodes, edgesPerNode = 10000, 4
	nodes, edges := buildSyntheticGraph(numNodes, edgesPerNode)

	for _, bf := range bothBackends() {
		dir := b.TempDir()
		s, closeFn := bf.open(b, dir)
		s.AddBatch(nodes, edges)

		b.Run(bf.name+"/GetOutEdges", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = s.GetOutEdges(nodes[(i*97)%numNodes].ID)
			}
		})
		b.Run(bf.name+"/GetInEdges", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = s.GetInEdges(nodes[(i*97)%numNodes].ID)
			}
		})
		b.Run(bf.name+"/BFS_3Hop", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				seed := nodes[(i*97)%numNodes].ID
				visited := map[string]struct{}{seed: {}}
				frontier := []string{seed}
				for depth := 0; depth < 3 && len(frontier) > 0; depth++ {
					var next []string
					for _, id := range frontier {
						for _, e := range s.GetOutEdges(id) {
							if _, seen := visited[e.To]; !seen {
								visited[e.To] = struct{}{}
								next = append(next, e.To)
							}
						}
					}
					frontier = next
				}
			}
		})
		b.Run(bf.name+"/EdgesWithUnresolvedTarget", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				count := 0
				for range s.EdgesWithUnresolvedTarget() {
					count++
				}
				if count == 0 {
					b.Fatal("expected unresolved edges")
				}
			}
		})
		_ = closeFn()
	}
}

// TestStore_ConcurrentReadersAndWriter measures concurrent read throughput and
// tail latency while a writer continuously mutates batches (where SQLite WAL
// and single-writer locks contend with readers).
func TestStore_ConcurrentReadersAndWriter(t *testing.T) {
	const (
		numNodes     = 5000
		edgesPerNode = 4
		numReaders   = 8
		duration     = 2 * time.Second
	)
	nodes, edges := buildSyntheticGraph(numNodes, edgesPerNode)

	for _, bf := range bothBackends() {
		t.Run(bf.name, func(t *testing.T) {
			dir := t.TempDir()
			s, closeFn := bf.open(t, dir)
			defer func() { _ = closeFn() }()
			s.AddBatch(nodes, edges)

			stop := make(chan struct{})
			var readOps atomic.Int64
			var writeBatches atomic.Int64
			var maxReadNs atomic.Int64
			var wg sync.WaitGroup

			// 1 continuous writer mutating small batches of 50 nodes + 100 edges.
			wg.Add(1)
			go func() {
				defer wg.Done()
				iter := 0
				for {
					select {
					case <-stop:
						return
					default:
						base := (iter * 50) % (numNodes - 50)
						wNodes := make([]*graph.Node, 50)
						wEdges := make([]*graph.Edge, 50)
						for j := 0; j < 50; j++ {
							n := *nodes[base+j]
							n.EndLine++
							wNodes[j] = &n
							wEdges[j] = &graph.Edge{
								From:       n.ID,
								To:         nodes[(base+j+3)%numNodes].ID,
								Kind:       graph.EdgeCalls,
								FilePath:   n.FilePath,
								Line:       n.StartLine + 10 + (iter % 5),
								Confidence: 0.9,
								Origin:     "writer",
							}
						}
						s.AddBatch(wNodes, wEdges)
						writeBatches.Add(1)
						iter++
					}
				}
			}()

			// 8 concurrent readers doing mixed GetNode + GetOutEdges + GetInEdges.
			for r := 0; r < numReaders; r++ {
				wg.Add(1)
				go func(rid int) {
					defer wg.Done()
					i := rid * 131
					for {
						select {
						case <-stop:
							return
						default:
							t0 := time.Now()
							id := nodes[i%numNodes].ID
							_ = s.GetNode(id)
							_ = s.GetOutEdges(id)
							_ = s.GetInEdges(id)
							dt := time.Since(t0).Nanoseconds()
							for {
								cur := maxReadNs.Load()
								if dt <= cur || maxReadNs.CompareAndSwap(cur, dt) {
									break
								}
							}
							readOps.Add(1)
							i++
						}
					}
				}(r)
			}

			time.Sleep(duration)
			close(stop)
			wg.Wait()

			if cp, ok := s.(interface{ Checkpoint() error }); ok {
				_ = cp.Checkpoint()
			}
			diskMB := float64(dirSizeBytes(dir)) / (1024 * 1024)
			t.Logf("[%s] duration=%s readers=%d read_ops=%d (%.0f ops/s) write_batches=%d (%.1f batches/s) max_read_lat=%.2fms disk=%.2fMB",
				bf.name, duration, numReaders,
				readOps.Load(), float64(readOps.Load())/duration.Seconds(),
				writeBatches.Load(), float64(writeBatches.Load())/duration.Seconds(),
				float64(maxReadNs.Load())/1e6, diskMB)
		})
	}
}
