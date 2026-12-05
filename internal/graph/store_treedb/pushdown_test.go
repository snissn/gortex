package store_treedb

import (
	"context"
	"errors"
	"testing"

	"github.com/zzet/gortex/internal/graph"
)

func TestStorePushdowns_BulkAndLightScanners(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	st.BeginBulkLoad()
	n1 := &graph.Node{ID: "n1", Kind: graph.KindFunction, Name: "Foo", FilePath: "a.go", Meta: map[string]any{"doc": "hello"}}
	n2 := &graph.Node{ID: "n2", Kind: graph.KindFunction, Name: "Bar", FilePath: "b.go", Meta: map[string]any{"doc": "world"}}
	e1 := &graph.Edge{From: "n1", To: "n2", Kind: graph.EdgeCalls, FilePath: "a.go", Line: 10, Meta: map[string]any{"via": "direct"}}
	e2 := &graph.Edge{From: "n1", To: "unresolved::baz", Kind: graph.EdgeReferences, FilePath: "a.go", Line: 20, Meta: map[string]any{"via": "ref"}}
	st.AddBatch([]*graph.Node{n1, n2}, []*graph.Edge{e1, e2})
	if err := st.FlushBulk(); err != nil {
		t.Fatalf("FlushBulk: %v", err)
	}

	lightNodes := st.AllNodesLight()
	if len(lightNodes) != 2 {
		t.Fatalf("AllNodesLight got %d, want 2", len(lightNodes))
	}
	for _, n := range lightNodes {
		if n.Meta != nil {
			t.Fatalf("AllNodesLight node %s had non-nil Meta", n.ID)
		}
	}

	allLightEdges := st.AllEdgesLight()
	if len(allLightEdges) != 2 {
		t.Fatalf("AllEdgesLight() got %d, want 2", len(allLightEdges))
	}
	for _, e := range allLightEdges {
		if e.Meta != nil {
			t.Fatalf("AllEdgesLight edge %v had non-nil Meta", e)
		}
	}
	callLightEdges := st.AllEdgesLight(graph.EdgeCalls)
	if len(callLightEdges) != 1 || callLightEdges[0].Kind != graph.EdgeCalls {
		t.Fatalf("AllEdgesLight(EdgeCalls) got %d, want 1", len(callLightEdges))
	}
}

func TestStorePushdowns_UnresolvedEdgePager(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	scan, err := st.BeginUnresolvedEdgeScan(ctx)
	if err != nil {
		t.Fatalf("BeginUnresolvedEdgeScan empty: %v", err)
	}
	if scan.HighWaterID != 0 {
		t.Fatalf("empty HighWaterID=%d, want 0", scan.HighWaterID)
	}

	st.AddBatch(nil, []*graph.Edge{
		{From: "f1", To: "unresolved::a", Kind: graph.EdgeCalls, FilePath: "a.go", Line: 1, Meta: map[string]any{"tag": "alpha"}},
		{From: "f2", To: "unresolved::b", Kind: graph.EdgeReferences, FilePath: "b.go", Line: 2, Meta: map[string]any{"tag": "beta"}},
		{From: "f3", To: "unresolved::c", Kind: graph.EdgeCalls, FilePath: "c.go", Line: 3, Meta: map[string]any{"tag": "alpha"}},
		{From: "f4", To: "resolved_target", Kind: graph.EdgeCalls, FilePath: "d.go", Line: 4},
	})

	scan, err = st.BeginUnresolvedEdgeScan(ctx)
	if err != nil || scan.HighWaterID == 0 {
		t.Fatalf("BeginUnresolvedEdgeScan: scan=%+v err=%v", scan, err)
	}

	var got []*graph.Edge
	var afterID int64
	for {
		page, err := st.ReadUnresolvedEdgePage(ctx, scan, afterID, 1, 0)
		if err != nil {
			t.Fatalf("ReadUnresolvedEdgePage: %v", err)
		}
		got = append(got, page.Edges...)
		afterID = page.NextID
		if page.Exhausted {
			break
		}
	}
	if len(got) != 3 {
		t.Fatalf("paged unresolved count=%d, want 3", len(got))
	}

	// Filter by Kind and MetaContains.
	scan.Kinds = []graph.EdgeKind{graph.EdgeCalls}
	scan.MetaContains = "alpha"
	page, err := st.ReadUnresolvedEdgePage(ctx, scan, 0, 10, 0)
	if err != nil {
		t.Fatalf("filtered ReadUnresolvedEdgePage: %v", err)
	}
	if len(page.Edges) != 2 {
		t.Fatalf("filtered count=%d, want 2", len(page.Edges))
	}
}

func TestStorePushdowns_FrontierExpander(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	st.AddBatch([]*graph.Node{
		{ID: "a", Kind: graph.KindFunction, Name: "A", FilePath: "a.go"},
		{ID: "b", Kind: graph.KindFunction, Name: "B", FilePath: "b.go"},
		{ID: "c", Kind: graph.KindFunction, Name: "C", FilePath: "c.go"},
	}, []*graph.Edge{
		{From: "a", To: "b", Kind: graph.EdgeCalls, FilePath: "a.go", Line: 1},
		{From: "a", To: "c", Kind: graph.EdgeImports, FilePath: "a.go", Line: 2},
		{From: "c", To: "b", Kind: graph.EdgeCalls, FilePath: "c.go", Line: 3},
	})

	fwd := st.ExpandFrontier([]string{"a"}, true, []graph.EdgeKind{graph.EdgeCalls}, 10)
	if len(fwd) != 1 || fwd[0].Neighbor.ID != "b" {
		t.Fatalf("forward ExpandFrontier got %+v, want [b]", fwd)
	}

	rev := st.ExpandFrontier([]string{"b"}, false, []graph.EdgeKind{graph.EdgeCalls}, 10)
	if len(rev) != 2 {
		t.Fatalf("reverse ExpandFrontier got %d hops, want 2", len(rev))
	}

	revLim := st.ExpandFrontier([]string{"b"}, false, []graph.EdgeKind{graph.EdgeCalls}, 1)
	if len(revLim) != 1 {
		t.Fatalf("reverse ExpandFrontier limit=1 got %d hops, want 1", len(revLim))
	}
}

func TestStorePushdowns_FileMtimesAndBatchEvict(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	if got := st.LoadFileMtimes("r1"); got != nil {
		t.Fatalf("expected nil mtimes on empty repo, got %v", got)
	}
	if err := st.BulkSetFileMtimes("r1", map[string]int64{"a.go": 100, "b.go": 200}); err != nil {
		t.Fatalf("BulkSetFileMtimes: %v", err)
	}
	got := st.LoadFileMtimes("r1")
	if len(got) != 2 || got["a.go"] != 100 || got["b.go"] != 200 {
		t.Fatalf("LoadFileMtimes=%v", got)
	}
	// Empty ReplaceFileMtimes must be a no-op per contract.
	if err := st.ReplaceFileMtimes("r1", nil); err != nil {
		t.Fatalf("ReplaceFileMtimes empty: %v", err)
	}
	if len(st.LoadFileMtimes("r1")) != 2 {
		t.Fatalf("ReplaceFileMtimes(nil) wiped mtimes")
	}
	if err := st.ReplaceFileMtimes("r1", map[string]int64{"b.go": 250, "c.go": 300}); err != nil {
		t.Fatalf("ReplaceFileMtimes: %v", err)
	}
	got = st.LoadFileMtimes("r1")
	if len(got) != 2 || got["b.go"] != 250 || got["c.go"] != 300 {
		t.Fatalf("after ReplaceFileMtimes=%v", got)
	}
	if err := st.DeleteFileMtimes("r1", []string{"b.go"}); err != nil {
		t.Fatalf("DeleteFileMtimes: %v", err)
	}
	got = st.LoadFileMtimes("r1")
	if len(got) != 1 || got["c.go"] != 300 {
		t.Fatalf("after DeleteFileMtimes=%v", got)
	}

	// FileBatchEvicter
	st.AddBatch([]*graph.Node{
		{ID: "n1", Kind: graph.KindFunction, Name: "N1", FilePath: "f1.go"},
		{ID: "n2", Kind: graph.KindFunction, Name: "N2", FilePath: "f2.go"},
		{ID: "n3", Kind: graph.KindFunction, Name: "N3", FilePath: "f3.go"},
	}, []*graph.Edge{
		{From: "n1", To: "n2", Kind: graph.EdgeCalls, FilePath: "f1.go", Line: 1},
		{From: "n2", To: "n3", Kind: graph.EdgeCalls, FilePath: "f2.go", Line: 2},
	})
	nr, er := st.EvictFiles([]string{"f1.go", "f2.go"})
	if nr != 2 || er != 2 {
		t.Fatalf("EvictFiles got (%d,%d), want (2,2)", nr, er)
	}
	if st.NodeCount() != 1 || st.EdgeCount() != 0 {
		t.Fatalf("remaining counts=(%d,%d), want (1,0)", st.NodeCount(), st.EdgeCount())
	}
}

func TestStorePushdowns_SymbolFTS(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	st.AddBatch([]*graph.Node{
		{ID: "r1::auth", Kind: graph.KindFunction, Name: "ValidateToken", FilePath: "auth.go"},
		{ID: "r1::http", Kind: graph.KindFunction, Name: "HandleRequest", FilePath: "http.go"},
		{ID: "r2::cfg", Kind: graph.KindFunction, Name: "ParseConfig", FilePath: "cfg.go"},
	}, []*graph.Edge{
		{From: "r1::http", To: "r1::auth", Kind: graph.EdgeCalls, FilePath: "http.go", Line: 12},
	})

	if err := st.BulkUpsertSymbolFTS("r1", []graph.SymbolFTSItem{
		{NodeID: "r1::auth", Tokens: "validate token auth jwt"},
		{NodeID: "r1::http", Tokens: "handle http request middleware"},
	}); err != nil {
		t.Fatalf("BulkUpsertSymbolFTS: %v", err)
	}
	if err := st.UpsertSymbolFTS("r2::cfg", "parse config loader"); err != nil {
		t.Fatalf("UpsertSymbolFTS: %v", err)
	}

	cnt, err := st.SymbolFTSCount()
	if err != nil || cnt != 3 {
		t.Fatalf("SymbolFTSCount=(%d, %v), want 3", cnt, err)
	}

	hits, err := st.SearchSymbols("ValidateToken", 10)
	if err != nil || len(hits) == 0 || hits[0].NodeID != "r1::auth" {
		t.Fatalf("SearchSymbols(ValidateToken) got %+v, err=%v", hits, err)
	}

	bundles, err := st.SearchSymbolBundles("ValidateToken", 10)
	if err != nil || len(bundles) == 0 || bundles[0].Node.ID != "r1::auth" || len(bundles[0].InEdges) != 1 {
		t.Fatalf("SearchSymbolBundles got %+v, err=%v", bundles, err)
	}

	// ReplaceSymbolFTS must roll back if produce returns an error.
	sentinel := errors.New("abort")
	if err := st.ReplaceSymbolFTS("r1", func(emit func([]graph.SymbolFTSItem) error) error {
		_ = emit([]graph.SymbolFTSItem{{NodeID: "r1::new", Tokens: "brand new"}})
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("ReplaceSymbolFTS error=%v, want sentinel", err)
	}
	hits, _ = st.SearchSymbols("ValidateToken", 10)
	if len(hits) == 0 || hits[0].NodeID != "r1::auth" {
		t.Fatalf("ReplaceSymbolFTS rollback failed: %+v", hits)
	}

	if err := st.BatchDeleteSymbolFTS([]string{"r1::http"}); err != nil {
		t.Fatalf("BatchDeleteSymbolFTS: %v", err)
	}
	cnt, _ = st.SymbolFTSCount()
	if cnt != 2 {
		t.Fatalf("after BatchDeleteSymbolFTS count=%d, want 2", cnt)
	}
}
