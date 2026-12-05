package store_treedb_test

import (
	"path/filepath"
	"testing"

	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/graph/store_treedb"
	"github.com/zzet/gortex/internal/graph/storetest"
)

func TestTreeDBStoreConformance(t *testing.T) {
	storetest.RunConformance(t, func(t *testing.T) graph.Store {
		dir := filepath.Join(t.TempDir(), "treedb")
		s, err := store_treedb.Open(dir)
		if err != nil {
			t.Fatalf("store_treedb.Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}, storetest.Semantics{
		Reads:                 storetest.ReadsDetached,
		EvictsEmptyRepoPrefix: true,
		AdjacencyLineOrdered:  true,
	})
}
