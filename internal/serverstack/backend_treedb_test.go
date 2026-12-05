package serverstack

import (
	"path/filepath"
	"testing"

	"go.uber.org/zap"

	"github.com/zzet/gortex/internal/graph"
)

func TestOpenBackend_TreeDB(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.treedb")
	store, cleanup, err := OpenBackend("treedb", path, zap.NewNop(), true)
	if err != nil {
		t.Fatalf("OpenBackend(treedb): %v", err)
	}
	defer func() { _ = cleanup() }()

	store.AddNode(&graph.Node{ID: "a.go::Foo", Name: "Foo", FilePath: "a.go", Kind: graph.KindFunction})
	if got := store.GetNode("a.go::Foo"); got == nil || got.Name != "Foo" {
		t.Fatalf("GetNode after AddNode = %+v", got)
	}
}

func TestOpenBackend_EnvGortexStoreTreeDB(t *testing.T) {
	t.Setenv("GORTEX_STORE", "treedb")
	path := filepath.Join(t.TempDir(), "env.treedb")
	store, cleanup, err := OpenBackend("", path, zap.NewNop(), true)
	if err != nil {
		t.Fatalf("OpenBackend(env treedb): %v", err)
	}
	defer func() { _ = cleanup() }()

	store.AddNode(&graph.Node{ID: "b.go::Bar", Name: "Bar", FilePath: "b.go", Kind: graph.KindFunction})
	if got := store.GetNode("b.go::Bar"); got == nil || got.Name != "Bar" {
		t.Fatalf("GetNode after env AddNode = %+v", got)
	}
}
