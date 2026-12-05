package store_treedb

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/zzet/gortex/internal/graph"
)

type receiptAccumulator struct {
	complete           bool
	incompleteReason   string
	resolutionRelevant bool
	changedFiles       map[string]struct{}
	unresolvedFiles    map[string]struct{}
	definitionFiles    map[string]struct{}
	targetNames        map[string]struct{}
	evictedNames       map[string]struct{}
	targetIDs          map[string]struct{}
	importCandidates   map[string]struct{}
}

func newReceiptAccumulator() *receiptAccumulator {
	return &receiptAccumulator{
		complete:         true,
		changedFiles:     make(map[string]struct{}),
		unresolvedFiles:  make(map[string]struct{}),
		definitionFiles:  make(map[string]struct{}),
		targetNames:      make(map[string]struct{}),
		evictedNames:     make(map[string]struct{}),
		targetIDs:        make(map[string]struct{}),
		importCandidates: make(map[string]struct{}),
	}
}

func (a *receiptAccumulator) noteIncomplete(reason string) {
	a.complete = false
	if a.incompleteReason == "" {
		a.incompleteReason = reason
	}
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		if k != "" {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func (a *receiptAccumulator) snapshot() graph.MutationReceipt {
	return graph.MutationReceipt{
		Complete:           a.complete,
		IncompleteReason:   a.incompleteReason,
		ResolutionRelevant: a.resolutionRelevant,
		ChangedFiles:       sortedKeys(a.changedFiles),
		UnresolvedFiles:    sortedKeys(a.unresolvedFiles),
		DefinitionFiles:    sortedKeys(a.definitionFiles),
		TargetNames:        sortedKeys(a.targetNames),
		EvictedNames:       sortedKeys(a.evictedNames),
		TargetIDs:          sortedKeys(a.targetIDs),
		ImportCandidates:   sortedKeys(a.importCandidates),
	}
}

type receiptState struct {
	activeCount atomic.Uint64
	mu          sync.Mutex
	next        graph.MutationReceiptToken
	active      map[graph.MutationReceiptToken]*receiptAccumulator
}

func (r *receiptState) begin() graph.MutationReceiptToken {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	if r.next == 0 {
		r.next++
	}
	if r.active == nil {
		r.active = make(map[graph.MutationReceiptToken]*receiptAccumulator)
	}
	tok := r.next
	r.active[tok] = newReceiptAccumulator()
	r.activeCount.Store(uint64(len(r.active)))
	return tok
}

func (r *receiptState) end(token graph.MutationReceiptToken) graph.MutationReceipt {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.active[token]
	if !ok {
		return graph.MutationReceipt{
			Complete:         false,
			IncompleteReason: "unknown_or_closed_mutation_receipt_token",
		}
	}
	delete(r.active, token)
	r.activeCount.Store(uint64(len(r.active)))
	return acc.snapshot()
}

func (r *receiptState) recordAddedNode(n *graph.Node) {
	if n == nil || r.activeCount.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, acc := range r.active {
		if n.ID != "" {
			acc.targetIDs[n.ID] = struct{}{}
		}
		if n.Name != "" {
			acc.targetNames[n.Name] = struct{}{}
		}
		if n.QualName != "" {
			acc.targetNames[n.QualName] = struct{}{}
		}
		if n.Kind != graph.KindFile {
			acc.resolutionRelevant = true
			if n.FilePath != "" {
				acc.definitionFiles[n.FilePath] = struct{}{}
			} else {
				acc.noteIncomplete("node_write_without_exact_file")
			}
		}
	}
}

func (r *receiptState) recordAddedEdge(e *graph.Edge) {
	if e == nil || r.activeCount.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, acc := range r.active {
		if e.To != "" {
			acc.targetIDs[e.To] = struct{}{}
		}
		if name := graph.UnresolvedName(e.To); name != "" {
			acc.targetNames[name] = struct{}{}
		}
		if e.Kind == graph.EdgeImports {
			if name := graph.UnresolvedName(e.To); name != "" {
				acc.importCandidates[name] = struct{}{}
			} else if e.To != "" {
				acc.importCandidates[e.To] = struct{}{}
			}
			if e.Alias != "" {
				acc.importCandidates[e.Alias] = struct{}{}
			}
		}
		if e.FilePath != "" {
			acc.changedFiles[e.FilePath] = struct{}{}
		}
		if !graph.IsUnresolvedTarget(e.To) {
			continue
		}
		acc.resolutionRelevant = true
		if graph.HasRestubProvenance(e) {
			continue
		}
		if e.FilePath != "" {
			acc.unresolvedFiles[e.FilePath] = struct{}{}
		} else {
			acc.noteIncomplete("edge_write_without_exact_file")
		}
	}
}

func (r *receiptState) recordEvictedNodes(nodes []*graph.Node) {
	if len(nodes) == 0 || r.activeCount.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, acc := range r.active {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			if n.ID != "" {
				acc.targetIDs[n.ID] = struct{}{}
			}
			if n.Name != "" {
				acc.evictedNames[n.Name] = struct{}{}
				acc.targetNames[n.Name] = struct{}{}
			}
			if n.FilePath != "" {
				acc.definitionFiles[n.FilePath] = struct{}{}
			}
			if n.Kind != graph.KindFile {
				acc.resolutionRelevant = true
			}
		}
	}
}

func (r *receiptState) markIncomplete(reason string) {
	if r.activeCount.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, acc := range r.active {
		acc.noteIncomplete(reason)
	}
}
