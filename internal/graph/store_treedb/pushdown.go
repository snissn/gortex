package store_treedb

import (
	"bytes"
	"context"
	"encoding/binary"
	"iter"

	"github.com/zzet/gortex/internal/graph"
)

var (
	_ graph.BulkLoader          = (*Store)(nil)
	_ graph.UnresolvedEdgePager = (*Store)(nil)
	_ graph.FrontierExpander    = (*Store)(nil)
	_ graph.NodeLightScanner    = (*Store)(nil)
	_ graph.LightEdgeScanner    = (*Store)(nil)
	_ graph.FileMtimeReader     = (*Store)(nil)
	_ graph.FileMtimeWriter     = (*Store)(nil)
	_ graph.FileMtimeReplacer   = (*Store)(nil)
	_ graph.FileMtimeDeleter    = (*Store)(nil)
	_ graph.FileBatchEvicter         = (*Store)(nil)
	_ graph.NodesByKindsScanner      = (*Store)(nil)
	_ graph.EdgesByKindsScanner      = (*Store)(nil)
	_ graph.NodesInFilesByKindFinder = (*Store)(nil)
)

// --- BulkLoader --------------------------------------------------------------

// BeginBulkLoad opens a bulk-load window so the indexer can use its in-memory
// shadow-graph fast path and drain post-resolved batches into TreeDB.
func (s *Store) BeginBulkLoad() {
	s.writeMu.Lock()
	s.bulkDepth++
	s.writeMu.Unlock()
}

// FlushBulk closes the bulk-load window and checkpoints TreeDB so memtables
// are flushed to mmap-backed disk pages, keeping resident Go heap low.
func (s *Store) FlushBulk() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.bulkDepth > 0 {
		s.bulkDepth--
	}
	if s.bulkDepth > 0 || s.db == nil {
		return nil
	}
	return s.db.Checkpoint()
}

// --- UnresolvedEdgePager -----------------------------------------------------

// BeginUnresolvedEdgeScan establishes an O(1) high-water mark over the
// seq-keyed unresolved-edge index.
func (s *Store) BeginUnresolvedEdgeScan(ctx context.Context) (graph.UnresolvedEdgeScan, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return graph.UnresolvedEdgeScan{}, err
		}
	}
	it, err := s.db.ReverseIterator(prefEdgeUnres, prefixEnd(prefEdgeUnres))
	if err != nil {
		return graph.UnresolvedEdgeScan{}, err
	}
	defer it.Close()
	if !it.Valid() {
		return graph.UnresolvedEdgeScan{HighWaterID: 0, PendingBefore: 0}, nil
	}
	seq, ok := parseEdgeUnresSeq(it.Key())
	if !ok {
		return graph.UnresolvedEdgeScan{HighWaterID: 0, PendingBefore: 0}, nil
	}
	return graph.UnresolvedEdgeScan{
		HighWaterID:   int64(seq),
		PendingBefore: -1,
	}, nil
}

// ReadUnresolvedEdgePage returns one row- and byte-bounded keyset page of
// unresolved edges up to scan.HighWaterID.
func (s *Store) ReadUnresolvedEdgePage(ctx context.Context, scan graph.UnresolvedEdgeScan, afterID int64, maxRows, maxBytes int) (graph.UnresolvedEdgePage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return graph.UnresolvedEdgePage{}, err
		}
	}
	if maxRows <= 0 {
		maxRows = 2048
	}
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	page := graph.UnresolvedEdgePage{NextID: afterID}
	if scan.HighWaterID == 0 || afterID >= scan.HighWaterID {
		page.Exhausted = true
		return page, nil
	}

	lowerBound := afterID
	if floor := scan.LowWaterID - 1; floor > lowerBound {
		lowerBound = floor
	}
	startSeq := uint64(0)
	if lowerBound >= 0 {
		startSeq = uint64(lowerBound) + 1
	}
	endSeq := uint64(scan.HighWaterID) + 1

	var kindSet map[graph.EdgeKind]struct{}
	if len(scan.Kinds) > 0 {
		kindSet = make(map[graph.EdgeKind]struct{}, len(scan.Kinds))
		for _, k := range scan.Kinds {
			kindSet[k] = struct{}{}
		}
	}
	var metaNeedle []byte
	if scan.MetaContains != "" {
		metaNeedle = []byte(scan.MetaContains)
	}

	it, err := s.db.Iterator(edgeUnresKey(startSeq), edgeUnresKey(endSeq))
	if err != nil {
		return graph.UnresolvedEdgePage{}, err
	}
	defer it.Close()

	var totalBytes int
	lastSeq := afterID
	for ; it.Valid(); it.Next() {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return graph.UnresolvedEdgePage{}, err
			}
		}
		seq, ok := parseEdgeUnresSeq(it.Key())
		if !ok {
			continue
		}
		suf := it.Value()
		if len(suf) == 0 {
			lastSeq = int64(seq)
			continue
		}
		id, ok := parseEdgeIdentitySuffix(suf)
		if !ok {
			lastSeq = int64(seq)
			continue
		}
		if kindSet != nil {
			if _, ok := kindSet[id.Kind]; !ok {
				lastSeq = int64(seq)
				continue
			}
		}
		pKey := make([]byte, len(prefEdge)+len(suf))
		copy(pKey, prefEdge)
		copy(pKey[len(prefEdge):], suf)
		raw, gerr := s.db.Get(pKey)
		if gerr != nil || len(raw) == 0 {
			lastSeq = int64(seq)
			continue
		}
		if len(metaNeedle) > 0 && !bytes.Contains(raw, metaNeedle) {
			lastSeq = int64(seq)
			continue
		}
		e, _, derr := decodeEdgeRecordForID(id, raw, true)
		if derr != nil || e == nil {
			lastSeq = int64(seq)
			continue
		}
		rowBytes := len(pKey) + len(raw) + 128
		if len(page.Edges) > 0 && (len(page.Edges) >= maxRows || totalBytes+rowBytes > maxBytes) {
			page.NextID = lastSeq
			page.Exhausted = false
			return page, nil
		}
		page.Edges = append(page.Edges, e)
		totalBytes += rowBytes
		lastSeq = int64(seq)
	}
	page.NextID = scan.HighWaterID
	page.Exhausted = true
	return page, nil
}

// --- FrontierExpander --------------------------------------------------------

// ExpandFrontier returns adjacent edges of the requested kinds plus their
// neighbor nodes in a batched pass.
func (s *Store) ExpandFrontier(ids []string, forward bool, kinds []graph.EdgeKind, limit int) []graph.FrontierHop {
	if len(ids) == 0 || len(kinds) == 0 {
		return nil
	}
	var kset map[graph.EdgeKind]struct{}
	if forward {
		kset = make(map[graph.EdgeKind]struct{}, len(kinds))
		for _, k := range kinds {
			kset[k] = struct{}{}
		}
	}

	edgeCap := 64
	if limit > 0 && limit < edgeCap {
		edgeCap = limit
	}
	edges := make([]*graph.Edge, 0, edgeCap)
	nbSet := make(map[string]struct{}, edgeCap)
	nbIDs := make([]string, 0, edgeCap)

	addEdge := func(e *graph.Edge) {
		var nbID string
		if forward {
			nbID = e.To
		} else {
			nbID = e.From
		}
		if nbID == "" {
			return
		}
		edges = append(edges, e)
		if _, seen := nbSet[nbID]; !seen {
			nbSet[nbID] = struct{}{}
			nbIDs = append(nbIDs, nbID)
		}
	}

	if forward {
		for _, id := range ids {
			if id == "" {
				continue
			}
			pref := makePrefix(prefEdgeOut, id)
			it, err := s.db.Iterator(pref, prefixEnd(pref))
			if err != nil {
				continue
			}
			for ; it.Valid(); it.Next() {
				if e, _, err := decodeEdgeFromKeyVal(it.Key(), it.Value(), true); err == nil && e != nil {
					if _, ok := kset[e.Kind]; ok {
						addEdge(e)
					}
				}
			}
			_ = it.Close()
		}
	} else {
		// prefEdgeIn is keyed by (To, Kind, seq, ...), so we scan ONLY the
		// requested kinds and skip all other edge kinds on hub nodes.
		for _, id := range ids {
			if id == "" {
				continue
			}
			for _, k := range kinds {
				pref := makePrefix(prefEdgeIn, id, string(k))
				it, err := s.db.Iterator(pref, prefixEnd(pref))
				if err != nil {
					continue
				}
				for ; it.Valid(); it.Next() {
					if e, _, err := decodeEdgeFromKeyVal(it.Key(), it.Value(), true); err == nil && e != nil {
						addEdge(e)
					}
				}
				_ = it.Close()
			}
		}
	}

	if len(edges) == 0 {
		return nil
	}

	neighbors := s.GetNodesByIDs(nbIDs)
	out := make([]graph.FrontierHop, 0, len(edges))
	for _, e := range edges {
		var nbID string
		if forward {
			nbID = e.To
		} else {
			nbID = e.From
		}
		nb := neighbors[nbID]
		if nb == nil {
			continue
		}
		out = append(out, graph.FrontierHop{Edge: e, Neighbor: nb})
		if limit > 0 && len(out) >= limit {
			return out
		}
	}
	return out
}

// --- NodeLightScanner & LightEdgeScanner -------------------------------------

// AllNodesLight scans all nodes without decoding their JSON Meta maps.
func (s *Store) AllNodesLight() []*graph.Node {
	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err != nil {
		return nil
	}
	defer it.Close()
	out := make([]*graph.Node, 0, int(s.nodeCount.Load()))
	for ; it.Valid(); it.Next() {
		if n, err := decodeNodeLight(it.Value()); err == nil {
			out = append(out, n)
		}
	}
	return out
}

// AllEdgesLight scans edges of the requested kinds (or all edges when kinds is
// empty) without decoding their JSON Meta maps.
func (s *Store) AllEdgesLight(kinds ...graph.EdgeKind) []*graph.Edge {
	if len(kinds) == 0 {
		it, err := s.db.Iterator(prefEdge, prefixEnd(prefEdge))
		if err != nil {
			return nil
		}
		defer it.Close()
		out := make([]*graph.Edge, 0, int(s.edgeCount.Load()))
		for ; it.Valid(); it.Next() {
			if e, _, err := decodeEdgeFromKeyVal(it.Key(), it.Value(), false); err == nil {
				out = append(out, e)
			}
		}
		return out
	}

	seen := make(map[graph.EdgeKind]struct{}, len(kinds))
	var out []*graph.Edge
	const batchSize = 256
	suffixes := make([][]byte, 0, batchSize)
	for _, k := range kinds {
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		pref := makePrefix(prefEdgeKind, string(k))
		it, err := s.db.Iterator(pref, prefixEnd(pref))
		if err != nil {
			continue
		}
		for ; it.Valid(); it.Next() {
			key := it.Key()
			if len(key) <= len(pref) {
				continue
			}
			suf := make([]byte, len(key)-len(pref))
			copy(suf, key[len(pref):])
			suffixes = append(suffixes, suf)
			if len(suffixes) >= batchSize {
				out = append(out, s.loadEdgesByPrimarySuffixes(suffixes, false)...)
				suffixes = suffixes[:0]
			}
		}
		_ = it.Close()
	}
	if len(suffixes) > 0 {
		out = append(out, s.loadEdgesByPrimarySuffixes(suffixes, false)...)
	}
	return out
}

// --- FileMtime* --------------------------------------------------------------

// LoadFileMtimes implements graph.FileMtimeReader.
func (s *Store) LoadFileMtimes(repoPrefix string) map[string]int64 {
	pref := fileMtimeRepoPrefix(repoPrefix)
	it, err := s.db.Iterator(pref, prefixEnd(pref))
	if err != nil {
		return nil
	}
	defer it.Close()
	var out map[string]int64
	for ; it.Valid(); it.Next() {
		k := it.Key()
		v := it.Value()
		if len(k) <= len(pref) || len(v) < 8 {
			continue
		}
		if out == nil {
			out = make(map[string]int64)
		}
		path := unescapeSegment(k[len(pref):])
		out[path] = int64(binary.LittleEndian.Uint64(v[:8]))
	}
	return out
}

// BulkSetFileMtimes implements graph.FileMtimeWriter.
func (s *Store) BulkSetFileMtimes(repoPrefix string, mtimes map[string]int64) error {
	if len(mtimes) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	b := s.db.NewBatchWithSize(len(mtimes))
	defer b.Close()
	var buf [8]byte
	for path, mt := range mtimes {
		binary.LittleEndian.PutUint64(buf[:], uint64(mt))
		_ = b.Set(fileMtimeKey(repoPrefix, path), buf[:])
	}
	return b.Write()
}

// ReplaceFileMtimes implements graph.FileMtimeReplacer.
// Empty input is a no-op per contract.
func (s *Store) ReplaceFileMtimes(repoPrefix string, mtimes map[string]int64) error {
	if len(mtimes) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	pref := fileMtimeRepoPrefix(repoPrefix)
	var oldKeys [][]byte
	if it, err := s.db.Iterator(pref, prefixEnd(pref)); err == nil {
		for ; it.Valid(); it.Next() {
			oldKeys = append(oldKeys, it.KeyCopy(nil))
		}
		_ = it.Close()
	}
	b := s.db.NewBatchWithSize(len(oldKeys) + len(mtimes))
	defer b.Close()
	for _, k := range oldKeys {
		_ = b.Delete(k)
	}
	var buf [8]byte
	for path, mt := range mtimes {
		binary.LittleEndian.PutUint64(buf[:], uint64(mt))
		_ = b.Set(fileMtimeKey(repoPrefix, path), buf[:])
	}
	return b.Write()
}

// DeleteFileMtimes implements graph.FileMtimeDeleter.
func (s *Store) DeleteFileMtimes(repoPrefix string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	b := s.db.NewBatchWithSize(len(paths))
	defer b.Close()
	for _, path := range paths {
		_ = b.Delete(fileMtimeKey(repoPrefix, path))
	}
	return b.Write()
}

// --- FileBatchEvicter --------------------------------------------------------

// EvictFiles removes all nodes and edges anchored to any of filePaths in a
// single atomic TreeDB batch.
func (s *Store) EvictFiles(filePaths []string) (nodesRemoved, edgesRemoved int) {
	if len(filePaths) == 0 {
		return 0, 0
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	seenFiles := make(map[string]struct{}, len(filePaths))
	nodeIDSet := make(map[string]struct{})
	var nodeIDs []string
	var edgePKeys [][]byte

	for _, filePath := range filePaths {
		if _, dup := seenFiles[filePath]; dup {
			continue
		}
		seenFiles[filePath] = struct{}{}

		nPref := makePrefix(prefNodeFile, filePath)
		if it, err := s.db.Iterator(nPref, prefixEnd(nPref)); err == nil {
			for ; it.Valid(); it.Next() {
				k := it.Key()
				if len(k) > len(nPref) {
					id := unescapeSegment(k[len(nPref):])
					if _, seen := nodeIDSet[id]; !seen {
						nodeIDSet[id] = struct{}{}
						nodeIDs = append(nodeIDs, id)
					}
				}
			}
			_ = it.Close()
		}

		ePref := makePrefix(prefEdgeFile, filePath)
		if eit, err := s.db.Iterator(ePref, prefixEnd(ePref)); err == nil {
			for ; eit.Valid(); eit.Next() {
				k := eit.Key()
				if len(k) > len(ePref) {
					pk := make([]byte, len(prefEdge)+len(k)-len(ePref))
					copy(pk, prefEdge)
					copy(pk[len(prefEdge):], k[len(ePref):])
					edgePKeys = append(edgePKeys, pk)
				}
			}
			_ = eit.Close()
		}
	}

	var nodes []*graph.Node
	if len(nodeIDs) > 0 {
		keys := make([][]byte, len(nodeIDs))
		for i, id := range nodeIDs {
			keys[i] = nodeKey(id)
		}
		raws := s.getManyFast(keys)
		for _, raw := range raws {
			if len(raw) > 0 {
				if n, err := decodeNodeLight(raw); err == nil {
					nodes = append(nodes, n)
				}
			}
		}
	}

	edgesToDelete := make(map[edgeIdentity]uint64)
	if len(edgePKeys) > 0 {
		raws := s.getManyFast(edgePKeys)
		for i, raw := range raws {
			if len(raw) >= 8 {
				if id, ok := parseEdgeIdentitySuffix(edgePKeys[i][len(prefEdge):]); ok {
					if seq, ok := decodeEdgeSeq(raw); ok {
						edgesToDelete[id] = seq
					}
				}
			}
		}
	}

	for _, n := range nodes {
		outPref := makePrefix(prefEdgeOut, n.ID)
		if oit, err := s.db.Iterator(outPref, prefixEnd(outPref)); err == nil {
			for ; oit.Valid(); oit.Next() {
				if id, ok := parseEdgeOutKey(oit.Key()); ok {
					if seq, ok := decodeEdgeSeq(oit.Value()); ok {
						edgesToDelete[id] = seq
					}
				}
			}
			_ = oit.Close()
		}
		inPref := makePrefix(prefEdgeIn, n.ID)
		if iit, err := s.db.Iterator(inPref, prefixEnd(inPref)); err == nil {
			for ; iit.Valid(); iit.Next() {
				if id, seq, ok := parseEdgeInKey(iit.Key()); ok {
					edgesToDelete[id] = seq
				}
			}
			_ = iit.Close()
		}
	}

	if len(nodes) == 0 && len(edgesToDelete) == 0 {
		return 0, 0
	}

	b := s.db.NewBatchWithSize(len(nodes)*8 + len(edgesToDelete)*6)
	defer b.Close()

	for _, n := range nodes {
		_ = b.Delete(nodeKey(n.ID))
		s.deleteNodeIndexes(b, n)
	}
	for id, seq := range edgesToDelete {
		s.deleteEdgeEntries(b, id, seq)
	}
	_ = b.Write()

	if len(nodes) > 0 {
		s.nodeCount.Add(-int64(len(nodes)))
	}
	if len(edgesToDelete) > 0 {
		s.edgeCount.Add(-int64(len(edgesToDelete)))
		s.edgeIdentityRevisions.Add(int64(len(edgesToDelete)))
	}
	s.receipts.recordEvictedNodes(nodes)
	return len(nodes), len(edgesToDelete)
}

// --- NodesByKindsScanner, EdgesByKindsScanner, NodesInFilesByKindFinder ------

// NodesByKinds implements graph.NodesByKindsScanner.
func (s *Store) NodesByKinds(kinds []graph.NodeKind) []*graph.Node {
	if len(kinds) == 0 {
		return nil
	}
	seenKind := make(map[graph.NodeKind]struct{}, len(kinds))
	var ids []string
	for _, k := range kinds {
		if _, dup := seenKind[k]; dup {
			continue
		}
		seenKind[k] = struct{}{}
		pref := makePrefix(prefNodeKind, string(k))
		ids = append(ids, s.scanIndexNodeIDs(pref)...)
	}
	if len(ids) == 0 {
		return nil
	}
	return s.loadNodesByIDs(ids)
}

// EdgesByKinds implements graph.EdgesByKindsScanner.
func (s *Store) EdgesByKinds(kinds []graph.EdgeKind) iter.Seq[*graph.Edge] {
	return func(yield func(*graph.Edge) bool) {
		if len(kinds) == 0 {
			return
		}
		seenKind := make(map[graph.EdgeKind]struct{}, len(kinds))
		for _, k := range kinds {
			if _, dup := seenKind[k]; dup {
				continue
			}
			seenKind[k] = struct{}{}
			for e := range s.EdgesByKind(k) {
				if !yield(e) {
					return
				}
			}
		}
	}
}

// NodesInFilesByKind implements graph.NodesInFilesByKindFinder.
func (s *Store) NodesInFilesByKind(files []string, kinds []graph.NodeKind) []*graph.Node {
	if len(files) == 0 || len(kinds) == 0 {
		return nil
	}
	kset := make(map[graph.NodeKind]struct{}, len(kinds))
	for _, k := range kinds {
		kset[k] = struct{}{}
	}
	byFile := s.GetFileNodesByPaths(files)
	seenFile := make(map[string]struct{}, len(files))
	var out []*graph.Node
	for _, f := range files {
		if _, dup := seenFile[f]; dup {
			continue
		}
		seenFile[f] = struct{}{}
		for _, n := range byFile[f] {
			if n == nil {
				continue
			}
			if _, ok := kset[n.Kind]; ok {
				out = append(out, n)
			}
		}
	}
	return out
}
