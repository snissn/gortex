package store_treedb

import (
	"bytes"
	"fmt"
	"iter"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/zzet/gortex/internal/graph"
)

// Store implements graph.Store and graph.MutationReceiptStore on top of TreeDB.
//
// Concurrency model:
//   - Mutations serialize on writeMu so secondary index maintenance and
//     in-memory counters remain consistent.
//   - Reads are lock-free with respect to writeMu and execute directly against
//     TreeDB point lookups, batched GetMany, or point-in-time snapshots.
//     Iterators never hold writeMu, so reentrant reads inside yield callbacks
//     and concurrent readers during writes never deadlock or hit BUSY errors.
type Store struct {
	db      *treedb.DB
	dir     string
	writeMu sync.Mutex

	resolveMu             sync.Mutex
	edgeIdentityRevisions atomic.Int64
	edgeSeq               atomic.Uint64
	nodeCount             atomic.Int64
	edgeCount             atomic.Int64
	receipts              receiptState
}

var (
	_ graph.Store                = (*Store)(nil)
	_ graph.MutationReceiptStore = (*Store)(nil)
)

// Open opens or creates a TreeDB-backed graph.Store at dir.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("store_treedb: mkdir %q: %w", dir, err)
	}
	opts := treedb.Options{
		Dir:            dir,
		MemtableMode:   "btree",
		MemtableShards: 4,
	}
	return OpenWithOptions(opts)
}

// OpenWithOptions opens a TreeDB-backed graph.Store with custom TreeDB options.
func OpenWithOptions(opts treedb.Options) (*Store, error) {
	if opts.Dir != "" {
		if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
			return nil, fmt.Errorf("store_treedb: mkdir %q: %w", opts.Dir, err)
		}
	}
	db, err := treedb.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("store_treedb: open %q: %w", opts.Dir, err)
	}
	st := &Store{
		db:  db,
		dir: opts.Dir,
	}
	st.initCounters()
	return st, nil
}

func (s *Store) initCounters() {
	var nc int64
	if it, err := s.db.Iterator(prefNode, prefixEnd(prefNode)); err == nil {
		for ; it.Valid(); it.Next() {
			nc++
		}
		_ = it.Close()
	}
	s.nodeCount.Store(nc)

	var ec int64
	var maxSeq uint64
	if it, err := s.db.Iterator(prefEdge, prefixEnd(prefEdge)); err == nil {
		for ; it.Valid(); it.Next() {
			ec++
			if _, seq, err := decodeEdgeRecord(it.Value()); err == nil && seq > maxSeq {
				maxSeq = seq
			}
		}
		_ = it.Close()
	}
	s.edgeCount.Store(ec)
	if maxSeq > 0 {
		s.edgeSeq.Store(maxSeq)
	}
}

// Close flushes and closes the underlying TreeDB instance.
func (s *Store) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// Checkpoint forces a TreeDB checkpoint to flush cached memtables to disk.
func (s *Store) Checkpoint() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.db == nil {
		return nil
	}
	return s.db.Checkpoint()
}

// ResolveMutex returns the backend-owned mutex for serialising resolver passes.
func (s *Store) ResolveMutex() *sync.Mutex {
	return &s.resolveMu
}

// BeginMutationReceipt implements graph.MutationReceiptStore.
func (s *Store) BeginMutationReceipt() graph.MutationReceiptToken {
	return s.receipts.begin()
}

// EndMutationReceipt implements graph.MutationReceiptStore.
func (s *Store) EndMutationReceipt(token graph.MutationReceiptToken) graph.MutationReceipt {
	return s.receipts.end(token)
}

// --- Internal write helpers (caller holds writeMu) ---------------------------

func (s *Store) deleteNodeIndexes(b treedb.Batch, old *graph.Node) {
	_ = b.Delete(nodeNameKey(old.Name, old.ID))
	if old.QualName != "" {
		_ = b.Delete(nodeQualKey(old.QualName, old.ID))
	}
	_ = b.Delete(nodeFileKey(old.FilePath, old.ID))
	_ = b.Delete(nodeRepoKey(old.RepoPrefix, old.ID))
	_ = b.Delete(nodeLangKey(old.Language, old.ID))
	_ = b.Delete(nodeRepoLangKey(old.RepoPrefix, old.Language, old.ID))
	_ = b.Delete(nodeKindKey(old.Kind, old.ID))
}

func (s *Store) putNodeIndexes(b treedb.Batch, n *graph.Node) {
	_ = b.Set(nodeNameKey(n.Name, n.ID), nil)
	if n.QualName != "" {
		_ = b.Set(nodeQualKey(n.QualName, n.ID), nil)
	}
	_ = b.Set(nodeFileKey(n.FilePath, n.ID), nil)
	_ = b.Set(nodeRepoKey(n.RepoPrefix, n.ID), nil)
	_ = b.Set(nodeLangKey(n.Language, n.ID), nil)
	_ = b.Set(nodeRepoLangKey(n.RepoPrefix, n.Language, n.ID), nil)
	_ = b.Set(nodeKindKey(n.Kind, n.ID), nil)
}

func (s *Store) nextEdgeSeq() uint64 {
	return s.edgeSeq.Add(1)
}

func (s *Store) putEdgeEntries(b treedb.Batch, id edgeIdentity, seq uint64, rec []byte) {
	_ = b.Set(edgePrimaryKey(id), rec)
	_ = b.Set(edgeOutKey(id), rec)
	_ = b.Set(edgeInKey(id, seq), rec)
	_ = b.Set(edgeKindKey(id), rec)
	_ = b.Set(edgeFileKey(id), nil)
	if graph.IsUnresolvedTarget(id.To) && !graph.IsFnValuePlaceholder(id.To) {
		_ = b.Set(edgeUnresKey(id), rec)
	}
}

func (s *Store) deleteEdgeEntries(b treedb.Batch, id edgeIdentity, seq uint64) {
	_ = b.Delete(edgePrimaryKey(id))
	_ = b.Delete(edgeOutKey(id))
	_ = b.Delete(edgeInKey(id, seq))
	_ = b.Delete(edgeKindKey(id))
	_ = b.Delete(edgeFileKey(id))
	if graph.IsUnresolvedTarget(id.To) && !graph.IsFnValuePlaceholder(id.To) {
		_ = b.Delete(edgeUnresKey(id))
	}
}

// --- Writes ------------------------------------------------------------------

func (s *Store) AddNode(n *graph.Node) {
	if n == nil || n.ID == "" {
		return
	}
	s.AddBatch([]*graph.Node{n}, nil)
}

func (s *Store) AddEdge(e *graph.Edge) {
	if e == nil || e.From == "" || e.To == "" {
		return
	}
	s.AddBatch(nil, []*graph.Edge{e})
}

func (s *Store) AddBatch(nodes []*graph.Node, edges []*graph.Edge) {
	if len(nodes) == 0 && len(edges) == 0 {
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// Dedupe input nodes/edges keeping last occurrence per identity.
	nodeOrder := make([]string, 0, len(nodes))
	nodeByID := make(map[string]*graph.Node, len(nodes))
	for _, n := range nodes {
		if n == nil || n.ID == "" {
			continue
		}
		if _, seen := nodeByID[n.ID]; !seen {
			nodeOrder = append(nodeOrder, n.ID)
		}
		nodeByID[n.ID] = n
	}

	edgeOrder := make([]edgeIdentity, 0, len(edges))
	edgeByID := make(map[edgeIdentity]*graph.Edge, len(edges))
	for _, e := range edges {
		if e == nil || e.From == "" || e.To == "" {
			continue
		}
		id := identityOf(e)
		if _, seen := edgeByID[id]; !seen {
			edgeOrder = append(edgeOrder, id)
		}
		edgeByID[id] = e
	}

	// Pre-fetch existing records in batched GetMany calls so we only update
	// changed rows and keep secondary indexes exact.
	var existingNodeRaw [][]byte
	if len(nodeOrder) > 0 {
		keys := make([][]byte, len(nodeOrder))
		for i, id := range nodeOrder {
			keys[i] = nodeKey(id)
		}
		existingNodeRaw = s.getManyFast(keys)
	}

	var existingEdgeRaw [][]byte
	if len(edgeOrder) > 0 {
		keys := make([][]byte, len(edgeOrder))
		for i, id := range edgeOrder {
			keys[i] = edgePrimaryKey(id)
		}
		existingEdgeRaw = s.getManyFast(keys)
	}

	b := s.db.NewBatchWithSize(len(nodeOrder)*8 + len(edgeOrder)*6)
	defer b.Close()

	var addedNodes []*graph.Node
	var addedEdges []*graph.Edge
	var newNodes, newEdges int64
	wrote := false

	for i, id := range nodeOrder {
		n := nodeByID[id]
		enc := encodeNode(n)
		var oldRaw []byte
		if i < len(existingNodeRaw) {
			oldRaw = existingNodeRaw[i]
		}
		if len(oldRaw) > 0 {
			if bytes.Equal(oldRaw, enc) {
				continue
			}
			if oldNode, err := decodeNode(oldRaw); err == nil {
				s.deleteNodeIndexes(b, oldNode)
			}
		} else {
			newNodes++
		}
		_ = b.Set(nodeKey(id), enc)
		s.putNodeIndexes(b, n)
		addedNodes = append(addedNodes, n)
		wrote = true
	}

	for i, id := range edgeOrder {
		e := edgeByID[id]
		var oldRaw []byte
		if i < len(existingEdgeRaw) {
			oldRaw = existingEdgeRaw[i]
		}
		var seq uint64
		if len(oldRaw) >= 8 {
			if bytes.Equal(edgeRecordPayload(oldRaw), encodeEdge(e)) {
				continue
			}
			_, seq, _ = decodeEdgeRecord(oldRaw)
		} else {
			seq = s.nextEdgeSeq()
			newEdges++
		}
		rec := encodeEdgeRecord(e, seq)
		s.putEdgeEntries(b, id, seq, rec)
		addedEdges = append(addedEdges, e)
		wrote = true
	}

	if wrote {
		_ = b.Write()
		if newNodes != 0 {
			s.nodeCount.Add(newNodes)
		}
		if newEdges != 0 {
			s.edgeCount.Add(newEdges)
		}
		for _, n := range addedNodes {
			s.receipts.recordAddedNode(n)
		}
		for _, e := range addedEdges {
			s.receipts.recordAddedEdge(e)
		}
	}
}

func (s *Store) SetEdgeProvenance(e *graph.Edge, newOrigin string) bool {
	if e == nil {
		return false
	}
	return s.SetEdgeProvenanceBatch([]graph.EdgeProvenanceUpdate{{Edge: e, NewOrigin: newOrigin}}) > 0
}

func (s *Store) SetEdgeProvenanceBatch(batch []graph.EdgeProvenanceUpdate) int {
	if len(batch) == 0 {
		return 0
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	keys := make([][]byte, len(batch))
	ids := make([]edgeIdentity, len(batch))
	for i, u := range batch {
		if u.Edge != nil {
			ids[i] = identityOf(u.Edge)
			keys[i] = edgePrimaryKey(ids[i])
		}
	}
	existing := s.getManyFast(keys)

	b := s.db.NewBatchWithSize(len(batch) * 4)
	defer b.Close()

	changed := 0
	for i, u := range batch {
		if u.Edge == nil || i >= len(existing) || len(existing[i]) == 0 {
			continue
		}
		stored, seq, err := decodeEdgeRecord(existing[i])
		if err != nil {
			continue
		}
		if stored.Origin == u.NewOrigin {
			continue
		}
		stored.Origin = u.NewOrigin
		rec := encodeEdgeRecord(stored, seq)
		s.putEdgeEntries(b, ids[i], seq, rec)
		changed++
	}
	if changed > 0 {
		_ = b.Write()
		s.edgeIdentityRevisions.Add(int64(changed))
	}
	return changed
}

func (s *Store) ReindexEdge(e *graph.Edge, oldTo string) {
	if e == nil {
		return
	}
	s.ReindexEdges([]graph.EdgeReindex{{Edge: e, OldTo: oldTo}})
}

func (s *Store) ReindexEdges(batch []graph.EdgeReindex) {
	if len(batch) == 0 {
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	type parsedMove struct {
		oldID   edgeIdentity
		newID   edgeIdentity
		edge    *graph.Edge
		moving  bool
	}

	moves := make([]parsedMove, 0, len(batch))
	keySet := make(map[edgeIdentity]struct{}, len(batch)*2)
	movingSources := make(map[edgeIdentity]struct{}, len(batch))

	for _, m := range batch {
		if m.Edge == nil {
			continue
		}
		oldFrom := m.OldFrom
		if oldFrom == "" {
			oldFrom = m.Edge.From
		}
		oldTo := m.OldTo
		if oldTo == "" {
			oldTo = m.Edge.To
		}
		oldKind := m.OldKind
		if oldKind == "" {
			oldKind = m.Edge.Kind
		}
		oldFile := m.Edge.FilePath
		oldLine := m.Edge.Line
		if m.RefreshIdentity {
			oldFile = m.OldFilePath
			oldLine = m.OldLine
		}
		oldID := edgeIdentity{
			From:     oldFrom,
			To:       oldTo,
			Kind:     oldKind,
			FilePath: oldFile,
			Line:     oldLine,
		}
		newID := identityOf(m.Edge)
		moving := oldID != newID
		moves = append(moves, parsedMove{
			oldID:  oldID,
			newID:  newID,
			edge:   m.Edge,
			moving: moving,
		})
		keySet[oldID] = struct{}{}
		keySet[newID] = struct{}{}
		if moving {
			movingSources[oldID] = struct{}{}
		}
	}
	if len(moves) == 0 {
		return
	}

	// Pre-fetch all involved identities from TreeDB.
	allIDs := make([]edgeIdentity, 0, len(keySet))
	allKeys := make([][]byte, 0, len(keySet))
	for id := range keySet {
		allIDs = append(allIDs, id)
		allKeys = append(allKeys, edgePrimaryKey(id))
	}
	rawVals := s.getManyFast(allKeys)

	existedInDB := make(map[edgeIdentity][]byte, len(allIDs))
	for i, id := range allIDs {
		if i < len(rawVals) && len(rawVals[i]) > 0 {
			existedInDB[id] = rawVals[i]
		}
	}

	// Stationary keys: exist in DB and are NOT moved away by any moving entry.
	stationary := make(map[edgeIdentity]bool, len(existedInDB))
	for id := range existedInDB {
		if _, isMovingAway := movingSources[id]; !isMovingAway {
			stationary[id] = true
		}
	}

	claimed := make(map[edgeIdentity]*graph.Edge, len(moves))
	refreshedStationary := make(map[edgeIdentity]*graph.Edge)
	freedFromDB := make(map[edgeIdentity]struct{}, len(movingSources))

	for _, mv := range moves {
		if !mv.moving {
			// Stationary update (oldID == newID).
			if _, isMovingAway := movingSources[mv.oldID]; isMovingAway {
				// Will be moved away by another entry in the same batch;
				// do not mark stationary.
				continue
			}
			if _, ok := existedInDB[mv.oldID]; ok {
				refreshedStationary[mv.newID] = mv.edge
				stationary[mv.newID] = true
			}
			continue
		}

		// Moving entry (oldID != newID).
		if _, inDB := existedInDB[mv.oldID]; inDB {
			freedFromDB[mv.oldID] = struct{}{}
		} else if _, createdEarlier := claimed[mv.oldID]; createdEarlier {
			// Intermediate edge created earlier in this batch is moving on.
			delete(claimed, mv.oldID)
		} else {
			// Source does not exist in DB or in earlier batch claims; ignore.
			continue
		}

		if stationary[mv.newID] {
			// Destination is stationary: mover loses and creates no receipt work.
			continue
		}
		if _, alreadyClaimed := claimed[mv.newID]; alreadyClaimed {
			// First mover wins a fresh key; later mover loses.
			continue
		}
		claimed[mv.newID] = mv.edge
	}

	b := s.db.NewBatchWithSize((len(freedFromDB) + len(claimed) + len(refreshedStationary)) * 6)
	defer b.Close()

	wrote := false
	revisions := 0

	// Delete all freed keys from DB first (including their old edgeInKey seq).
	for id := range freedFromDB {
		if oldRaw, ok := existedInDB[id]; ok {
			_, oldSeq, _ := decodeEdgeRecord(oldRaw)
			s.deleteEdgeEntries(b, id, oldSeq)
			wrote = true
			revisions++
		}
	}

	var receiptEdges []*graph.Edge
	for id, e := range claimed {
		seq := s.nextEdgeSeq()
		rec := encodeEdgeRecord(e, seq)
		s.putEdgeEntries(b, id, seq, rec)
		wrote = true
		revisions++
		receiptEdges = append(receiptEdges, e)
	}
	for id, e := range refreshedStationary {
		oldRaw, ok := existedInDB[id]
		if ok && bytes.Equal(edgeRecordPayload(oldRaw), encodeEdge(e)) {
			continue
		}
		var seq uint64
		if ok {
			_, seq, _ = decodeEdgeRecord(oldRaw)
		} else {
			seq = s.nextEdgeSeq()
		}
		rec := encodeEdgeRecord(e, seq)
		s.putEdgeEntries(b, id, seq, rec)
		wrote = true
		revisions++
		receiptEdges = append(receiptEdges, e)
	}

	if wrote {
		_ = b.Write()
		deltaEdges := int64(len(claimed)) - int64(len(freedFromDB))
		if deltaEdges != 0 {
			s.edgeCount.Add(deltaEdges)
		}
		if revisions > 0 {
			s.edgeIdentityRevisions.Add(int64(revisions))
		}
		for _, e := range receiptEdges {
			s.receipts.recordAddedEdge(e)
		}
	}
}

func (s *Store) RemoveEdge(from, to string, kind graph.EdgeKind) bool {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	pref := makePrefix(prefEdge, from, to, string(kind))
	end := prefixEnd(pref)
	it, err := s.db.Iterator(pref, end)
	if err != nil {
		return false
	}
	type delEntry struct {
		id  edgeIdentity
		seq uint64
	}
	var toDelete []delEntry
	for ; it.Valid(); it.Next() {
		if e, seq, err := decodeEdgeRecord(it.Value()); err == nil {
			toDelete = append(toDelete, delEntry{id: identityOf(e), seq: seq})
		}
	}
	_ = it.Close()
	if len(toDelete) == 0 {
		return false
	}
	b := s.db.NewBatchWithSize(len(toDelete) * 6)
	defer b.Close()
	for _, d := range toDelete {
		s.deleteEdgeEntries(b, d.id, d.seq)
	}
	_ = b.Write()
	s.edgeCount.Add(-int64(len(toDelete)))
	s.edgeIdentityRevisions.Add(int64(len(toDelete)))
	return true
}

func (s *Store) EvictFile(filePath string) (nodesRemoved, edgesRemoved int) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// 1. Collect nodes in filePath.
	nPref := makePrefix(prefNodeFile, filePath)
	it, err := s.db.Iterator(nPref, prefixEnd(nPref))
	if err != nil {
		return 0, 0
	}
	var nodeIDs []string
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) > len(nPref) {
			nodeIDs = append(nodeIDs, unescapeSegment(k[len(nPref):]))
		}
	}
	_ = it.Close()

	var nodes []*graph.Node
	if len(nodeIDs) > 0 {
		keys := make([][]byte, len(nodeIDs))
		for i, id := range nodeIDs {
			keys[i] = nodeKey(id)
		}
		raws := s.getManyFast(keys)
		for _, raw := range raws {
			if len(raw) > 0 {
				if n, err := decodeNode(raw); err == nil {
					nodes = append(nodes, n)
				}
			}
		}
	}

	// 2. Collect edges to remove: edges with FilePath == filePath, plus edges
	// adjacent to any evicted node.
	edgesToDelete := make(map[edgeIdentity]uint64)
	ePref := makePrefix(prefEdgeFile, filePath)
	eit, err := s.db.Iterator(ePref, prefixEnd(ePref))
	if err == nil {
		var pKeys [][]byte
		for ; eit.Valid(); eit.Next() {
			k := eit.Key()
			if len(k) > len(ePref) {
				pk := make([]byte, len(prefEdge)+len(k)-len(ePref))
				copy(pk, prefEdge)
				copy(pk[len(prefEdge):], k[len(ePref):])
				pKeys = append(pKeys, pk)
			}
		}
		_ = eit.Close()
		if len(pKeys) > 0 {
			raws := s.getManyFast(pKeys)
			for _, raw := range raws {
				if len(raw) > 0 {
					if e, seq, err := decodeEdgeRecord(raw); err == nil {
						edgesToDelete[identityOf(e)] = seq
					}
				}
			}
		}
	}

	for _, n := range nodes {
		outPref := makePrefix(prefEdgeOut, n.ID)
		if oit, err := s.db.Iterator(outPref, prefixEnd(outPref)); err == nil {
			for ; oit.Valid(); oit.Next() {
				if e, seq, err := decodeEdgeRecord(oit.Value()); err == nil {
					edgesToDelete[identityOf(e)] = seq
				}
			}
			_ = oit.Close()
		}
		inPref := makePrefix(prefEdgeIn, n.ID)
		if iit, err := s.db.Iterator(inPref, prefixEnd(inPref)); err == nil {
			for ; iit.Valid(); iit.Next() {
				if e, seq, err := decodeEdgeRecord(iit.Value()); err == nil {
					edgesToDelete[identityOf(e)] = seq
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

func (s *Store) EvictRepo(repoPrefix string) (nodesRemoved, edgesRemoved int) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	rPref := makePrefix(prefNodeRepo, repoPrefix)
	it, err := s.db.Iterator(rPref, prefixEnd(rPref))
	if err != nil {
		return 0, 0
	}
	var nodeIDs []string
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) > len(rPref) {
			nodeIDs = append(nodeIDs, unescapeSegment(k[len(rPref):]))
		}
	}
	_ = it.Close()
	if len(nodeIDs) == 0 {
		return 0, 0
	}

	keys := make([][]byte, len(nodeIDs))
	for i, id := range nodeIDs {
		keys[i] = nodeKey(id)
	}
	raws := s.getManyFast(keys)
	nodes := make([]*graph.Node, 0, len(nodeIDs))
	for _, raw := range raws {
		if len(raw) > 0 {
			if n, err := decodeNode(raw); err == nil {
				nodes = append(nodes, n)
			}
		}
	}

	edgesToDelete := make(map[edgeIdentity]uint64)
	for _, n := range nodes {
		outPref := makePrefix(prefEdgeOut, n.ID)
		if oit, err := s.db.Iterator(outPref, prefixEnd(outPref)); err == nil {
			for ; oit.Valid(); oit.Next() {
				if e, seq, err := decodeEdgeRecord(oit.Value()); err == nil {
					edgesToDelete[identityOf(e)] = seq
				}
			}
			_ = oit.Close()
		}
		inPref := makePrefix(prefEdgeIn, n.ID)
		if iit, err := s.db.Iterator(inPref, prefixEnd(inPref)); err == nil {
			for ; iit.Valid(); iit.Next() {
				if e, seq, err := decodeEdgeRecord(iit.Value()); err == nil {
					edgesToDelete[identityOf(e)] = seq
				}
			}
			_ = iit.Close()
		}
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

func (s *Store) getManyFast(keys [][]byte) [][]byte {
	if len(keys) == 0 {
		return nil
	}
	if len(keys) <= 512 {
		out := make([][]byte, len(keys))
		for i, k := range keys {
			if len(k) == 0 {
				continue
			}
			v, err := s.db.Get(k)
			if err == nil {
				out[i] = v
			}
		}
		return out
	}
	out, _ := s.db.GetMany(keys)
	return out
}

// --- Point & Batched Node Lookups (Lock-Free) --------------------------------

func (s *Store) GetNode(id string) *graph.Node {
	if id == "" {
		return nil
	}
	raw, err := s.db.Get(nodeKey(id))
	if err != nil || len(raw) == 0 {
		return nil
	}
	n, err := decodeNode(raw)
	if err != nil {
		return nil
	}
	return n
}

func (s *Store) GetNodesByIDs(ids []string) map[string]*graph.Node {
	if len(ids) == 0 {
		return map[string]*graph.Node{}
	}
	uniq := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return map[string]*graph.Node{}
	}
	keys := make([][]byte, len(uniq))
	for i, id := range uniq {
		keys[i] = nodeKey(id)
	}
	raws := s.getManyFast(keys)
	out := make(map[string]*graph.Node, len(uniq))
	for i, raw := range raws {
		if len(raw) == 0 {
			continue
		}
		if n, err := decodeNode(raw); err == nil {
			out[uniq[i]] = n
		}
	}
	return out
}

func (s *Store) loadNodesByIDs(ids []string) []*graph.Node {
	if len(ids) == 0 {
		return nil
	}
	keys := make([][]byte, len(ids))
	for i, id := range ids {
		keys[i] = nodeKey(id)
	}
	raws := s.getManyFast(keys)
	out := make([]*graph.Node, 0, len(ids))
	for _, raw := range raws {
		if len(raw) == 0 {
			continue
		}
		if n, err := decodeNode(raw); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func (s *Store) scanIndexNodeIDs(pref []byte) []string {
	it, err := s.db.Iterator(pref, prefixEnd(pref))
	if err != nil {
		return nil
	}
	defer it.Close()
	var ids []string
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) > len(pref) {
			ids = append(ids, unescapeSegment(k[len(pref):]))
		}
	}
	return ids
}

func (s *Store) GetNodeByQualName(qualName string) *graph.Node {
	if qualName == "" {
		return nil
	}
	pref := makePrefix(prefNodeQual, qualName)
	it, err := s.db.Iterator(pref, prefixEnd(pref))
	if err != nil {
		return nil
	}
	defer it.Close()
	if !it.Valid() {
		return nil
	}
	k := it.Key()
	if len(k) <= len(pref) {
		return nil
	}
	return s.GetNode(unescapeSegment(k[len(pref):]))
}

func (s *Store) GetNodesByQualNames(qualNames []string) map[string][]*graph.Node {
	out := make(map[string][]*graph.Node)
	if len(qualNames) == 0 {
		return out
	}
	seen := make(map[string]struct{}, len(qualNames))
	for _, qn := range qualNames {
		if qn == "" {
			continue
		}
		if _, ok := seen[qn]; ok {
			continue
		}
		seen[qn] = struct{}{}
		ids := s.scanIndexNodeIDs(makePrefix(prefNodeQual, qn))
		if len(ids) > 0 {
			nodes := s.loadNodesByIDs(ids)
			if len(nodes) > 0 {
				out[qn] = nodes
			}
		}
	}
	return out
}

// --- Name & Scope Queries ----------------------------------------------------

func (s *Store) FindNodesByName(name string) []*graph.Node {
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeName, name))
	return s.loadNodesByIDs(ids)
}

func (s *Store) FindNodesByNames(names []string) map[string][]*graph.Node {
	out := make(map[string][]*graph.Node)
	if len(names) == 0 {
		return out
	}
	seen := make(map[string]struct{}, len(names))
	var allIDs []string
	nameIDs := make(map[string][]string, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		ids := s.scanIndexNodeIDs(makePrefix(prefNodeName, name))
		if len(ids) > 0 {
			nameIDs[name] = ids
			allIDs = append(allIDs, ids...)
		}
	}
	if len(allIDs) == 0 {
		return out
	}
	byID := s.GetNodesByIDs(allIDs)
	for name, ids := range nameIDs {
		nodes := make([]*graph.Node, 0, len(ids))
		for _, id := range ids {
			if n, ok := byID[id]; ok {
				nodes = append(nodes, n)
			}
		}
		if len(nodes) > 0 {
			out[name] = nodes
		}
	}
	return out
}

func (s *Store) FindNodesByNameInRepo(name, repoPrefix string) []*graph.Node {
	nodes := s.FindNodesByName(name)
	if len(nodes) == 0 {
		return nil
	}
	out := make([]*graph.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.RepoPrefix == repoPrefix {
			out = append(out, n)
		}
	}
	return out
}

func (s *Store) FindNodesByNameContaining(substr string, limit int) []*graph.Node {
	if substr == "" {
		return nil
	}
	needle := strings.ToLower(substr)
	it, err := s.db.Iterator(prefNodeName, prefixEnd(prefNodeName))
	if err != nil {
		return nil
	}
	var ids []string
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) <= len(prefNodeName) {
			continue
		}
		rest := k[len(prefNodeName):]
		sep := bytes.IndexByte(rest, 0x00)
		if sep < 0 {
			continue
		}
		name := unescapeSegment(rest[:sep])
		if needle == "" || strings.Contains(strings.ToLower(name), needle) {
			ids = append(ids, unescapeSegment(rest[sep+1:]))
			if limit > 0 && len(ids) >= limit {
				break
			}
		}
	}
	_ = it.Close()
	return s.loadNodesByIDs(ids)
}

func (s *Store) GetFileNodes(filePath string) []*graph.Node {
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeFile, filePath))
	return s.loadNodesByIDs(ids)
}

func (s *Store) GetFileNodesByPaths(filePaths []string) map[string][]*graph.Node {
	out := make(map[string][]*graph.Node)
	if len(filePaths) == 0 {
		return out
	}
	seen := make(map[string]struct{}, len(filePaths))
	var allIDs []string
	pathIDs := make(map[string][]string, len(filePaths))
	for _, fp := range filePaths {
		if fp == "" {
			continue
		}
		if _, ok := seen[fp]; ok {
			continue
		}
		seen[fp] = struct{}{}
		ids := s.scanIndexNodeIDs(makePrefix(prefNodeFile, fp))
		if len(ids) > 0 {
			pathIDs[fp] = ids
			allIDs = append(allIDs, ids...)
		}
	}
	if len(allIDs) == 0 {
		return out
	}
	byID := s.GetNodesByIDs(allIDs)
	for fp, ids := range pathIDs {
		nodes := make([]*graph.Node, 0, len(ids))
		for _, id := range ids {
			if n, ok := byID[id]; ok {
				nodes = append(nodes, n)
			}
		}
		if len(nodes) > 0 {
			out[fp] = nodes
		}
	}
	return out
}

func (s *Store) GetRepoNodes(repoPrefix string) []*graph.Node {
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeRepo, repoPrefix))
	return s.loadNodesByIDs(ids)
}

func (s *Store) GetRepoNodesByLanguage(repoPrefix, language string) []*graph.Node {
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeRepoLang, repoPrefix, language))
	return s.loadNodesByIDs(ids)
}

func (s *Store) GetNodesByLanguage(language string) []*graph.Node {
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeLang, language))
	return s.loadNodesByIDs(ids)
}

func (s *Store) GetRepoNonContentNodes(repoPrefix string) []*graph.Node {
	var all []*graph.Node
	if repoPrefix == "" {
		all = s.AllNodes()
	} else {
		all = s.GetRepoNodes(repoPrefix)
	}
	if len(all) == 0 {
		return nil
	}
	out := make([]*graph.Node, 0, len(all))
	for _, n := range all {
		if !graph.IsContentNode(n) {
			out = append(out, n)
		}
	}
	return out
}

// --- Edge Adjacency (Contiguous Prefix Scans) --------------------------------

func (s *Store) scanEdgesByPrefix(pref []byte) []*graph.Edge {
	it, err := s.db.Iterator(pref, prefixEnd(pref))
	if err != nil {
		return nil
	}
	defer it.Close()
	var out []*graph.Edge
	for ; it.Valid(); it.Next() {
		if e, _, err := decodeEdgeRecord(it.Value()); err == nil {
			out = append(out, e)
		}
	}
	return out
}

func (s *Store) GetOutEdges(nodeID string) []*graph.Edge {
	if nodeID == "" {
		return nil
	}
	return s.scanEdgesByPrefix(makePrefix(prefEdgeOut, nodeID))
}

func (s *Store) GetInEdges(nodeID string) []*graph.Edge {
	if nodeID == "" {
		return nil
	}
	return s.scanEdgesByPrefix(makePrefix(prefEdgeIn, nodeID))
}

func (s *Store) GetOutEdgesByNodeIDs(ids []string) map[string][]*graph.Edge {
	out := make(map[string][]*graph.Edge)
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		if edges := s.GetOutEdges(id); len(edges) > 0 {
			out[id] = edges
		}
	}
	return out
}

func (s *Store) GetInEdgesByNodeIDs(ids []string) map[string][]*graph.Edge {
	out := make(map[string][]*graph.Edge)
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		if edges := s.GetInEdges(id); len(edges) > 0 {
			out[id] = edges
		}
	}
	return out
}

func (s *Store) GetEdgeCandidates(endpoints []graph.EdgeEndpoint, sites []graph.EdgeSite) graph.EdgeCandidateSet {
	res := graph.NewEdgeCandidateSet()
	seenEP := make(map[graph.EdgeEndpoint]struct{}, len(endpoints))
	for _, ep := range endpoints {
		if ep.From == "" || ep.To == "" {
			continue
		}
		if _, ok := seenEP[ep]; ok {
			continue
		}
		seenEP[ep] = struct{}{}
		for _, e := range s.scanEdgesByPrefix(makePrefix(prefEdge, ep.From, ep.To)) {
			res.AddEndpoint(e)
		}
	}
	seenSite := make(map[graph.EdgeSite]struct{}, len(sites))
	for _, site := range sites {
		if site.From == "" {
			continue
		}
		if _, ok := seenSite[site]; ok {
			continue
		}
		seenSite[site] = struct{}{}
		pref := makePrefix(prefEdgeOut, site.From)
		pref = appendLineBE(pref, site.Line)
		pref = append(pref, 0x00)
		if site.Kind != "" {
			pref = appendSegment(pref, string(site.Kind))
		}
		for _, e := range s.scanEdgesByPrefix(pref) {
			res.AddSite(e)
		}
	}
	return res
}

func isExternalTargetID(id string) bool {
	return strings.HasPrefix(id, "dep::") ||
		strings.HasPrefix(id, "external::") ||
		strings.HasPrefix(id, "stdlib::") ||
		strings.Contains(id, "::stdlib::") ||
		strings.HasPrefix(id, "external-call::")
}

func (s *Store) DistinctExternalTargets(kinds []graph.EdgeKind, fileSuffix string) []string {
	if len(kinds) == 0 {
		return nil
	}
	seenKind := make(map[graph.EdgeKind]struct{}, len(kinds))
	targets := make(map[string]struct{})
	for _, kind := range kinds {
		if kind == "" {
			continue
		}
		if _, ok := seenKind[kind]; ok {
			continue
		}
		seenKind[kind] = struct{}{}
		for e := range s.EdgesByKind(kind) {
			if e == nil || !isExternalTargetID(e.To) {
				continue
			}
			if fileSuffix != "" && !strings.HasSuffix(e.FilePath, fileSuffix) {
				continue
			}
			targets[e.To] = struct{}{}
		}
	}
	if len(targets) == 0 {
		return nil
	}
	out := make([]string, 0, len(targets))
	for t := range targets {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}

func (s *Store) GetRepoEdges(repoPrefix string) []*graph.Edge {
	if repoPrefix == "" {
		return nil
	}
	ids := s.scanIndexNodeIDs(makePrefix(prefNodeRepo, repoPrefix))
	if len(ids) == 0 {
		return nil
	}
	var out []*graph.Edge
	for _, id := range ids {
		out = append(out, s.GetOutEdges(id)...)
	}
	return out
}

// --- Bulk Reads & Predicate Iterators ----------------------------------------

func (s *Store) AllNodes() []*graph.Node {
	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err != nil {
		return nil
	}
	defer it.Close()
	var out []*graph.Node
	for ; it.Valid(); it.Next() {
		if n, err := decodeNode(it.Value()); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func (s *Store) AllEdges() []*graph.Edge {
	return s.scanEdgesByPrefix(prefEdge)
}

func (s *Store) EdgesByKind(kind graph.EdgeKind) iter.Seq[*graph.Edge] {
	return func(yield func(*graph.Edge) bool) {
		pref := makePrefix(prefEdgeKind, string(kind))
		it, err := s.db.Iterator(pref, prefixEnd(pref))
		if err != nil {
			return
		}
		defer it.Close()
		for ; it.Valid(); it.Next() {
			e, _, err := decodeEdgeRecord(it.Value())
			if err != nil {
				continue
			}
			if !yield(e) {
				return
			}
		}
	}
}

func (s *Store) NodesByKind(kind graph.NodeKind) iter.Seq[*graph.Node] {
	return func(yield func(*graph.Node) bool) {
		pref := makePrefix(prefNodeKind, string(kind))
		it, err := s.db.Iterator(pref, prefixEnd(pref))
		if err != nil {
			return
		}
		defer it.Close()
		for ; it.Valid(); it.Next() {
			k := it.Key()
			if len(k) <= len(pref) {
				continue
			}
			id := unescapeSegment(k[len(pref):])
			n := s.GetNode(id)
			if n == nil {
				continue
			}
			if !yield(n) {
				return
			}
		}
	}
}

func (s *Store) EdgesWithUnresolvedTarget() iter.Seq[*graph.Edge] {
	return func(yield func(*graph.Edge) bool) {
		it, err := s.db.Iterator(prefEdgeUnres, prefixEnd(prefEdgeUnres))
		if err != nil {
			return
		}
		defer it.Close()
		for ; it.Valid(); it.Next() {
			e, _, err := decodeEdgeRecord(it.Value())
			if err != nil {
				continue
			}
			if !yield(e) {
				return
			}
		}
	}
}

// --- Counts, Stats & Provenance ----------------------------------------------

func (s *Store) NodeCount() int {
	return int(s.nodeCount.Load())
}

func (s *Store) EdgeCount() int {
	return int(s.edgeCount.Load())
}

func (s *Store) ProxyNodeCountAtLeast(limit int) bool {
	if limit <= 0 {
		return true
	}
	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err != nil {
		return false
	}
	defer it.Close()
	count := 0
	for ; it.Valid(); it.Next() {
		if n, err := decodeNode(it.Value()); err == nil && graph.IsProxyNode(n) {
			count++
			if count >= limit {
				return true
			}
		}
	}
	return false
}

func (s *Store) Stats() graph.GraphStats {
	st := graph.GraphStats{
		ByKind:     make(map[string]int),
		ByLanguage: make(map[string]int),
	}
	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err == nil {
		for ; it.Valid(); it.Next() {
			n, err := decodeNode(it.Value())
			if err != nil || graph.IsProxyNode(n) {
				continue
			}
			st.TotalNodes++
			st.ByKind[string(n.Kind)]++
			if n.Language != "" {
				st.ByLanguage[n.Language]++
			}
		}
		_ = it.Close()
	}
	st.TotalEdges = s.EdgeCount()
	return st
}

func (s *Store) RepoStats() map[string]graph.GraphStats {
	out := make(map[string]graph.GraphStats)
	nodeRepo := make(map[string]string)

	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err == nil {
		for ; it.Valid(); it.Next() {
			n, err := decodeNode(it.Value())
			if err != nil || graph.IsProxyNode(n) {
				continue
			}
			nodeRepo[n.ID] = n.RepoPrefix
			if n.RepoPrefix == "" {
				continue
			}
			rs, ok := out[n.RepoPrefix]
			if !ok {
				rs = graph.GraphStats{
					ByKind:     make(map[string]int),
					ByLanguage: make(map[string]int),
				}
			}
			rs.TotalNodes++
			rs.ByKind[string(n.Kind)]++
			if n.Language != "" {
				rs.ByLanguage[n.Language]++
			}
			out[n.RepoPrefix] = rs
		}
		_ = it.Close()
	}

	eit, err := s.db.Iterator(prefEdge, prefixEnd(prefEdge))
	if err == nil {
		for ; eit.Valid(); eit.Next() {
			e, _, err := decodeEdgeRecord(eit.Value())
			if err != nil {
				continue
			}
			rp := nodeRepo[e.From]
			if rp == "" {
				continue
			}
			if rs, ok := out[rp]; ok {
				rs.TotalEdges++
				out[rp] = rs
			}
		}
		_ = eit.Close()
	}
	return out
}

func (s *Store) RepoPrefixes() []string {
	it, err := s.db.Iterator(prefNodeRepo, prefixEnd(prefNodeRepo))
	if err != nil {
		return nil
	}
	defer it.Close()
	seen := make(map[string]struct{})
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) <= len(prefNodeRepo) {
			continue
		}
		rest := k[len(prefNodeRepo):]
		sep := bytes.IndexByte(rest, 0x00)
		if sep < 0 {
			continue
		}
		rp := unescapeSegment(rest[:sep])
		if rp != "" {
			seen[rp] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for rp := range seen {
		out = append(out, rp)
	}
	slices.Sort(out)
	return out
}

func (s *Store) EdgeIdentityRevisions() int {
	return int(s.edgeIdentityRevisions.Load())
}

func (s *Store) VerifyEdgeIdentities() error {
	primaryCount := 0
	it, err := s.db.Iterator(prefEdge, prefixEnd(prefEdge))
	if err != nil {
		return err
	}
	for ; it.Valid(); it.Next() {
		primaryCount++
	}
	_ = it.Close()

	outCount := 0
	oit, err := s.db.Iterator(prefEdgeOut, prefixEnd(prefEdgeOut))
	if err != nil {
		return err
	}
	for ; oit.Valid(); oit.Next() {
		outCount++
	}
	_ = oit.Close()

	inCount := 0
	iit, err := s.db.Iterator(prefEdgeIn, prefixEnd(prefEdgeIn))
	if err != nil {
		return err
	}
	for ; iit.Valid(); iit.Next() {
		inCount++
	}
	_ = iit.Close()

	if primaryCount != outCount || primaryCount != inCount {
		return fmt.Errorf("store_treedb: edge index count mismatch: primary=%d out=%d in=%d", primaryCount, outCount, inCount)
	}
	return nil
}

func (s *Store) RepoMemoryEstimate(repoPrefix string) graph.RepoMemoryEstimate {
	all := s.AllRepoMemoryEstimates()
	return all[repoPrefix]
}

func (s *Store) AllRepoMemoryEstimates() map[string]graph.RepoMemoryEstimate {
	out := make(map[string]graph.RepoMemoryEstimate)
	nodeRepo := make(map[string]string)

	it, err := s.db.Iterator(prefNode, prefixEnd(prefNode))
	if err == nil {
		for ; it.Valid(); it.Next() {
			raw := it.Value()
			n, err := decodeNode(raw)
			if err != nil {
				continue
			}
			nodeRepo[n.ID] = n.RepoPrefix
			est := out[n.RepoPrefix]
			est.NodeCount++
			est.NodeBytes += uint64(len(raw))
			out[n.RepoPrefix] = est
		}
		_ = it.Close()
	}

	eit, err := s.db.Iterator(prefEdge, prefixEnd(prefEdge))
	if err == nil {
		for ; eit.Valid(); eit.Next() {
			raw := eit.Value()
			e, _, err := decodeEdgeRecord(raw)
			if err != nil {
				continue
			}
			rp := nodeRepo[e.From]
			if est, ok := out[rp]; ok {
				est.EdgeCount++
				est.EdgeBytes += uint64(len(raw))
				out[rp] = est
			}
		}
		_ = eit.Close()
	}
	return out
}
