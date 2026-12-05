package store_treedb

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"
	"strings"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/zzet/gortex/internal/graph"
	"github.com/zzet/gortex/internal/search"
)

var (
	_ graph.SymbolSearcher         = (*Store)(nil)
	_ graph.SymbolFTSCounter       = (*Store)(nil)
	_ graph.SymbolFTSBatchUpserter = (*Store)(nil)
	_ graph.SymbolFTSBatchDeleter  = (*Store)(nil)
	_ graph.SymbolFTSRepoResetter  = (*Store)(nil)
	_ graph.SymbolFTSRepoReplacer  = (*Store)(nil)
	_ graph.SymbolBundleSearcher   = (*Store)(nil)
)

const (
	bm25K1                  = 1.2
	bm25B                   = 0.75
	maxPrefixPostingsPerTok = 256
)

func tokenizeStoredFTS(raw string) ([]string, map[string]uint16, uint32) {
	fields := strings.Fields(strings.ToLower(raw))
	if len(fields) == 0 {
		return nil, nil, 0
	}
	tf := make(map[string]uint16, len(fields))
	uniq := make([]string, 0, len(fields))
	for _, f := range fields {
		if f == "" {
			continue
		}
		c := tf[f]
		if c == 0 {
			uniq = append(uniq, f)
		}
		if c < math.MaxUint16 {
			tf[f] = c + 1
		}
	}
	return uniq, tf, uint32(len(fields))
}

func (s *Store) writeSymStats(b treedb.Batch, docCount, totalTokens int64) {
	if docCount < 0 {
		docCount = 0
	}
	if totalTokens < 0 {
		totalTokens = 0
	}
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(docCount))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(totalTokens))
	_ = b.Set(symMetaStatsKey(), buf[:])
}

func (s *Store) deleteSymDocsLocked(b treedb.Batch, nodeIDs []string) (docDelta, tokDelta int64) {
	if len(nodeIDs) == 0 {
		return 0, 0
	}
	keys := make([][]byte, len(nodeIDs))
	for i, id := range nodeIDs {
		keys[i] = symDocKey(id)
	}
	raws := s.getManyFast(keys)
	for i, raw := range raws {
		if len(raw) == 0 {
			continue
		}
		repoPrefix, docLen, oldToks, err := decodeSymDoc(raw)
		if err != nil {
			continue
		}
		id := nodeIDs[i]
		_ = b.Delete(keys[i])
		_ = b.Delete(symRepoKey(repoPrefix, id))
		for _, tok := range oldToks {
			_ = b.Delete(symTokKey(tok, id))
		}
		docDelta--
		tokDelta -= int64(docLen)
	}
	return docDelta, tokDelta
}

func (s *Store) applySymUpsertItemsLocked(b treedb.Batch, overrideRepo string, useOverrideRepo bool, items []graph.SymbolFTSItem, skipExistingLookup bool) (docDelta, tokDelta int64) {
	if len(items) == 0 {
		return 0, 0
	}
	order := make([]string, 0, len(items))
	byID := make(map[string]string, len(items))
	for _, it := range items {
		if it.NodeID == "" {
			continue
		}
		if _, seen := byID[it.NodeID]; !seen {
			order = append(order, it.NodeID)
		}
		byID[it.NodeID] = it.Tokens
	}
	if len(order) == 0 {
		return 0, 0
	}

	if !skipExistingLookup {
		dd, td := s.deleteSymDocsLocked(b, order)
		docDelta += dd
		tokDelta += td
	}

	for _, id := range order {
		uniq, tf, docLen := tokenizeStoredFTS(byID[id])
		if len(uniq) == 0 {
			continue
		}
		repoPrefix := overrideRepo
		if !useOverrideRepo {
			repoPrefix = graph.RepoPrefixOfID(id)
		}
		_ = b.Set(symDocKey(id), encodeSymDoc(repoPrefix, docLen, uniq))
		_ = b.Set(symRepoKey(repoPrefix, id), nil)
		dl16 := uint16(docLen)
		if docLen > math.MaxUint16 {
			dl16 = math.MaxUint16
		}
		for _, tok := range uniq {
			_ = b.Set(symTokKey(tok, id), encodeSymPosting(tf[tok], dl16))
		}
		docDelta++
		tokDelta += int64(docLen)
	}
	return docDelta, tokDelta
}

func (s *Store) resetSymRepoLocked(b treedb.Batch, repoPrefix string) (docDelta, tokDelta int64) {
	var ids []string
	if repoPrefix == "" {
		if it, err := s.db.Iterator(prefSymDoc, prefixEnd(prefSymDoc)); err == nil {
			for ; it.Valid(); it.Next() {
				k := it.Key()
				if len(k) > len(prefSymDoc) {
					ids = append(ids, unescapeSegment(k[len(prefSymDoc):]))
				}
			}
			_ = it.Close()
		}
	} else {
		pref := symRepoPrefix(repoPrefix)
		if it, err := s.db.Iterator(pref, prefixEnd(pref)); err == nil {
			for ; it.Valid(); it.Next() {
				k := it.Key()
				if len(k) > len(pref) {
					ids = append(ids, unescapeSegment(k[len(pref):]))
				}
			}
			_ = it.Close()
		}
	}
	if len(ids) == 0 {
		return 0, 0
	}
	return s.deleteSymDocsLocked(b, ids)
}

// UpsertSymbolFTS implements graph.SymbolSearcher.
func (s *Store) UpsertSymbolFTS(nodeID, tokens string) error {
	if nodeID == "" {
		return nil
	}
	return s.BatchUpsertSymbolFTS([]graph.SymbolFTSItem{{NodeID: nodeID, Tokens: tokens}})
}

// BatchUpsertSymbolFTS implements graph.SymbolFTSBatchUpserter.
func (s *Store) BatchUpsertSymbolFTS(items []graph.SymbolFTSItem) error {
	if len(items) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	b := s.db.NewBatchWithSize(len(items) * 8)
	defer b.Close()

	dd, td := s.applySymUpsertItemsLocked(b, "", false, items, false)
	newDocs := s.sfDocCount.Load() + dd
	newToks := s.sfTotalTokens.Load() + td
	if newDocs < 0 {
		newDocs = 0
	}
	if newToks < 0 {
		newToks = 0
	}
	s.writeSymStats(b, newDocs, newToks)
	if err := b.Write(); err != nil {
		return err
	}
	s.sfDocCount.Store(newDocs)
	s.sfTotalTokens.Store(newToks)
	return nil
}

// BatchDeleteSymbolFTS implements graph.SymbolFTSBatchDeleter.
func (s *Store) BatchDeleteSymbolFTS(nodeIDs []string) error {
	if len(nodeIDs) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	b := s.db.NewBatchWithSize(len(nodeIDs) * 6)
	defer b.Close()

	dd, td := s.deleteSymDocsLocked(b, nodeIDs)
	if dd == 0 && td == 0 {
		return nil
	}
	newDocs := s.sfDocCount.Load() + dd
	newToks := s.sfTotalTokens.Load() + td
	if newDocs < 0 {
		newDocs = 0
	}
	if newToks < 0 {
		newToks = 0
	}
	s.writeSymStats(b, newDocs, newToks)
	if err := b.Write(); err != nil {
		return err
	}
	s.sfDocCount.Store(newDocs)
	s.sfTotalTokens.Store(newToks)
	return nil
}

// ResetSymbolFTS implements graph.SymbolFTSRepoResetter.
func (s *Store) ResetSymbolFTS(repoPrefix string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	b := s.db.NewBatch()
	defer b.Close()

	dd, td := s.resetSymRepoLocked(b, repoPrefix)
	if dd == 0 && td == 0 {
		return nil
	}
	newDocs := s.sfDocCount.Load() + dd
	newToks := s.sfTotalTokens.Load() + td
	if newDocs < 0 {
		newDocs = 0
	}
	if newToks < 0 {
		newToks = 0
	}
	s.writeSymStats(b, newDocs, newToks)
	if err := b.Write(); err != nil {
		return err
	}
	s.sfDocCount.Store(newDocs)
	s.sfTotalTokens.Store(newToks)
	return nil
}

// BulkUpsertSymbolFTS implements graph.SymbolSearcher.
func (s *Store) BulkUpsertSymbolFTS(repoPrefix string, items []graph.SymbolFTSItem) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	b := s.db.NewBatchWithSize(len(items)*8 + 64)
	defer b.Close()

	dd1, td1 := s.resetSymRepoLocked(b, repoPrefix)
	dd2, td2 := s.applySymUpsertItemsLocked(b, repoPrefix, true, items, true)
	newDocs := s.sfDocCount.Load() + dd1 + dd2
	newToks := s.sfTotalTokens.Load() + td1 + td2
	if newDocs < 0 {
		newDocs = 0
	}
	if newToks < 0 {
		newToks = 0
	}
	s.writeSymStats(b, newDocs, newToks)
	if err := b.Write(); err != nil {
		return err
	}
	s.sfDocCount.Store(newDocs)
	s.sfTotalTokens.Store(newToks)
	return nil
}

// ReplaceSymbolFTS implements graph.SymbolFTSRepoReplacer atomically.
func (s *Store) ReplaceSymbolFTS(repoPrefix string, produce func(emit func([]graph.SymbolFTSItem) error) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	b := s.db.NewBatch()
	defer b.Close()

	dd, td := s.resetSymRepoLocked(b, repoPrefix)
	seen := make(map[string]struct{})
	err := produce(func(chunk []graph.SymbolFTSItem) error {
		if len(chunk) == 0 {
			return nil
		}
		filtered := make([]graph.SymbolFTSItem, 0, len(chunk))
		for _, it := range chunk {
			if it.NodeID == "" {
				continue
			}
			if _, dup := seen[it.NodeID]; dup {
				continue
			}
			seen[it.NodeID] = struct{}{}
			filtered = append(filtered, it)
		}
		d2, t2 := s.applySymUpsertItemsLocked(b, repoPrefix, true, filtered, true)
		dd += d2
		td += t2
		return nil
	})
	if err != nil {
		return err
	}
	newDocs := s.sfDocCount.Load() + dd
	newToks := s.sfTotalTokens.Load() + td
	if newDocs < 0 {
		newDocs = 0
	}
	if newToks < 0 {
		newToks = 0
	}
	s.writeSymStats(b, newDocs, newToks)
	if err := b.Write(); err != nil {
		return err
	}
	s.sfDocCount.Store(newDocs)
	s.sfTotalTokens.Store(newToks)
	return nil
}

// BuildSymbolIndex implements graph.SymbolSearcher (no-op because postings are
// maintained inline in TreeDB).
func (s *Store) BuildSymbolIndex() error {
	return nil
}

// SymbolFTSCount implements graph.SymbolFTSCounter.
func (s *Store) SymbolFTSCount() (int, error) {
	return int(s.sfDocCount.Load()), nil
}

// SearchSymbols implements graph.SymbolSearcher using BM25 over the sorted
// TreeDB token posting index.
func (s *Store) SearchSymbols(query string, limit int) ([]graph.SymbolHit, error) {
	if limit <= 0 {
		limit = 20
	}
	rawToks := search.Tokenize(query)
	if len(rawToks) == 0 {
		rawToks = search.TokenizeQuery(query)
	}
	if len(rawToks) == 0 {
		return nil, nil
	}
	qToks := make([]string, 0, len(rawToks))
	qSeen := make(map[string]struct{}, len(rawToks))
	for _, t := range rawToks {
		t = strings.ToLower(t)
		if t == "" {
			continue
		}
		if _, dup := qSeen[t]; !dup {
			qSeen[t] = struct{}{}
			qToks = append(qToks, t)
		}
	}
	if len(qToks) == 0 {
		return nil, nil
	}

	totalDocs := float64(s.sfDocCount.Load())
	if totalDocs < 1 {
		return nil, nil
	}
	avgDL := float64(s.sfTotalTokens.Load()) / totalDocs
	if avgDL < 1 {
		avgDL = 1
	}

	type docScore struct {
		score   float64
		matched int
	}
	scores := make(map[string]*docScore, 64)

	type posting struct {
		nodeID string
		tf     float64
		dl     float64
		weight float64
	}

	exactThreshold := limit * 2
	if exactThreshold < 40 {
		exactThreshold = 40
	}
	for _, qt := range qToks {
		var postings []posting
		// 1. Fast exact-token scan (zero token-unescape overhead).
		exactPref := makePrefix(prefSymTok, qt)
		if it, err := s.db.Iterator(exactPref, prefixEnd(exactPref)); err == nil {
			for ; it.Valid(); it.Next() {
				k := it.Key()
				if len(k) <= len(exactPref) {
					continue
				}
				tf16, dl16, ok := decodeSymPosting(it.Value())
				if !ok {
					continue
				}
				postings = append(postings, posting{
					nodeID: unescapeSegment(k[len(exactPref):]),
					tf:     float64(tf16),
					dl:     float64(dl16),
					weight: 1.0,
				})
			}
			_ = it.Close()
		}

		// 2. Bounded prefix scan only when exact matches are sparse.
		if len(postings) < exactThreshold {
			start := prefixEnd(exactPref)
			end := prefixEnd(symTokPrefix(qt))
			if start != nil {
				if it, err := s.db.Iterator(start, end); err == nil {
					prefixCount := 0
					for ; it.Valid(); it.Next() {
						prefixCount++
						if prefixCount > maxPrefixPostingsPerTok {
							break
						}
						k := it.Key()
						if len(k) <= len(prefSymTok) {
							continue
						}
						body := k[len(prefSymTok):]
						sep := bytes.IndexByte(body, 0x00)
						if sep <= 0 || sep+1 >= len(body) {
							continue
						}
						tf16, dl16, ok := decodeSymPosting(it.Value())
						if !ok {
							continue
						}
						postings = append(postings, posting{
							nodeID: unescapeSegment(body[sep+1:]),
							tf:     float64(tf16),
							dl:     float64(dl16),
							weight: 0.6,
						})
					}
					_ = it.Close()
				}
			}
		}

		if len(postings) == 0 {
			continue
		}
		df := float64(len(postings))
		idf := math.Log(1.0 + (totalDocs-df+0.5)/(df+0.5))
		if idf < 0.01 {
			idf = 0.01
		}
		for _, p := range postings {
			denom := p.tf + bm25K1*(1.0-bm25B+bm25B*(p.dl/avgDL))
			termScore := p.weight * idf * (p.tf * (bm25K1 + 1.0)) / denom
			ds := scores[p.nodeID]
			if ds == nil {
				ds = &docScore{}
				scores[p.nodeID] = ds
			}
			ds.score += termScore
			ds.matched++
		}
	}

	if len(scores) == 0 {
		return nil, nil
	}

	hits := make([]graph.SymbolHit, 0, len(scores))
	multiTerm := len(qToks) > 1
	for id, ds := range scores {
		sc := ds.score
		if multiTerm && ds.matched == len(qToks) {
			sc *= 1.25
		}
		hits = append(hits, graph.SymbolHit{NodeID: id, Score: sc})
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		return hits[i].NodeID < hits[j].NodeID
	})
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return hits, nil
}

// SearchSymbolBundles implements graph.SymbolBundleSearcher, folding FTS +
// batched node fetch + batched in/out edge fetch into one store call.
func (s *Store) SearchSymbolBundles(query string, limit int) ([]graph.SymbolBundle, error) {
	hits, err := s.SearchSymbols(query, limit)
	if err != nil || len(hits) == 0 {
		return nil, err
	}
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = h.NodeID
	}
	nodes := s.GetNodesByIDs(ids)
	inEdges := s.GetInEdgesByNodeIDs(ids)
	outEdges := s.GetOutEdgesByNodeIDs(ids)

	bundles := make([]graph.SymbolBundle, 0, len(hits))
	for _, h := range hits {
		n := nodes[h.NodeID]
		if n == nil {
			continue
		}
		bundles = append(bundles, graph.SymbolBundle{
			Node:     n,
			Score:    h.Score,
			InEdges:  inEdges[h.NodeID],
			OutEdges: outEdges[h.NodeID],
		})
	}
	return bundles, nil
}
