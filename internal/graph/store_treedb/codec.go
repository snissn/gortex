package store_treedb

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/zzet/gortex/internal/graph"
)

// Key prefixes in TreeDB. Every prefix ends with 0x00, and all string key
// segments are escaped (0x00 -> 0x01 0x01, 0x01 -> 0x01 0x02) so 0x00 is an
// unambiguous segment separator that preserves lexicographical ordering.
var (
	prefNode         = []byte("n\x00")
	prefNodeName     = []byte("ni_name\x00")
	prefNodeQual     = []byte("ni_qual\x00")
	prefNodeFile     = []byte("ni_file\x00")
	prefNodeRepo     = []byte("ni_repo\x00")
	prefNodeLang     = []byte("ni_lang\x00")
	prefNodeRepoLang = []byte("ni_rl\x00")
	prefNodeKind     = []byte("ni_kind\x00")

	prefEdge       = []byte("e\x00")
	prefEdgeOut    = []byte("eo\x00")
	prefEdgeIn     = []byte("ei\x00")
	prefEdgeKind   = []byte("ek\x00")
	prefEdgeFile   = []byte("ef\x00")
	prefEdgeUnres  = []byte("eu\x00")

	prefFileMtime = []byte("fm\x00")
	prefSymDoc    = []byte("sf_doc\x00")
	prefSymRepo   = []byte("sf_repo\x00")
	prefSymTok    = []byte("sf_tok\x00")
	prefSymMeta   = []byte("sf_meta\x00")
)

func appendEscaped(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch b {
		case 0x00:
			dst = append(dst, 0x01, 0x01)
		case 0x01:
			dst = append(dst, 0x01, 0x02)
		default:
			dst = append(dst, b)
		}
	}
	return dst
}

func unescapeSegment(b []byte) string {
	hasEsc := false
	for _, c := range b {
		if c == 0x01 {
			hasEsc = true
			break
		}
	}
	if !hasEsc {
		return string(b)
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] == 0x01 && i+1 < len(b) {
			i++
			if b[i] == 0x01 {
				out = append(out, 0x00)
			} else {
				out = append(out, 0x01)
			}
		} else {
			out = append(out, b[i])
		}
	}
	return string(out)
}

func appendSegment(dst []byte, s string) []byte {
	dst = appendEscaped(dst, s)
	return append(dst, 0x00)
}

func appendLineBE(dst []byte, line int) []byte {
	u := uint64(int64(line)) ^ (uint64(1) << 63)
	return binary.BigEndian.AppendUint64(dst, u)
}

func decodeLineBE(b []byte) (int, bool) {
	if len(b) < 8 {
		return 0, false
	}
	u := binary.BigEndian.Uint64(b[:8]) ^ (uint64(1) << 63)
	return int(int64(u)), true
}

func readEscapedSegment(b []byte) (string, []byte, bool) {
	for i := 0; i < len(b); i++ {
		if b[i] == 0x00 {
			return unescapeSegment(b[:i]), b[i+1:], true
		}
	}
	return "", nil, false
}

// parseEdgeIdentitySuffix decodes <From>\x00<To>\x00<Kind>\x00<FilePath>\x00<LineBE>.
func parseEdgeIdentitySuffix(b []byte) (edgeIdentity, bool) {
	var id edgeIdentity
	var ok bool
	if id.From, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	if id.To, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	var kind string
	if kind, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	id.Kind = graph.EdgeKind(kind)
	if id.FilePath, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	if id.Line, ok = decodeLineBE(b); !ok {
		return edgeIdentity{}, false
	}
	return id, true
}

// parseEdgeOutKey decodes eo\x00<From>\x00<LineBE>\x00<Kind>\x00<To>\x00<FilePath>.
func parseEdgeOutKey(key []byte) (edgeIdentity, bool) {
	if len(key) <= len(prefEdgeOut) {
		return edgeIdentity{}, false
	}
	b := key[len(prefEdgeOut):]
	var id edgeIdentity
	var ok bool
	if id.From, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	if len(b) < 9 || b[8] != 0x00 {
		return edgeIdentity{}, false
	}
	if id.Line, ok = decodeLineBE(b[:8]); !ok {
		return edgeIdentity{}, false
	}
	b = b[9:]
	var kind string
	if kind, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	id.Kind = graph.EdgeKind(kind)
	if id.To, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, false
	}
	id.FilePath = unescapeSegment(b)
	return id, true
}

// parseEdgeInKey decodes ei\x00<To>\x00<Kind>\x00<SeqBE>\x00<From>\x00<FilePath>\x00<LineBE>.
func parseEdgeInKey(key []byte) (edgeIdentity, uint64, bool) {
	if len(key) <= len(prefEdgeIn) {
		return edgeIdentity{}, 0, false
	}
	b := key[len(prefEdgeIn):]
	var id edgeIdentity
	var ok bool
	if id.To, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, 0, false
	}
	var kind string
	if kind, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, 0, false
	}
	id.Kind = graph.EdgeKind(kind)
	if len(b) < 9 || b[8] != 0x00 {
		return edgeIdentity{}, 0, false
	}
	seq := binary.BigEndian.Uint64(b[:8])
	b = b[9:]
	if id.From, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, 0, false
	}
	if id.FilePath, b, ok = readEscapedSegment(b); !ok {
		return edgeIdentity{}, 0, false
	}
	if id.Line, ok = decodeLineBE(b); !ok {
		return edgeIdentity{}, 0, false
	}
	return id, seq, true
}

// prefixEnd returns the exclusive upper bound for a prefix scan, or nil if all
// bytes are 0xff.
func prefixEnd(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func makeKey(prefix []byte, parts ...string) []byte {
	n := len(prefix)
	for _, p := range parts {
		n += len(p) + 1
	}
	buf := make([]byte, 0, n)
	buf = append(buf, prefix...)
	for i, p := range parts {
		buf = appendEscaped(buf, p)
		if i+1 < len(parts) {
			buf = append(buf, 0x00)
		}
	}
	return buf
}

func makePrefix(prefix []byte, parts ...string) []byte {
	n := len(prefix)
	for _, p := range parts {
		n += len(p) + 1
	}
	buf := make([]byte, 0, n)
	buf = append(buf, prefix...)
	for _, p := range parts {
		buf = appendSegment(buf, p)
	}
	return buf
}

func nodeKey(id string) []byte {
	return makeKey(prefNode, id)
}

func nodeNameKey(name, id string) []byte {
	return makeKey(prefNodeName, name, id)
}

func nodeQualKey(qualName, id string) []byte {
	return makeKey(prefNodeQual, qualName, id)
}

func nodeFileKey(filePath, id string) []byte {
	return makeKey(prefNodeFile, filePath, id)
}

func nodeRepoKey(repoPrefix, id string) []byte {
	return makeKey(prefNodeRepo, repoPrefix, id)
}

func nodeLangKey(lang, id string) []byte {
	return makeKey(prefNodeLang, lang, id)
}

func nodeRepoLangKey(repoPrefix, lang, id string) []byte {
	return makeKey(prefNodeRepoLang, repoPrefix, lang, id)
}

func nodeKindKey(kind graph.NodeKind, id string) []byte {
	return makeKey(prefNodeKind, string(kind), id)
}

// edgeIdentity is the logical primary key of an edge.
type edgeIdentity struct {
	From     string
	To       string
	Kind     graph.EdgeKind
	FilePath string
	Line     int
}

func identityOf(e *graph.Edge) edgeIdentity {
	return edgeIdentity{
		From:     e.From,
		To:       e.To,
		Kind:     e.Kind,
		FilePath: e.FilePath,
		Line:     e.Line,
	}
}

func (id edgeIdentity) suffix() []byte {
	buf := make([]byte, 0, len(id.From)+len(id.To)+len(id.Kind)+len(id.FilePath)+16)
	buf = appendSegment(buf, id.From)
	buf = appendSegment(buf, id.To)
	buf = appendSegment(buf, string(id.Kind))
	buf = appendSegment(buf, id.FilePath)
	buf = appendLineBE(buf, id.Line)
	return buf
}

func edgePrimaryKey(id edgeIdentity) []byte {
	suf := id.suffix()
	buf := make([]byte, 0, len(prefEdge)+len(suf))
	buf = append(buf, prefEdge...)
	buf = append(buf, suf...)
	return buf
}

// edgeOutKey orders outgoing edges ascending by Line across kinds
// (AdjacencyLineOrdered: true).
func edgeOutKey(id edgeIdentity) []byte {
	buf := make([]byte, 0, len(prefEdgeOut)+len(id.From)+len(id.Kind)+len(id.To)+len(id.FilePath)+16)
	buf = append(buf, prefEdgeOut...)
	buf = appendSegment(buf, id.From)
	buf = appendLineBE(buf, id.Line)
	buf = append(buf, 0x00)
	buf = appendSegment(buf, string(id.Kind))
	buf = appendSegment(buf, id.To)
	buf = appendEscaped(buf, id.FilePath)
	return buf
}

// edgeInKey orders incoming edges grouped by Kind, then insertion order within
// a kind (matching SQLite AdjacencyLineOrdered: true).
func edgeInKey(id edgeIdentity, seq uint64) []byte {
	buf := make([]byte, 0, len(prefEdgeIn)+len(id.To)+len(id.Kind)+len(id.From)+len(id.FilePath)+24)
	buf = append(buf, prefEdgeIn...)
	buf = appendSegment(buf, id.To)
	buf = appendSegment(buf, string(id.Kind))
	buf = binary.BigEndian.AppendUint64(buf, seq)
	buf = append(buf, 0x00)
	buf = appendSegment(buf, id.From)
	buf = appendSegment(buf, id.FilePath)
	buf = appendLineBE(buf, id.Line)
	return buf
}

// encodeEdgeRecord prepends an 8-byte sequence number to the key-elided v2
// edge attribute payload (From/To/Kind/FilePath/Line are already in the key).
func encodeEdgeRecord(e *graph.Edge, seq uint64) []byte {
	payload := encodeEdgeExtra(e)
	rec := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint64(rec[:8], seq)
	copy(rec[8:], payload)
	return rec
}

func decodeEdgeSeq(b []byte) (uint64, bool) {
	if len(b) < 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(b[:8]), true
}

func decodeEdgeRecordForID(id edgeIdentity, b []byte, includeMeta bool) (*graph.Edge, uint64, error) {
	if len(b) < 9 {
		return nil, 0, fmt.Errorf("truncated edge record")
	}
	seq := binary.BigEndian.Uint64(b[:8])
	if b[8] == 1 {
		e, err := decodeEdgeWithMeta(b[8:], includeMeta)
		return e, seq, err
	}
	e, err := decodeEdgeExtraWithMeta(id, b[8:], includeMeta)
	return e, seq, err
}

func decodeEdgeFromKeyVal(key, b []byte, includeMeta bool) (*graph.Edge, uint64, error) {
	if len(b) < 9 {
		return nil, 0, fmt.Errorf("truncated edge record")
	}
	seq := binary.BigEndian.Uint64(b[:8])
	if b[8] == 1 {
		e, err := decodeEdgeWithMeta(b[8:], includeMeta)
		return e, seq, err
	}
	var id edgeIdentity
	var ok bool
	switch {
	case len(key) > len(prefEdge) && key[0] == 'e' && key[1] == 0x00:
		id, ok = parseEdgeIdentitySuffix(key[len(prefEdge):])
	case len(key) > len(prefEdgeOut) && key[0] == 'e' && key[1] == 'o' && key[2] == 0x00:
		id, ok = parseEdgeOutKey(key)
	case len(key) > len(prefEdgeIn) && key[0] == 'e' && key[1] == 'i' && key[2] == 0x00:
		id, _, ok = parseEdgeInKey(key)
	}
	if !ok {
		return nil, 0, fmt.Errorf("cannot parse edge identity from key")
	}
	e, err := decodeEdgeExtraWithMeta(id, b[8:], includeMeta)
	return e, seq, err
}

func decodeEdgeRecord(b []byte) (*graph.Edge, uint64, error) {
	if len(b) < 9 {
		return nil, 0, fmt.Errorf("truncated edge record")
	}
	seq := binary.BigEndian.Uint64(b[:8])
	e, err := decodeEdge(b[8:])
	return e, seq, err
}

func decodeEdgeRecordLight(b []byte) (*graph.Edge, uint64, error) {
	if len(b) < 9 {
		return nil, 0, fmt.Errorf("truncated edge record")
	}
	seq := binary.BigEndian.Uint64(b[:8])
	e, err := decodeEdgeLight(b[8:])
	return e, seq, err
}

func edgeRecordPayload(b []byte) []byte {
	if len(b) < 8 {
		return nil
	}
	return b[8:]
}

func edgeKindKey(id edgeIdentity) []byte {
	suf := id.suffix()
	buf := make([]byte, 0, len(prefEdgeKind)+len(id.Kind)+1+len(suf))
	buf = append(buf, prefEdgeKind...)
	buf = appendSegment(buf, string(id.Kind))
	buf = append(buf, suf...)
	return buf
}

func edgeFileKey(id edgeIdentity) []byte {
	suf := id.suffix()
	buf := make([]byte, 0, len(prefEdgeFile)+len(id.FilePath)+1+len(suf))
	buf = append(buf, prefEdgeFile...)
	buf = appendSegment(buf, id.FilePath)
	buf = append(buf, suf...)
	return buf
}

func edgeUnresKey(seq uint64) []byte {
	buf := make([]byte, len(prefEdgeUnres)+8)
	copy(buf, prefEdgeUnres)
	binary.BigEndian.PutUint64(buf[len(prefEdgeUnres):], seq)
	return buf
}

func parseEdgeUnresSeq(key []byte) (uint64, bool) {
	if len(key) != len(prefEdgeUnres)+8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(key[len(prefEdgeUnres):]), true
}

func fileMtimeKey(repoPrefix, filePath string) []byte {
	return makeKey(prefFileMtime, repoPrefix, filePath)
}

func fileMtimeRepoPrefix(repoPrefix string) []byte {
	return makePrefix(prefFileMtime, repoPrefix)
}

func symDocKey(nodeID string) []byte {
	return makeKey(prefSymDoc, nodeID)
}

func symRepoKey(repoPrefix, nodeID string) []byte {
	return makeKey(prefSymRepo, repoPrefix, nodeID)
}

func symRepoPrefix(repoPrefix string) []byte {
	return makePrefix(prefSymRepo, repoPrefix)
}

func symTokKey(token, nodeID string) []byte {
	return makeKey(prefSymTok, token, nodeID)
}

func symTokPrefix(token string) []byte {
	buf := make([]byte, 0, len(prefSymTok)+len(token))
	buf = append(buf, prefSymTok...)
	buf = appendEscaped(buf, token)
	return buf
}

func symMetaStatsKey() []byte {
	return makeKey(prefSymMeta, "stats")
}

func encodeSymDoc(repoPrefix string, docLen uint32, uniqueTokens []string) []byte {
	n := 16 + len(repoPrefix) + len(uniqueTokens)*8
	buf := make([]byte, 0, n)
	buf = append(buf, 1) // version 1
	buf = appendStr(buf, repoPrefix)
	buf = binary.AppendUvarint(buf, uint64(docLen))
	buf = binary.AppendUvarint(buf, uint64(len(uniqueTokens)))
	for _, tok := range uniqueTokens {
		buf = appendStr(buf, tok)
	}
	return buf
}

func decodeSymDoc(b []byte) (repoPrefix string, docLen uint32, uniqueTokens []string, err error) {
	if len(b) < 1 || b[0] != 1 {
		return "", 0, nil, fmt.Errorf("unsupported symdoc version")
	}
	b = b[1:]
	if repoPrefix, b, err = readStr(b); err != nil {
		return "", 0, nil, err
	}
	dl, m := binary.Uvarint(b)
	if m <= 0 {
		return "", 0, nil, fmt.Errorf("corrupt symdoc docLen")
	}
	docLen = uint32(dl)
	b = b[m:]
	cnt, m := binary.Uvarint(b)
	if m <= 0 {
		return "", 0, nil, fmt.Errorf("corrupt symdoc token count")
	}
	b = b[m:]
	uniqueTokens = make([]string, 0, cnt)
	for i := uint64(0); i < cnt; i++ {
		var tok string
		if tok, b, err = readStr(b); err != nil {
			return "", 0, nil, err
		}
		uniqueTokens = append(uniqueTokens, tok)
	}
	return repoPrefix, docLen, uniqueTokens, nil
}

func encodeSymPosting(tf, docLen uint16) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint16(buf[0:2], tf)
	binary.LittleEndian.PutUint16(buf[2:4], docLen)
	return buf[:]
}

func decodeSymPosting(b []byte) (tf, docLen uint16, ok bool) {
	if len(b) < 4 {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint16(b[0:2]), binary.LittleEndian.Uint16(b[2:4]), true
}

// Binary serialization helpers (fast, allocation-light, preserves all fields
// including Edge.Confidence and Edge.Meta which carry json:"-").

func appendStr(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func readStr(b []byte) (string, []byte, error) {
	n, m := binary.Uvarint(b)
	if m <= 0 || uint64(len(b)-m) < n {
		return "", nil, fmt.Errorf("corrupt string length")
	}
	return string(b[m : m+int(n)]), b[m+int(n):], nil
}

func appendInt(dst []byte, v int) []byte {
	return binary.AppendVarint(dst, int64(v))
}

func readInt(b []byte) (int, []byte, error) {
	v, m := binary.Varint(b)
	if m <= 0 {
		return 0, nil, fmt.Errorf("corrupt varint")
	}
	return int(v), b[m:], nil
}

func appendMeta(dst []byte, meta map[string]any) []byte {
	if len(meta) == 0 {
		return binary.AppendUvarint(dst, 0)
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return binary.AppendUvarint(dst, 0)
	}
	dst = binary.AppendUvarint(dst, uint64(len(raw)))
	return append(dst, raw...)
}

func readMeta(b []byte) (map[string]any, []byte, error) {
	n, m := binary.Uvarint(b)
	if m <= 0 || uint64(len(b)-m) < n {
		return nil, nil, fmt.Errorf("corrupt meta length")
	}
	rest := b[m+int(n):]
	if n == 0 {
		return nil, rest, nil
	}
	var meta map[string]any
	if err := json.Unmarshal(b[m:m+int(n)], &meta); err != nil {
		return nil, nil, err
	}
	return meta, rest, nil
}

func encodeNode(n *graph.Node) []byte {
	buf := make([]byte, 0, 128+len(n.ID)+len(n.Name)+len(n.QualName)+len(n.FilePath))
	buf = append(buf, 1) // version 1
	buf = appendStr(buf, n.ID)
	buf = appendStr(buf, string(n.Kind))
	buf = appendStr(buf, n.Name)
	buf = appendStr(buf, n.QualName)
	buf = appendStr(buf, n.FilePath)
	buf = appendInt(buf, n.StartLine)
	buf = appendInt(buf, n.EndLine)
	buf = appendInt(buf, n.StartColumn)
	buf = appendInt(buf, n.EndColumn)
	buf = appendStr(buf, n.Language)
	buf = appendStr(buf, n.RepoPrefix)
	buf = appendStr(buf, n.WorkspaceID)
	buf = appendStr(buf, n.ProjectID)
	buf = appendStr(buf, n.AbsoluteFilePath)
	buf = appendStr(buf, n.Origin)
	var flags byte
	if n.Stub {
		flags |= 1
	}
	if !n.FetchedAt.IsZero() {
		flags |= 2
	}
	buf = append(buf, flags)
	if !n.FetchedAt.IsZero() {
		buf = binary.AppendVarint(buf, n.FetchedAt.UnixNano())
	}
	buf = appendMeta(buf, n.Meta)
	return buf
}

func decodeNode(b []byte) (*graph.Node, error) {
	return decodeNodeWithMeta(b, true)
}

func decodeNodeLight(b []byte) (*graph.Node, error) {
	return decodeNodeWithMeta(b, false)
}

func decodeNodeWithMeta(b []byte, includeMeta bool) (*graph.Node, error) {
	if len(b) < 1 || b[0] != 1 {
		return nil, fmt.Errorf("unsupported node encoding version")
	}
	b = b[1:]
	var n graph.Node
	var err error
	var kind string
	if n.ID, b, err = readStr(b); err != nil {
		return nil, err
	}
	if kind, b, err = readStr(b); err != nil {
		return nil, err
	}
	n.Kind = graph.NodeKind(kind)
	if n.Name, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.QualName, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.FilePath, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.StartLine, b, err = readInt(b); err != nil {
		return nil, err
	}
	if n.EndLine, b, err = readInt(b); err != nil {
		return nil, err
	}
	if n.StartColumn, b, err = readInt(b); err != nil {
		return nil, err
	}
	if n.EndColumn, b, err = readInt(b); err != nil {
		return nil, err
	}
	if n.Language, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.RepoPrefix, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.WorkspaceID, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.ProjectID, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.AbsoluteFilePath, b, err = readStr(b); err != nil {
		return nil, err
	}
	if n.Origin, b, err = readStr(b); err != nil {
		return nil, err
	}
	if len(b) < 1 {
		return nil, fmt.Errorf("truncated node flags")
	}
	flags := b[0]
	b = b[1:]
	n.Stub = (flags & 1) != 0
	if (flags & 2) != 0 {
		ns, m := binary.Varint(b)
		if m <= 0 {
			return nil, fmt.Errorf("corrupt fetched_at")
		}
		n.FetchedAt = time.Unix(0, ns).UTC()
		b = b[m:]
	}
	if includeMeta {
		if n.Meta, _, err = readMeta(b); err != nil {
			return nil, err
		}
	}
	return &n, nil
}

func encodeEdge(e *graph.Edge) []byte {
	buf := make([]byte, 0, 128+len(e.From)+len(e.To)+len(e.FilePath))
	buf = append(buf, 1) // version 1
	buf = appendStr(buf, e.From)
	buf = appendStr(buf, e.To)
	buf = appendStr(buf, string(e.Kind))
	buf = appendStr(buf, e.FilePath)
	buf = appendInt(buf, e.Line)
	buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(e.Confidence))
	buf = appendStr(buf, e.ConfidenceLabel)
	buf = appendStr(buf, e.Origin)
	buf = appendStr(buf, e.Tier)
	var flags byte
	if e.CrossRepo {
		flags |= 1
	}
	if e.NameOnly {
		flags |= 2
	}
	if e.Provisional {
		flags |= 4
	}
	buf = append(buf, flags)
	buf = appendStr(buf, e.Context)
	buf = appendStr(buf, e.ReturnUsage)
	buf = appendStr(buf, e.Via)
	buf = appendStr(buf, e.Alias)
	buf = appendMeta(buf, e.Meta)
	return buf
}

func decodeEdge(b []byte) (*graph.Edge, error) {
	return decodeEdgeWithMeta(b, true)
}

func decodeEdgeLight(b []byte) (*graph.Edge, error) {
	return decodeEdgeWithMeta(b, false)
}

func decodeEdgeWithMeta(b []byte, includeMeta bool) (*graph.Edge, error) {
	if len(b) < 1 || b[0] != 1 {
		return nil, fmt.Errorf("unsupported edge encoding version")
	}
	b = b[1:]
	var e graph.Edge
	var err error
	var kind string
	if e.From, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.To, b, err = readStr(b); err != nil {
		return nil, err
	}
	if kind, b, err = readStr(b); err != nil {
		return nil, err
	}
	e.Kind = graph.EdgeKind(kind)
	if e.FilePath, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Line, b, err = readInt(b); err != nil {
		return nil, err
	}
	if len(b) < 8 {
		return nil, fmt.Errorf("truncated edge confidence")
	}
	e.Confidence = math.Float64frombits(binary.LittleEndian.Uint64(b[:8]))
	b = b[8:]
	if e.ConfidenceLabel, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Origin, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Tier, b, err = readStr(b); err != nil {
		return nil, err
	}
	if len(b) < 1 {
		return nil, fmt.Errorf("truncated edge flags")
	}
	flags := b[0]
	b = b[1:]
	e.CrossRepo = (flags & 1) != 0
	e.NameOnly = (flags & 2) != 0
	e.Provisional = (flags & 4) != 0
	if e.Context, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.ReturnUsage, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Via, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Alias, b, err = readStr(b); err != nil {
		return nil, err
	}
	if includeMeta {
		if e.Meta, _, err = readMeta(b); err != nil {
			return nil, err
		}
	}
	return &e, nil
}

// encodeEdgeExtra encodes only the non-key attributes of an Edge (version 2).
// From, To, Kind, FilePath, and Line are omitted because they are already
// encoded in the primary/adjacency key.
func encodeEdgeExtra(e *graph.Edge) []byte {
	buf := make([]byte, 0, 24+len(e.ConfidenceLabel)+len(e.Origin)+len(e.Tier)+len(e.Context)+len(e.Via))
	buf = append(buf, 2) // version 2 (key-elided)
	var flags byte
	if e.CrossRepo {
		flags |= 1
	}
	if e.NameOnly {
		flags |= 2
	}
	if e.Provisional {
		flags |= 4
	}
	if e.Confidence != 0 {
		flags |= 8
	}
	if len(e.Meta) > 0 {
		flags |= 16
	}
	buf = append(buf, flags)
	if e.Confidence != 0 {
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(e.Confidence))
	}
	buf = appendStr(buf, e.ConfidenceLabel)
	buf = appendStr(buf, e.Origin)
	buf = appendStr(buf, e.Tier)
	buf = appendStr(buf, e.Context)
	buf = appendStr(buf, e.ReturnUsage)
	buf = appendStr(buf, e.Via)
	buf = appendStr(buf, e.Alias)
	if len(e.Meta) > 0 {
		buf = appendMeta(buf, e.Meta)
	}
	return buf
}

func decodeEdgeExtraWithMeta(id edgeIdentity, b []byte, includeMeta bool) (*graph.Edge, error) {
	if len(b) < 2 || b[0] != 2 {
		return nil, fmt.Errorf("unsupported compact edge encoding version")
	}
	flags := b[1]
	b = b[2:]
	e := graph.Edge{
		From:        id.From,
		To:          id.To,
		Kind:        id.Kind,
		FilePath:    id.FilePath,
		Line:        id.Line,
		CrossRepo:   (flags & 1) != 0,
		NameOnly:    (flags & 2) != 0,
		Provisional: (flags & 4) != 0,
	}
	if (flags & 8) != 0 {
		if len(b) < 8 {
			return nil, fmt.Errorf("truncated edge confidence")
		}
		e.Confidence = math.Float64frombits(binary.LittleEndian.Uint64(b[:8]))
		b = b[8:]
	}
	var err error
	if e.ConfidenceLabel, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Origin, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Tier, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Context, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.ReturnUsage, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Via, b, err = readStr(b); err != nil {
		return nil, err
	}
	if e.Alias, b, err = readStr(b); err != nil {
		return nil, err
	}
	if (flags&16) != 0 && includeMeta {
		if e.Meta, _, err = readMeta(b); err != nil {
			return nil, err
		}
	}
	return &e, nil
}
