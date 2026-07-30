package index

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/page"
)

// EntryDump is one key→pointer mapping inside a B+Tree node.
type EntryDump struct {
	Pos        int
	KeyHex     string
	KeyPretty  string
	Child      common.PageID // internal only
	RIDPage    common.PageID // leaf only
	RIDSlot    uint16        // leaf only
}

// NodeDump is a snapshot of one B+Tree page.
type NodeDump struct {
	PageID   common.PageID
	Level    int // 0 = leaf level in our BFS (root has highest level)
	Depth    int // distance from root (0 = root)
	Leaf     bool
	NumKeys  uint16
	Parent   common.PageID
	NextLeaf common.PageID
	Leftmost common.PageID
	Entries  []EntryDump
}

// TreeDump is a full index tree snapshot.
type TreeDump struct {
	Root   common.PageID
	Unique bool
	Height int // number of levels (1 = root is leaf)
	Nodes  []NodeDump
}

// FormatKey renders an encoded index key for humans.
func FormatKey(key []byte) string {
	if len(key) == 0 {
		return "<empty>"
	}
	switch key[0] {
	case 0:
		return "NULL"
	case 1:
		if len(key) < 9 {
			return "INT?"
		}
		u := binary.BigEndian.Uint64(key[1:9]) ^ 0x8000000000000000
		return fmt.Sprintf("%d", int64(u))
	case 2:
		if len(key) < 2 {
			return "BOOL?"
		}
		if key[1] != 0 {
			return "true"
		}
		return "false"
	case 3:
		return fmt.Sprintf("%q", string(key[1:]))
	default:
		return "0x" + hex.EncodeToString(key)
	}
}

// InspectNode dumps one B+Tree page from raw bytes.
func InspectNode(pageID common.PageID, data []byte, depth int) NodeDump {
	n := NodeDump{
		PageID:  pageID,
		Depth:   depth,
		Leaf:    isLeaf(data),
		NumKeys: getNumKeys(data),
		Parent:  getParent(data),
	}
	if !page.HasMagic(data) {
		return n
	}
	if n.Leaf {
		n.NextLeaf = getNextLeaf(data)
		for i, e := range leafEntries(data) {
			n.Entries = append(n.Entries, EntryDump{
				Pos:       i,
				KeyHex:    hex.EncodeToString(e.key),
				KeyPretty: FormatKey(e.key),
				RIDPage:   e.rid.PageID,
				RIDSlot:   e.rid.SlotID,
			})
		}
	} else if page.Kind(data) == page.KindBTreeInternal {
		n.Leftmost = getLeftmostChild(data)
		for i, e := range internalEntries(data) {
			n.Entries = append(n.Entries, EntryDump{
				Pos:       i,
				KeyHex:    hex.EncodeToString(e.key),
				KeyPretty: FormatKey(e.key),
				Child:     e.child,
			})
		}
	}
	return n
}

// InspectTree walks the B+Tree from root (BFS) and returns every node.
func InspectTree(bpm *buffer.BufferPoolManager, root common.PageID, unique bool) (*TreeDump, error) {
	out := &TreeDump{Root: root, Unique: unique}
	if root == common.InvalidPageID {
		return out, nil
	}

	type item struct {
		id    common.PageID
		depth int
	}
	queue := []item{{root, 0}}
	seen := map[common.PageID]bool{root: true}
	maxDepth := 0

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.depth > maxDepth {
			maxDepth = cur.depth
		}
		p, err := bpm.FetchPage(cur.id)
		if err != nil {
			return nil, fmt.Errorf("btree inspect page %d: %w", cur.id, err)
		}
		p.RLatch()
		data := append([]byte(nil), p.Data...)
		p.RUnlatch()
		_ = bpm.UnpinPage(cur.id, false)

		nd := InspectNode(cur.id, data, cur.depth)
		out.Nodes = append(out.Nodes, nd)

		if !nd.Leaf {
			children := []common.PageID{nd.Leftmost}
			for _, e := range nd.Entries {
				children = append(children, e.Child)
			}
			for _, cid := range children {
				if cid == common.InvalidPageID || seen[cid] {
					continue
				}
				seen[cid] = true
				queue = append(queue, item{cid, cur.depth + 1})
			}
		}
	}

	out.Height = maxDepth + 1
	// Annotate level from leaf: leaf depth == maxDepth → level 0
	for i := range out.Nodes {
		out.Nodes[i].Level = maxDepth - out.Nodes[i].Depth
	}
	return out, nil
}
