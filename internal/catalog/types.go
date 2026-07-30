package catalog

import (
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/table"
)

// Fixed system OIDs (never reused for user objects).
const (
	OIDClass     uint32 = 1
	OIDAttribute uint32 = 2
	OIDIndex     uint32 = 3
	FirstUserOID uint32 = 100
)

const (
	RelKindUser   int64 = 0
	RelKindSystem int64 = 1
)

// System table names.
const (
	ClassRelName = "nebula_class"
	AttrRelName  = "nebula_attribute"
	IndexRelName = "nebula_index"
)

func ClassSchema() table.Schema {
	return table.Schema{Columns: []table.ColumnDef{
		{Name: "oid", Type: table.TypeInt64},
		{Name: "name", Type: table.TypeVarchar, Len: 128},
		{Name: "first_page", Type: table.TypeInt64},
		{Name: "kind", Type: table.TypeInt64}, // RelKind*
	}}
}

func AttributeSchema() table.Schema {
	return table.Schema{Columns: []table.ColumnDef{
		{Name: "table_oid", Type: table.TypeInt64},
		{Name: "attnum", Type: table.TypeInt64},
		{Name: "name", Type: table.TypeVarchar, Len: 128},
		{Name: "type", Type: table.TypeInt64},
		{Name: "typelen", Type: table.TypeInt64},
	}}
}

func IndexSchema() table.Schema {
	return table.Schema{Columns: []table.ColumnDef{
		{Name: "oid", Type: table.TypeInt64},
		{Name: "name", Type: table.TypeVarchar, Len: 128},
		{Name: "table_oid", Type: table.TypeInt64},
		{Name: "column", Type: table.TypeVarchar, Len: 128},
		{Name: "root_page", Type: table.TypeInt64},
		{Name: "unique", Type: table.TypeBool},
	}}
}

// TableInfo describes a relation (user or system).
type TableInfo struct {
	OID       uint32
	Name      string
	Schema    table.Schema
	FirstPage common.PageID
	Kind      int64
	Indexes   []IndexInfo
}

// IndexInfo describes a secondary index.
type IndexInfo struct {
	OID      uint32
	Name     string
	TableOID uint32
	Column   string
	RootPage common.PageID
	Unique   bool
}

func typeName(t table.TypeID) string {
	switch t {
	case table.TypeInt64:
		return "INT"
	case table.TypeBool:
		return "BOOL"
	case table.TypeVarchar:
		return "VARCHAR"
	default:
		return fmt.Sprintf("TYPE(%d)", t)
	}
}
