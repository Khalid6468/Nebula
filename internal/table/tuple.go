package table

import (
	"encoding/binary"
	"fmt"
)

// TypeID identifies a column type.
type TypeID uint8

const (
	TypeInvalid TypeID = iota
	TypeInt64
	TypeBool
	TypeVarchar
)

// ColumnDef describes one column.
type ColumnDef struct {
	Name string
	Type TypeID
	Len  uint16 // max bytes for varchar; unused for fixed types
}

// Schema is an ordered list of columns.
type Schema struct {
	Columns []ColumnDef
}

func (s *Schema) NumColumns() int { return len(s.Columns) }

func (s *Schema) ColumnIndex(name string) (int, bool) {
	for i, c := range s.Columns {
		if c.Name == name {
			return i, true
		}
	}
	return -1, false
}

// Value is a runtime SQL value.
type Value struct {
	Type    TypeID
	Int64   int64
	Bool    bool
	Varchar string
	Null    bool
}

func Int64Value(v int64) Value { return Value{Type: TypeInt64, Int64: v} }
func BoolValue(v bool) Value   { return Value{Type: TypeBool, Bool: v} }
func StringValue(v string) Value {
	return Value{Type: TypeVarchar, Varchar: v}
}
func NullValue(t TypeID) Value { return Value{Type: t, Null: true} }

func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	switch v.Type {
	case TypeInt64:
		return fmt.Sprintf("%d", v.Int64)
	case TypeBool:
		return fmt.Sprintf("%v", v.Bool)
	case TypeVarchar:
		return v.Varchar
	default:
		return "?"
	}
}

func (v Value) Compare(other Value) int {
	if v.Null && other.Null {
		return 0
	}
	if v.Null {
		return -1
	}
	if other.Null {
		return 1
	}
	switch v.Type {
	case TypeInt64:
		switch {
		case v.Int64 < other.Int64:
			return -1
		case v.Int64 > other.Int64:
			return 1
		default:
			return 0
		}
	case TypeBool:
		a, b := 0, 0
		if v.Bool {
			a = 1
		}
		if other.Bool {
			b = 1
		}
		return a - b
	case TypeVarchar:
		switch {
		case v.Varchar < other.Varchar:
			return -1
		case v.Varchar > other.Varchar:
			return 1
		default:
			return 0
		}
	}
	return 0
}

// Tuple is a row of values with an optional RID filled by the heap.
type Tuple struct {
	Values []Value
	RID    struct {
		PageID uint32
		SlotID uint16
	}
}

// Serialize encodes a tuple as:
//
//	numCols:u16 | for each col: null:u8 | type-specific payload
func (t *Tuple) Serialize(schema *Schema) ([]byte, error) {
	if len(t.Values) != schema.NumColumns() {
		return nil, fmt.Errorf("tuple: value count %d != schema %d", len(t.Values), schema.NumColumns())
	}
	buf := make([]byte, 2)
	binary.LittleEndian.PutUint16(buf, uint16(len(t.Values)))
	for i, v := range t.Values {
		col := schema.Columns[i]
		if v.Null {
			buf = append(buf, 1)
			continue
		}
		buf = append(buf, 0)
		switch col.Type {
		case TypeInt64:
			tmp := make([]byte, 8)
			binary.LittleEndian.PutUint64(tmp, uint64(v.Int64))
			buf = append(buf, tmp...)
		case TypeBool:
			if v.Bool {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case TypeVarchar:
			s := []byte(v.Varchar)
			if col.Len > 0 && len(s) > int(col.Len) {
				return nil, fmt.Errorf("tuple: varchar %q exceeds max %d", v.Varchar, col.Len)
			}
			tmp := make([]byte, 2)
			binary.LittleEndian.PutUint16(tmp, uint16(len(s)))
			buf = append(buf, tmp...)
			buf = append(buf, s...)
		default:
			return nil, fmt.Errorf("tuple: unsupported type %d", col.Type)
		}
	}
	return buf, nil
}

func DeserializeTuple(schema *Schema, data []byte) (*Tuple, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("tuple: truncated header")
	}
	n := int(binary.LittleEndian.Uint16(data[0:2]))
	if n != schema.NumColumns() {
		return nil, fmt.Errorf("tuple: col count %d != schema %d", n, schema.NumColumns())
	}
	off := 2
	values := make([]Value, n)
	for i := 0; i < n; i++ {
		if off >= len(data) {
			return nil, fmt.Errorf("tuple: truncated null flag")
		}
		isnull := data[off]
		off++
		col := schema.Columns[i]
		if isnull == 1 {
			values[i] = NullValue(col.Type)
			continue
		}
		switch col.Type {
		case TypeInt64:
			if off+8 > len(data) {
				return nil, fmt.Errorf("tuple: truncated int64")
			}
			values[i] = Int64Value(int64(binary.LittleEndian.Uint64(data[off : off+8])))
			off += 8
		case TypeBool:
			if off >= len(data) {
				return nil, fmt.Errorf("tuple: truncated bool")
			}
			values[i] = BoolValue(data[off] != 0)
			off++
		case TypeVarchar:
			if off+2 > len(data) {
				return nil, fmt.Errorf("tuple: truncated varchar len")
			}
			l := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if off+l > len(data) {
				return nil, fmt.Errorf("tuple: truncated varchar")
			}
			values[i] = StringValue(string(data[off : off+l]))
			off += l
		default:
			return nil, fmt.Errorf("tuple: unsupported type %d", col.Type)
		}
	}
	return &Tuple{Values: values}, nil
}
