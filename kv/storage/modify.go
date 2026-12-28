package storage

import (
	"fmt"

	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
)

// Modify is a single modification to TinyKV's underlying storage.
type Modify struct {
	Data interface{}
}

type Put struct {
	Key   []byte
	Value []byte
	Cf    string
}

type Delete struct {
	Key []byte
	Cf  string
}

func (m *Modify) Key() []byte {
	switch m.Data.(type) {
	case Put:
		return m.Data.(Put).Key
	case Delete:
		return m.Data.(Delete).Key
	}
	return nil
}

func (m *Modify) Value() []byte {
	if putData, ok := m.Data.(Put); ok {
		return putData.Value
	}

	return nil
}

func (m *Modify) Cf() string {
	switch m.Data.(type) {
	case Put:
		return m.Data.(Put).Cf
	case Delete:
		return m.Data.(Delete).Cf
	}
	return ""
}

func validCF(cf string) bool {
	for _, known := range engine_util.CFs {
		if cf == known {
			return true
		}
	}
	return false
}

// Validate checks that this modification has a supported type and column
// family before any storage applies a batch.
func (m Modify) Validate() error {
	switch data := m.Data.(type) {
	case Put:
		if !validCF(data.Cf) {
			return fmt.Errorf("unsupported column family %q for modify type %T", data.Cf, data)
		}
	case Delete:
		if !validCF(data.Cf) {
			return fmt.Errorf("unsupported column family %q for modify type %T", data.Cf, data)
		}
	default:
		return fmt.Errorf("unsupported modify type %T for column family %q", m.Data, m.Cf())
	}
	return nil
}
