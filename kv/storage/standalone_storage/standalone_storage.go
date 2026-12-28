package standalone_storage

import (
	"github.com/Connor1996/badger"
	"github.com/Tuhin-SnapD/tessera/kv/config"
	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
)

// StandAloneStorage is an implementation of `Storage` for a single-node TinyKV instance. It does not
// communicate with other nodes and all data is stored locally.
type StandAloneStorage struct {
	engines *engine_util.Engines
}

func NewStandAloneStorage(conf *config.Config) (*StandAloneStorage, error) {
	kvDB, err := engine_util.CreateDB(conf.DBPath, false)
	if err != nil {
		return nil, err
	}
	return &StandAloneStorage{
		engines: engine_util.NewEngines(kvDB, nil, conf.DBPath, ""),
	}, nil
}

func (s *StandAloneStorage) Start() error {
	return nil
}

func (s *StandAloneStorage) Stop() error {
	return s.engines.Close()
}

func (s *StandAloneStorage) Reader(ctx *kvrpcpb.Context) (storage.StorageReader, error) {
	return &standAloneReader{txn: s.engines.Kv.NewTransaction(false)}, nil
}

func (s *StandAloneStorage) Write(ctx *kvrpcpb.Context, batch []storage.Modify) error {
	for _, m := range batch {
		if err := m.Validate(); err != nil {
			return err
		}
	}
	wb := new(engine_util.WriteBatch)
	for _, m := range batch {
		switch data := m.Data.(type) {
		case storage.Put:
			wb.SetCF(data.Cf, data.Key, data.Value)
		case storage.Delete:
			wb.DeleteCF(data.Cf, data.Key)
		}
	}
	return s.engines.WriteKV(wb)
}

// standAloneReader reads from one badger transaction, which gives a stable
// view of the store for as long as it is open.
type standAloneReader struct {
	txn *badger.Txn
}

func (r *standAloneReader) GetCF(cf string, key []byte) ([]byte, error) {
	val, err := engine_util.GetCFFromTxn(r.txn, cf, key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	return val, err
}

func (r *standAloneReader) IterCF(cf string) engine_util.DBIterator {
	return engine_util.NewCFIterator(cf, r.txn)
}

func (r *standAloneReader) Close() {
	r.txn.Discard()
}
