package standalone_storage

import (
	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/config"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// StandAloneStorage is an implementation of `Storage` for a single-node TinyKV instance. It does not
// communicate with other nodes and all data is stored locally.
type StandAloneStorage struct {
	// Your Data Here (1).
	db *badger.DB
}

func NewStandAloneStorage(conf *config.Config) *StandAloneStorage {
	db := engine_util.CreateDB(conf.DBPath, false)
	return &StandAloneStorage{db: db}
}

func (s *StandAloneStorage) Start() error {
	// Your Code Here (1).
	return nil
}

func (s *StandAloneStorage) Stop() error {
	// Your Code Here (1).
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *StandAloneStorage) Reader(ctx *kvrpcpb.Context) (storage.StorageReader, error) {
	// Your Code Here (1).
	// 类型storage.StorageReader的一个具体实例：StandAloneReader
	return &StandAloneReader{txn: s.db.NewTransaction(false)}, nil
}

type StandAloneReader struct {
	// txn中包含：
	// 快照时间戳：决定“能读取到哪些版本”，保证事务的隔离性
	// 指向底层数据库（存储数据实体）的指针
	// 防回收凭证：防止需要的旧版本被删除
	txn *badger.Txn
}

func (r *StandAloneReader) GetCF(cf string, key []byte) ([]byte, error) {
	// GetCF只读取一个数据，由特定key标识
	// 串联起上层和底层实现
	val, err := engine_util.GetCFFromTxn(r.txn, cf, key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	return val, err
}

func (r *StandAloneReader) IterCF(cf string) engine_util.DBIterator {
	// IterCF不读任何数据，只是造一个迭代器对象
	// 想要读取“一连串数据”？逻辑在调用方那里：先Seek定位起点，再读取后n个数据
	// 串联起上层和底层实现
	return engine_util.NewCFIterator(cf, r.txn)
}

func (r *StandAloneReader) Close() {
	// 看看能不能回收旧版本
	// 为什么会有不能回收的情况？比如有readTs=100的txn，则commitTs<=99的版本不能丢弃
	// 串联起上层和底层实现
	r.txn.Discard()
}

func (s *StandAloneStorage) Write(ctx *kvrpcpb.Context, batch []storage.Modify) error {
	// 新建一个“操作缓存”，负责缓存这一批次的操作，最后统一落回数据库
	wb := new(engine_util.WriteBatch)
	for _, m := range batch {
		// 攒批写而非逐条写，for循环完后才真正update
		switch data := m.Data.(type) {
		case storage.Put:
			wb.SetCF(data.Cf, data.Key, data.Value)
		case storage.Delete:
			wb.DeleteCF(data.Cf, data.Key)
		}
	}
	// 触发update
	return wb.WriteToDB(s.db)
}
