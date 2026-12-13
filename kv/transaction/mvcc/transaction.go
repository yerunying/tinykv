package mvcc

import (
	"bytes"
	"encoding/binary"

	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/codec"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
	"github.com/pingcap-incubator/tinykv/scheduler/pkg/tsoutil"
)

// KeyError is a wrapper type so we can implement the `error` interface.
type KeyError struct {
	kvrpcpb.KeyError
}

func (ke *KeyError) Error() string {
	return ke.String()
}

// MvccTxn groups together writes as part of a single transaction. It also provides an abstraction over low-level
// storage, lowering the concepts of timestamps, writes, and locks into plain keys and values.
type MvccTxn struct {
	StartTS uint64
	Reader  storage.StorageReader
	writes  []storage.Modify
}

func NewMvccTxn(reader storage.StorageReader, startTs uint64) *MvccTxn {
	return &MvccTxn{
		Reader:  reader,
		StartTS: startTs,
	}
}

// Writes returns all changes added to this transaction.
func (txn *MvccTxn) Writes() []storage.Modify {
	return txn.writes
}

// PutWrite records a write at key and ts.
// 往“提交目录”里记录
func (txn *MvccTxn) PutWrite(key []byte, ts uint64, write *Write) {
	txn.writes = append(txn.writes, storage.Modify{Data: storage.Put{
		Key:   EncodeKey(key, ts), // ts: 什么时候开始生效
		Value: write.ToBytes(),
		Cf:    engine_util.CfWrite, // 前缀
	}})
}

// GetLock returns a lock if key is locked. It will return (nil, nil) if there is no lock on key, and (nil, err)
// if an error occurs during lookup.
func (txn *MvccTxn) GetLock(key []byte) (*Lock, error) {
	val, err := txn.Reader.GetCF(engine_util.CfLock, key)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return ParseLock(val)
}

// PutLock adds a key/lock to this transaction.
// 给一个key上锁，比如读者无法读写lock.Ts<=自己StartTS的key存储的值
func (txn *MvccTxn) PutLock(key []byte, lock *Lock) {
	txn.writes = append(txn.writes, storage.Modify{Data: storage.Put{
		Key:   key,
		Value: lock.ToBytes(),
		Cf:    engine_util.CfLock,
	}})
}

// DeleteLock adds a delete lock to this transaction.
// 把PutLock上的锁delete掉，别人可以来读写了
func (txn *MvccTxn) DeleteLock(key []byte) {
	txn.writes = append(txn.writes, storage.Modify{Data: storage.Delete{
		Key: key,
		Cf:  engine_util.CfLock,
	}})
}

// GetValue finds the value for key, valid at the start timestamp of this transaction.
// I.e., the most recent value committed before the start of this transaction.
// 翻目录
func (txn *MvccTxn) GetValue(key []byte) ([]byte, error) {
	// 有人正在写这个key吗？比我“老”（或同龄）的锁会挡住我，
	// 比我“年轻”的事务不影响我的快照
	lock, err := txn.GetLock(key)
	if err != nil {
		return nil, err
	}
	if lock != nil && lock.Ts <= txn.StartTS { // 被拦住了
		return nil, &KeyError{KeyError: kvrpcpb.KeyError{Locked: lock.Info(key)}}
	}

	iter := txn.Reader.IterCF(engine_util.CfWrite)
	defer iter.Close()

	// 从StartTS的位置开始，往后扫到的都是commitTS<=StartTS的记录，且按commitTS从大到小
	iter.Seek(EncodeKey(key, txn.StartTS)) // Seek只保证定位的(key, ts)在>=给定位置的第一条，不一定就是要的key
	for ; iter.Valid(); iter.Next() {
		item := iter.Item()
		if !bytes.Equal(DecodeUserKey(item.Key()), key) { // key不符合，说明后面没有符合的了
			break
		}
		val, err := item.Value()
		if err != nil {
			return nil, err
		}
		write, err := ParseWrite(val) // 反序列化为结构体
		if err != nil {
			return nil, err
		}
		switch write.Kind {
		case WriteKindPut: // 目录说“这一版有效”，去default CF取内容
			return txn.Reader.GetCF(engine_util.CfDefault, EncodeKey(key, write.StartTS))
		case WriteKindDelete: // 最近的操作是删除，读不到了
			return nil, nil
		}
		// WriteKindRollback：这个事务没成功，继续往前找更老的版本
	}
	return nil, nil
}

// PutValue adds a key/value write to this transaction.
// 和PutWrite的区别：一个写“目录”，一个真正写内容
// 读者读取时先翻目录找到对应版本，再去内容区(default)取对应的值
func (txn *MvccTxn) PutValue(key []byte, value []byte) {
	txn.writes = append(txn.writes, storage.Modify{Data: storage.Put{
		Key:   EncodeKey(key, txn.StartTS),
		Value: value,
		Cf:    engine_util.CfDefault,
	}})
}

// DeleteValue removes a key/value pair in this transaction.
func (txn *MvccTxn) DeleteValue(key []byte) {
	txn.writes = append(txn.writes, storage.Modify{Data: storage.Delete{
		Key: EncodeKey(key, txn.StartTS),
		Cf:  engine_util.CfDefault,
	}})
}

// CurrentWrite searches for a write with this transaction's start timestamp. It returns a Write from the DB and that
// write's commit timestamp, or an error.
// 查找一个特定key上是不是已经有我自己(StartTS=S)写下的结果了
func (txn *MvccTxn) CurrentWrite(key []byte) (*Write, uint64, error) {
	iter := txn.Reader.IterCF(engine_util.CfWrite)
	defer iter.Close()

	iter.Seek(EncodeKey(key, TsMax))
	for ; iter.Valid(); iter.Next() {
		item := iter.Item()
		if !bytes.Equal(DecodeUserKey(item.Key()), key) {
			break
		}
		val, err := item.Value()
		if err != nil {
			return nil, 0, err
		}
		write, err := ParseWrite(val)
		if err != nil {
			return nil, 0, err
		}
		// 找的是“本事务写的”那条：Write.StartTS等于我的StartTS
		if write.StartTS == txn.StartTS {
			return write, decodeTimestamp(item.Key()), nil
		}
	}
	return nil, 0, nil
}

// MostRecentWrite finds the most recent write with the given key. It returns a Write from the DB and that
// write's commit timestamp, or an error.
func (txn *MvccTxn) MostRecentWrite(key []byte) (*Write, uint64, error) {
	iter := txn.Reader.IterCF(engine_util.CfWrite)
	defer iter.Close()

	// 时间戳按倒序编码，所以EncodeKey(key, TsMax)是这个key最早的位置
	iter.Seek(EncodeKey(key, TsMax))
	if !iter.Valid() {
		return nil, 0, nil
	}
	item := iter.Item()
	// 扫到的可能已经是下一个用户key了
	if !bytes.Equal(DecodeUserKey(item.Key()), key) {
		return nil, 0, nil
	}
	val, err := item.Value()
	if err != nil {
		return nil, 0, err
	}
	write, err := ParseWrite(val)
	if err != nil {
		return nil, 0, err
	}
	return write, decodeTimestamp(item.Key()), nil
}

// EncodeKey encodes a user key and appends an encoded timestamp to a key. Keys and timestamps are encoded so that
// timestamped keys are sorted first by key (ascending), then by timestamp (descending). The encoding is based on
// https://github.com/facebook/mysql-5.6/wiki/MyRocks-record-format#memcomparable-format.
func EncodeKey(key []byte, ts uint64) []byte {
	encodedKey := codec.EncodeBytes(key)
	newKey := append(encodedKey, make([]byte, 8)...)
	binary.BigEndian.PutUint64(newKey[len(encodedKey):], ^ts)
	return newKey
}

// DecodeUserKey takes a key + timestamp and returns the key part.
func DecodeUserKey(key []byte) []byte {
	_, userKey, err := codec.DecodeBytes(key)
	if err != nil {
		panic(err)
	}
	return userKey
}

// decodeTimestamp takes a key + timestamp and returns the timestamp part.
func decodeTimestamp(key []byte) uint64 {
	left, _, err := codec.DecodeBytes(key)
	if err != nil {
		panic(err)
	}
	return ^binary.BigEndian.Uint64(left)
}

// PhysicalTime returns the physical time part of the timestamp.
func PhysicalTime(ts uint64) uint64 {
	return ts >> tsoutil.PhysicalShiftBits
}
