package mvcc

import (
	"bytes"

	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// Scanner is used for reading multiple sequential key/value pairs from the storage layer. It is aware of the implementation
// of the storage layer and returns results suitable for users.
// Invariant: either the scanner is finished and cannot be used, or it is ready to return a value immediately.
type Scanner struct {
	// 沿着write CF走的游标
	iter engine_util.DBIterator
	// 事务上下文（提供StartTS和读default CF的能力）
	txn *MvccTxn
	// 上一个处理过的用户key：这个key剩下的版本都直接跳过
	currentKey []byte
}

// NewScanner creates a new scanner ready to read from the snapshot in txn.
func NewScanner(startKey []byte, txn *MvccTxn) *Scanner {
	iter := txn.Reader.IterCF(engine_util.CfWrite)
	iter.Seek(EncodeKey(startKey, TsMax))

	return &Scanner{
		iter: iter,
		txn:  txn,
	}
}

func (scan *Scanner) Close() {
	scan.iter.Close()
}

// Next returns the next key/value pair from the scanner. If the scanner is exhausted, then it will return `nil, nil, nil`.
func (scan *Scanner) Next() ([]byte, []byte, error) {
	for scan.iter.Valid() {
		userKey := DecodeUserKey(scan.iter.Item().Key())

		// 这个key的版本已经处理过了，剩下的（更旧的）都跳过
		if scan.currentKey != nil && bytes.Equal(userKey, scan.currentKey) {
			scan.iter.Next()
			continue
		}
		// item.Key()指向内部缓冲区，Next()之后会失效，必须拷贝
		scan.currentKey = append([]byte(nil), userKey...)

		// 和GetValue一样：比我“老”的锁会挡住这次读
		lock, err := scan.txn.GetLock(userKey)
		if err != nil {
			return nil, nil, err
		}
		if lock != nil && lock.Ts <= scan.txn.StartTS {
			return userKey, nil, &KeyError{KeyError: kvrpcpb.KeyError{Locked: lock.Info(userKey)}}
		}

		key, value, err := scan.seekVisible(userKey)
		if err != nil {
			return nil, nil, err
		}
		if key != nil {
			return key, value, nil
		}
	}
	return nil, nil, nil
}

// seekVisible在当前用户key的各个版本里，找StartTS时刻可见的那一版
// 找到Put就返回值；Delete表示这个key不可见；Rollback跳过
func (scan *Scanner) seekVisible(userKey []byte) ([]byte, []byte, error) {
	for ; scan.iter.Valid(); scan.iter.Next() {
		item := scan.iter.Item()
		// 已经走出这个用户key了
		if !bytes.Equal(DecodeUserKey(item.Key()), userKey) {
			return nil, nil, nil
		}
		// 提交在我开始之后 → 我看不到
		if decodeTimestamp(item.Key()) > scan.txn.StartTS {
			continue
		}

		raw, err := item.Value()
		if err != nil {
			return nil, nil, err
		}
		write, err := ParseWrite(raw)
		if err != nil {
			return nil, nil, err
		}

		switch write.Kind {
		case WriteKindRollback: // 这次事务没成功，继续找更老的版本
			continue
		case WriteKindDelete: // 最近的可见操作是删除 → 这个key不存在
			return nil, nil, nil
		case WriteKindPut:
			value, err := scan.txn.Reader.GetCF(engine_util.CfDefault, EncodeKey(userKey, write.StartTS))
			if err != nil {
				return nil, nil, err
			}
			return userKey, value, nil
		}
	}
	return nil, nil, nil
}
