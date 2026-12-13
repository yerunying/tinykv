package server

import (
	"context"

	"github.com/pingcap-incubator/tinykv/kv/coprocessor"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/storage/raft_storage"
	"github.com/pingcap-incubator/tinykv/kv/transaction/latches"
	"github.com/pingcap-incubator/tinykv/kv/transaction/mvcc"
	coppb "github.com/pingcap-incubator/tinykv/proto/pkg/coprocessor"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/tinykvpb"
	"github.com/pingcap/tidb/kv"
)

var _ tinykvpb.TinyKvServer = new(Server)

// Server is a TinyKV server, it 'faces outwards', sending and receiving messages from clients such as TinySQL.
type Server struct {
	storage storage.Storage

	// (Used in 4B)
	Latches *latches.Latches

	// coprocessor API handler, out of course scope
	copHandler *coprocessor.CopHandler
}

func NewServer(storage storage.Storage) *Server {
	return &Server{
		storage: storage,
		Latches: latches.NewLatches(),
	}
}

// The below functions are Server's gRPC API (implements TinyKvServer).

// Raft commands (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Raft(stream tinykvpb.TinyKv_RaftServer) error {
	return server.storage.(*raft_storage.RaftStorage).Raft(stream)
}

// Snapshot stream (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Snapshot(stream tinykvpb.TinyKv_SnapshotServer) error {
	return server.storage.(*raft_storage.RaftStorage).Snapshot(stream)
}

// Transactional API.
func (server *Server) KvGet(_ context.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
	reader, err := server.storage.Reader(req.Context) // 初始化
	if err != nil {
		// region变了（分裂/迁移），塞进响应体交给客户端重试
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			return &kvrpcpb.GetResponse{RegionError: regionErr.RequestErr}, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.Version)
	val, err := txn.GetValue(req.Key)
	if err != nil {
		// 被别人的锁挡住了：把锁的信息告诉客户端，让它去解决
		if keyErr, ok := err.(*mvcc.KeyError); ok {
			return &kvrpcpb.GetResponse{Error: &keyErr.KeyError}, nil
		}
		return nil, err
	}
	if val == nil {
		return &kvrpcpb.GetResponse{NotFound: true}, nil
	}
	return &kvrpcpb.GetResponse{Value: val}, nil
}

func (server *Server) KvPrewrite(_ context.Context, req *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error) {
	keys := make([][]byte, 0, len(req.Mutations))
	for _, m := range req.Mutations {
		keys = append(keys, m.Key)
	}

	// 先加latch：同一个server上并发的两个请求如果碰同一批key，
	// 后到的会在这里排队，避免“两个人都检查通过、然后互相覆盖”
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			return &kvrpcpb.PrewriteResponse{RegionError: regionErr.RequestErr}, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.StartVersion)

	// 第一遍：只检查，什么都不写。任何一个key冲突，整批都不上锁
	var keyErrors []*kvrpcpb.KeyError
	for _, m := range req.Mutations {
		lock, err := txn.GetLock(m.Key) // 锁冲突：别人正在写
		if err != nil {
			return nil, err
		}
		if lock != nil {
			if lock.Ts == txn.StartTS { // 这是自己锁的
				continue
			}
			keyErrors = append(keyErrors, &kvrpcpb.KeyError{Locked: lock.Info(m.Key)})
			continue
		}

		_, ts, err := txn.MostRecentWrite(m.Key) // 写冲突：有人在我开始之后提交过这个key
		if err != nil {
			return nil, err
		}
		if ts >= txn.StartTS {
			keyErrors = append(keyErrors, &kvrpcpb.KeyError{
				Conflict: &kvrpcpb.WriteConflict{
					StartTs:    txn.StartTS,
					ConflictTs: ts,
					Key:        m.Key,
				},
			})
		}
	}
	if len(keyErrors) > 0 {
		return &kvrpcpb.PrewriteResponse{Errors: keyErrors}, nil
	}

	// 第二遍：检查全过了，才真正写
	for _, m := range req.Mutations {
		switch m.Op {
		case kvrpcpb.Op_Put:
			txn.PutValue(m.Key, m.Value)
		case kvrpcpb.Op_Del:
			txn.DeleteValue(m.Key)
		}
		txn.PutLock(m.Key, &mvcc.Lock{ // 无条件执行
			Primary: req.PrimaryLock,
			Ts:      txn.StartTS,
			Ttl:     req.LockTtl,
			Kind:    mvcc.WriteKindFromProto(m.Op),
		})
	}

	server.Latches.Validate(txn, keys)

	err = server.storage.Write(req.Context, txn.Writes())
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			return &kvrpcpb.PrewriteResponse{RegionError: regionErr.RequestErr}, nil
		}
		return nil, err
	}
	return &kvrpcpb.PrewriteResponse{}, nil
}

func (server *Server) KvCommit(_ context.Context, req *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error) {
	// 和prewrite一样：先latch，再读，保证“检查+写入”不被并发打断
	server.Latches.WaitForLatches(req.Keys)
	defer server.Latches.ReleaseLatches(req.Keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			return &kvrpcpb.CommitResponse{RegionError: regionErr.RequestErr}, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.StartVersion)

	for _, key := range req.Keys {
		lock, err := txn.GetLock(key)
		if err != nil {
			return nil, err
		}

		if lock == nil {
			// 锁不在了：可能已经提交过（重复请求），也可能被回滚了
			// 去write CF里找本事务留下的记录来判断
			write, _, err := txn.CurrentWrite(key)
			if err != nil {
				return nil, err
			}
			if write != nil && write.Kind == mvcc.WriteKindRollback {
				return &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{
					Abort: "transaction has been rolled back",
				}}, nil
			}
			// 已经提交过（幂等）或根本没prewrite过，无需处理
			continue
		}

		if lock.Ts != txn.StartTS {
			// 被别的事务锁着，等它解决后再重试
			return &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{
				Retryable: "the key is locked by another transaction",
			}}, nil
		}

		// 提交：留下提交记录+拆掉锁
		txn.PutWrite(key, req.CommitVersion, &mvcc.Write{
			StartTS: txn.StartTS,
			Kind:    lock.Kind,
		})
		txn.DeleteLock(key)
	}

	server.Latches.Validate(txn, req.Keys)

	err = server.storage.Write(req.Context, txn.Writes())
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			return &kvrpcpb.CommitResponse{RegionError: regionErr.RequestErr}, nil
		}
		return nil, err
	}
	return &kvrpcpb.CommitResponse{}, nil
}

func (server *Server) KvScan(_ context.Context, req *kvrpcpb.ScanRequest) (*kvrpcpb.ScanResponse, error) {
	// Your Code Here (4C).
	return nil, nil
}

func (server *Server) KvCheckTxnStatus(_ context.Context, req *kvrpcpb.CheckTxnStatusRequest) (*kvrpcpb.CheckTxnStatusResponse, error) {
	// Your Code Here (4C).
	return nil, nil
}

func (server *Server) KvBatchRollback(_ context.Context, req *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error) {
	// Your Code Here (4C).
	return nil, nil
}

func (server *Server) KvResolveLock(_ context.Context, req *kvrpcpb.ResolveLockRequest) (*kvrpcpb.ResolveLockResponse, error) {
	// Your Code Here (4C).
	return nil, nil
}

// SQL push down commands.
func (server *Server) Coprocessor(_ context.Context, req *coppb.Request) (*coppb.Response, error) {
	resp := new(coppb.Response)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			resp.RegionError = regionErr.RequestErr
			return resp, nil
		}
		return nil, err
	}
	switch req.Tp {
	case kv.ReqTypeDAG:
		return server.copHandler.HandleCopDAGRequest(reader, req), nil
	case kv.ReqTypeAnalyze:
		return server.copHandler.HandleCopAnalyzeRequest(reader, req), nil
	}
	return nil, nil
}
