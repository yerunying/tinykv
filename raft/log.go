// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"

// RaftLog manage the log entries, its struct look like:
//
//  snapshot/first.....applied....committed....stabled.....last
//  --------|------------------------------------------------|
//                            log entries
//
// for simplify the RaftLog implement should manage all log entries
// that not truncated
type RaftLog struct {
	// storage contains all stable entries since the last snapshot.
	storage Storage

	// committed is the highest log position that is known to be in
	// stable storage on a quorum of nodes.
	committed uint64

	// applied is the highest log position that the application has
	// been instructed to apply to its state machine.
	// Invariant: applied <= committed
	applied uint64

	// log entries with index <= stabled are persisted to storage.
	// It is used to record the logs that are not persisted by storage yet.
	// Everytime handling `Ready`, the unstabled logs will be included.
	stabled uint64

	// all entries that have not yet compact.
	entries []pb.Entry

	// the incoming unstable snapshot, if any.
	// (Used in 2C)
	pendingSnapshot *pb.Snapshot

	// Your Data Here (2A).
}

// newLog returns log using the given storage. It recovers the log
// to the state that it just commits and applies the latest snapshot.
func newLog(storage Storage) *RaftLog {
	// FirstIndex和LastIndex是日志的序号，标识一条日志的“位置”
	// FirstIndex是“已压缩”（内容已删，只能看快照）的后一位
	// LastIndex是storage里的最大index，也是“已持久化”（落到storage本地磁盘）的最后一个日志的编号
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		panic(err)
	}
	// committed是“提交”，集群中Leader负责将日志commit到所有机器中待执行，机器收到后要ACK
	// applied是“执行”，就是机器自己已经执行完了这条日志
	l := &RaftLog{
		storage:   storage,
		committed: firstIndex - 1, // 最高的被集群中多数派确认的index
		applied:   firstIndex - 1, // 最高的已经应用到状态机（状态机可以理解为日志的执行过程）的index
		stabled:   lastIndex,      // 最高的已持久化到本地的index
	}
	// entries存"尚未压缩的全部条目"，包括已经在storage里的那些
	if firstIndex <= lastIndex {
		ents, err := storage.Entries(firstIndex, lastIndex+1)
		if err != nil {
			panic(err)
		}
		l.entries = ents
	}
	return l
}

// We need to compact the log entries in some point of time like
// storage compact stabled log entries prevent the log entries
// grow unlimitedly in memory
// 磁盘上的日志被GC删掉后，maybeCompact()让内存里的副本和跟着删掉
func (l *RaftLog) maybeCompact() {
	if len(l.entries) == 0 {
		return
	}
	// storage被压缩后，FirstIndex会前进，内存里比它更早的条目就没用了
	first, err := l.storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	base := l.entries[0].Index
	if first <= base {
		return
	}
	off := first - base
	if off >= uint64(len(l.entries)) {
		l.entries = nil
		return
	}
	l.entries = l.entries[off:]
}

// allEntries return all the entries not compacted.
// note, exclude any dummy entries from the return value.
// note, this is one of the test stub functions you need to implement.
func (l *RaftLog) allEntries() []pb.Entry {
	first := l.firstIndex()
	last := l.LastIndex()
	if first > last {
		return nil
	}
	return l.slice(first, last+1)
}

// unstableEntries return all the unstable entries
func (l *RaftLog) unstableEntries() []pb.Entry {
	if len(l.entries) == 0 {
		return nil
	}
	base := l.entries[0].Index

	// 跳过index<=stabled的部分，剩下的都还没落盘。
	off := 0
	if l.stabled >= base {
		off = int(l.stabled - base + 1)
	}
	if off > len(l.entries) {
		off = len(l.entries)
	}
	return l.entries[off:]
}

// nextEnts returns all the committed but not applied entries
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	// 左开右闭：(applied, committed]
	off := max(l.applied+1, l.firstIndex())
	if off > l.committed {
		return nil
	}
	return l.slice(off, l.committed+1)
}

// LastIndex return the last index of the log entries
func (l *RaftLog) LastIndex() uint64 {
	// 两种情况：
	// 内存里有日志条目（指还未持久化到storage里的entries），则取entries的最后一个编号
	if len(l.entries) > 0 {
		return l.entries[len(l.entries)-1].Index
	}
	// 收到快照后entries被清空，此时“最后一条”就是快照的位置
	if l.pendingSnapshot != nil {
		return l.pendingSnapshot.Metadata.Index
	}
	// 内存为空，则看storage就行！
	last, err := l.storage.LastIndex()
	if err != nil {
		panic(err)
	}
	return last
}

// firstIndex returns the index of the first entry that is still readable.
// Anything before it has been discarded and only survives inside a snapshot.
func (l *RaftLog) firstIndex() uint64 {
	// 两种情况：
	// 收到快照后，直接跳到快照末尾的index+1
	if l.pendingSnapshot != nil {
		return l.pendingSnapshot.Metadata.Index + 1
	}
	// 否则直接取storage的左端点
	first, err := l.storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	return first
}

// slice returns the entries in [lo, hi). Entries below the first in-memory one
// are read from storage, the rest come from l.entries.
func (l *RaftLog) slice(lo, hi uint64) []pb.Entry {
	if lo >= hi {
		return nil
	}

	var ents []pb.Entry

	// 计算storage的右边界
	storageHi := hi
	if len(l.entries) > 0 && storageHi > l.entries[0].Index {
		storageHi = l.entries[0].Index
	}
	// 从storage里取前半段
	if lo < storageHi {
		sents, err := l.storage.Entries(lo, storageHi)
		if err != nil {
			panic(err)
		}
		ents = append(ents, sents...)
	}

	// 再考虑内存里的后半段
	if len(l.entries) > 0 {
		base := l.entries[0].Index
		// 计算内存里的左边界
		memLo := lo
		if memLo < base {
			memLo = base
		}
		// 取后半段
		if memLo < hi {
			ents = append(ents, l.entries[memLo-base:hi-base]...)
		}
	}

	return ents
}

// Term return the term of the entry in the given index
// 返回编号为i的日志被Leader创建时的term（时间片号码）
// 什么作用？由(index, term)唯一锚定一条日志，从而检测日志分叉：不同节点在同一个index上,存了不同的日志（term不同）
func (l *RaftLog) Term(i uint64) (uint64, error) {
	dummyIndex := l.firstIndex() - 1 // dummyIndex是压缩点
	// 越界直接返回0（真实的条目term不可能为0）
	if i < dummyIndex || i > l.LastIndex() {
		return 0, nil
	}

	// 2C: 收到包含i号日志的快照但还没落盘时，快照最后一跳的term由快照自己带着
	if l.pendingSnapshot != nil && i == l.pendingSnapshot.Metadata.Index {
		return l.pendingSnapshot.Metadata.Term, nil
	}

	// 内存里的条目优先（它可能覆盖了 storage 里的旧内容）。
	if len(l.entries) > 0 && i >= l.entries[0].Index {
		return l.entries[i-l.entries[0].Index].Term, nil // i-l.entries[0].Index把日志序号转为数组下标
	}

	// 最后才去storage取
	return l.storage.Term(i)
}
