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

import (
	"errors"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// ErrStepLocalMsg is returned when try to step a local raft message
var ErrStepLocalMsg = errors.New("raft: cannot step raft local message")

// ErrStepPeerNotFound is returned when try to step a response message
// but there is no peer found in raft.Prs for that node.
var ErrStepPeerNotFound = errors.New("raft: cannot step as peer not found")

// SoftState provides state that is volatile and does not need to be persisted to the WAL.
type SoftState struct {
	Lead      uint64
	RaftState StateType
}

// Ready encapsulates the entries and messages that are ready to read,
// be saved to stable storage, committed or sent to other peers.
// All fields in Ready are read-only.
type Ready struct {
	// The current volatile state of a Node.
	// SoftState will be nil if there is no update.
	// It is not required to consume or store SoftState.
	*SoftState

	// The current state of a Node to be saved to stable storage BEFORE
	// Messages are sent.
	// HardState will be equal to empty state if there is no update.
	pb.HardState

	// Entries specifies entries to be saved to stable storage BEFORE
	// Messages are sent.
	Entries []pb.Entry

	// Snapshot specifies the snapshot to be saved to stable storage.
	Snapshot pb.Snapshot

	// CommittedEntries specifies entries to be committed to a
	// store/state-machine. These have previously been committed to stable
	// store.
	CommittedEntries []pb.Entry

	// Messages specifies outbound messages to be sent AFTER Entries are
	// committed to stable storage.
	// If it contains a MessageType_MsgSnapshot message, the application MUST report back to raft
	// when the snapshot has been received or has failed by calling ReportSnapshot.
	Messages []pb.Message
}

// RawNode is a wrapper of Raft.
// RawNode是一个Raft实例！也就是集群里的一个成员！！！
type RawNode struct {
	Raft *Raft
	// 上一次交给上层的状态，用来判断这次是否有“变化”需要上报：
	prevSoftSt *SoftState // 易失状态：lead（当前leader的节点ID）/自己的角色身份
	prevHardSt pb.HardState // 持久状态：term/vote/commit
}

// NewRawNode returns a new RawNode given configuration and a list of raft peers.
func NewRawNode(config *Config) (*RawNode, error) {
	r := newRaft(config)
	rn := &RawNode{Raft: r}
	// 记住初始状态，这样第一次Ready不会重复上报SoftState/HardState
	rn.prevSoftSt = rn.softState()
	rn.prevHardSt = rn.hardState()
	return rn, nil
}

// softState取当前易失状态
func (rn *RawNode) softState() *SoftState {
	return &SoftState{Lead: rn.Raft.Lead, RaftState: rn.Raft.State}
}

// hardState取当前必须持久化的状态
func (rn *RawNode) hardState() pb.HardState {
	return pb.HardState{
		Term:   rn.Raft.Term,
		Vote:   rn.Raft.Vote,
		Commit: rn.Raft.RaftLog.committed,
	}
}

// Tick advances the internal logical clock by a single tick.
func (rn *RawNode) Tick() {
	rn.Raft.tick()
}

// Campaign causes this RawNode to transition to candidate state.
func (rn *RawNode) Campaign() error {
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgHup,
	})
}

// Propose proposes data be appended to the raft log.
func (rn *RawNode) Propose(data []byte) error {
	ent := pb.Entry{Data: data}
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		From:    rn.Raft.id,
		Entries: []*pb.Entry{&ent}})
}

// ProposeConfChange proposes a config change.
func (rn *RawNode) ProposeConfChange(cc pb.ConfChange) error {
	data, err := cc.Marshal()
	if err != nil {
		return err
	}
	ent := pb.Entry{EntryType: pb.EntryType_EntryConfChange, Data: data}
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		Entries: []*pb.Entry{&ent},
	})
}

// ApplyConfChange applies a config change to the local node.
func (rn *RawNode) ApplyConfChange(cc pb.ConfChange) *pb.ConfState {
	if cc.NodeId == None {
		return &pb.ConfState{Nodes: nodes(rn.Raft)}
	}
	switch cc.ChangeType {
	case pb.ConfChangeType_AddNode:
		rn.Raft.addNode(cc.NodeId)
	case pb.ConfChangeType_RemoveNode:
		rn.Raft.removeNode(cc.NodeId)
	default:
		panic("unexpected conf type")
	}
	return &pb.ConfState{Nodes: nodes(rn.Raft)}
}

// Step advances the state machine using the given message.
func (rn *RawNode) Step(m pb.Message) error {
	// ignore unexpected local messages receiving over network
	if IsLocalMsg(m.MsgType) {
		return ErrStepLocalMsg
	}
	if pr := rn.Raft.Prs[m.From]; pr != nil || !IsResponseMsg(m.MsgType) {
		return rn.Raft.Step(m)
	}
	return ErrStepPeerNotFound
}

// softStateEqual比较两个SoftState，null安全
func softStateEqual(a, b *SoftState) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Lead == b.Lead && a.RaftState == b.RaftState
}

// Ready returns the current point-in-time state of this RawNode.
// Ready就是把Raft攒在内存里的东西（待发消息、待apply等）一次性交出来
func (rn *RawNode) Ready() Ready {
	r := rn.Raft

	rd := Ready{
		Entries:          r.RaftLog.unstableEntries(), // 还没落盘的日志
		CommittedEntries: r.RaftLog.nextEnts(),        // 已提交但还没apply的
		Messages:         r.msgs,                      // 待发送的消息
	}

	// 只有发生变化的状态才上报
	if softSt := rn.softState(); !softStateEqual(softSt, rn.prevSoftSt) {
		rd.SoftState = softSt
	}
	if hardSt := rn.hardState(); !isHardStateEqual(hardSt, rn.prevHardSt) {
		rd.HardState = hardSt
	}
	// 2C: 有待应用的快照
	if r.RaftLog.pendingSnapshot != nil {
		rd.Snapshot = *r.RaftLog.pendingSnapshot
	}

	// 记住这次报了什么，下次才能算增量
	rn.prevSoftSt = rn.softState()
	rn.prevHardSt = rn.hardState()

	// 消息已经交出去了，清空避免下次重复发送
	r.msgs = nil

	return rd
}

// HasReady called when RawNode user need to check if any Ready pending.
// 判断有没有已经Ready的东西
func (rn *RawNode) HasReady() bool {
	r := rn.Raft

	// 角色/leader变了
	if !softStateEqual(rn.softState(), rn.prevSoftSt) {
		return true
	}
	// term/vote/commit变了（且不是全零）
	if hardSt := rn.hardState(); !IsEmptyHardState(hardSt) && !isHardStateEqual(hardSt, rn.prevHardSt) {
		return true
	}
	// 有日志要落盘、有日志要 apply、有消息要发
	if len(r.msgs) > 0 ||
		len(r.RaftLog.unstableEntries()) > 0 ||
		len(r.RaftLog.nextEnts()) > 0 {
		return true
	}
	// 2C: 有待应用的快照
	if r.RaftLog.pendingSnapshot != nil {
		return true
	}
	return false
}

// Advance notifies the RawNode that the application has applied and saved progress in the
// last Ready results.
func (rn *RawNode) Advance(rd Ready) {
	l := rn.Raft.RaftLog

	// 这批日志已经落盘（指令被保存了）了 → 持久化进度前进
	// 没写盘就不能前进，否则崩溃后这段日志会永久丢失
	if n := len(rd.Entries); n > 0 {
		if last := rd.Entries[n-1].Index; last > l.stabled {
			l.stabled = last
		}
	}

	// 这批条目已经apply（指令被执行了）了 → 应用进度前进
	if n := len(rd.CommittedEntries); n > 0 {
		if last := rd.CommittedEntries[n-1].Index; last > l.applied {
			l.applied = last
		}
	}

	// 2C: 快照已经装好了，清掉待应用标记，并把进度直接推到快照位置
	if !IsEmptySnap(&rd.Snapshot) {
		idx := rd.Snapshot.Metadata.Index
		if l.pendingSnapshot != nil && l.pendingSnapshot.Metadata.Index <= idx {
			l.pendingSnapshot = nil
		}
		if idx > l.stabled {
			l.stabled = idx
		}
		if idx > l.applied {
			l.applied = idx
		}
		if idx > l.committed {
			l.committed = idx
		}
	}

	// 2C：storage可能已经被压缩了，把内存里过期的条目丢掉
	l.maybeCompact()
}

// GetProgress return the Progress of this node and its peers, if this
// node is leader.
func (rn *RawNode) GetProgress() map[uint64]Progress {
	prs := make(map[uint64]Progress)
	if rn.Raft.State == StateLeader {
		for id, p := range rn.Raft.Prs {
			prs[id] = *p
		}
	}
	return prs
}

// TransferLeader tries to transfer leadership to the given transferee.
func (rn *RawNode) TransferLeader(transferee uint64) {
	_ = rn.Raft.Step(pb.Message{MsgType: pb.MessageType_MsgTransferLeader, From: transferee})
}
