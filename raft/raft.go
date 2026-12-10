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
	"math/rand"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// A random number in [electionTimeout, 2*electionTimeout-1], redrawn every
	// time the election clock is reset. Randomizing it keeps peers from
	// timing out simultaneously, which would otherwise split the vote forever.
	randomizedElectionTimeout int

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (Used in 3A leader transfer)
	leadTransferee uint64

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex uint64
}

// newRaft return a raft peer with the given config
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}

	raftLog := newLog(c.Storage)
	// hs: HardState硬状态，包括当前任期、当前任期vote了谁、已经commit到哪一个index的日志
	// cs: ConfState配置状态，即集群里所有机器节点的ID
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}

	r := &Raft{
		id:               c.ID,
		Term:             hs.Term,
		Vote:             hs.Vote,
		Lead:             None,
		State:            StateFollower,
		RaftLog:          raftLog,
		Prs:              make(map[uint64]*Progress),
		votes:            make(map[uint64]bool),
		// msgs 保持 nil：Ready() 在无消息时才能返回 nil，
		// 测试用 reflect.DeepEqual 比较时 nil 和空切片是不相等的。
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  c.ElectionTick,
	}

	// 成员信息：全新启动时来自Config.peers，重启时来自持久化的ConfState
	peers := c.peers
	if len(peers) == 0 {
		peers = cs.Nodes
	}
	for _, p := range peers {
		r.Prs[p] = &Progress{}
	}

	// 从HardState恢复“已提交到哪”
	if hs.Commit != 0 {
		r.RaftLog.committed = hs.Commit
	}
	// Applied只在重启时由上层显式给出
	if c.Applied > 0 {
		r.RaftLog.applied = c.Applied
	}

	// 选举超时值必须在启动时就摇好，否则这个值一直是0，于是一直触发重新选举
	r.resetRandomizedElectionTimeout()

	return r
}

// sendAppend sends an append RPC with new entries (if any) and the
// current commit index to the given peer. Returns true if a message was sent.
func (r *Raft) sendAppend(to uint64) bool {
	pr := r.Prs[to]

	// prevLogIndex / prevLogTerm：对方据此判断“接不接得上”
	prevLogIndex := pr.Next - 1

	// 如果对方需要的日志已经被压缩掉了，只能改发快照
	// firstIndex()-1 是 dummy 的位置，比它还小就说明内容不复存在
	if prevLogIndex < r.RaftLog.firstIndex()-1 {
		return r.sendSnapshot(to)
	}

	prevLogTerm, err := r.RaftLog.Term(prevLogIndex)
	if err != nil {
		return r.sendSnapshot(to)
	}

	// 把对方缺的部分全部带上（Next之后的都是它没有的）
	// Message.Entries 是 []*Entry，这里转一次指针切片
	ents := r.RaftLog.slice(pr.Next, r.RaftLog.LastIndex()+1)
	entries := make([]*pb.Entry, 0, len(ents))
	for i := range ents {
		entries = append(entries, &ents[i])
	}

	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: prevLogTerm,
		Index:   prevLogIndex,
		Entries: entries,
		Commit:  r.RaftLog.committed,
	})
	return true
}

// sendSnapshot把整份快照发给落后的follower
// 返回false表示快照暂时拿不到（比如还在异步生成），下次再试
func (r *Raft) sendSnapshot(to uint64) bool {
	var snapshot pb.Snapshot

	if !IsEmptySnap(r.RaftLog.pendingSnapshot) {
		// 自己手上就有一份待应用的快照，直接转发
		snapshot = *r.RaftLog.pendingSnapshot
	} else {
		snap, err := r.RaftLog.storage.Snapshot()
		if err != nil {
			// 常见的是ErrSnapshotTemporarilyUnavailable：后台还在生成，这一轮先放弃，不要发空快照出去
			return false
		}
		snapshot = snap
	}

	// 对方拿到快照后会直接跳到这个位置，所以下次从 Index+1 开始发日志
	pr := r.Prs[to]
	pr.Next = snapshot.Metadata.Index + 1

	r.msgs = append(r.msgs, pb.Message{
		MsgType:  pb.MessageType_MsgSnapshot,
		To:       to,
		From:     r.id,
		Term:     r.Term,
		Snapshot: &snapshot,
	})
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *Raft) sendHeartbeat(to uint64) {
	// 只告诉对方两件事：“我还活着”“对于这个peer，我提交到哪了”
	// r.Prs[to].Match：这个peer复制到哪了（Leader视角，被ACK了的）
	// r.RaftLog.committed：全集群公认提交到哪了（多数派决定）
	commit := min(r.Prs[to].Match, r.RaftLog.committed)

	r.msgs = append(r.msgs, pb.Message{ // 这样传递消息：不是显示返回，而是扩展调用者的消息队列！
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		Commit:  commit,
	})
}

// tick advances the internal logical clock by a single tick.
func (r *Raft) tick() {
	switch r.State {
	case StateLeader:
		// leader关心的是"该发心跳了"
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			r.heartbeatElapsed = 0
			_ = r.Step(pb.Message{From: r.id, To: r.id, MsgType: pb.MessageType_MsgBeat})
		}
	default:
		// follower/candidate关心的是“leader是不是失联了”
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			// 发消息：“开始竞选了”（触发器）
			_ = r.Step(pb.Message{From: r.id, To: r.id, MsgType: pb.MessageType_MsgHup})
		}
	}
}

// resetRandomizedElectionTimeout redraws the election timeout. Every time the
// election clock restarts (role change / granted vote / heard from the leader)
// this should be called again.
func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
}

// reset restarts the election clock for a new term. Shared by all three
// becomeXXX transitions so that timers and the vote bookkeeping never leak
// across terms.
func (r *Raft) reset(term uint64) {
	// 如果是“新任期降级”，就调整term，同时把vote清零
	// 如果是“同任期降级”，不能清零vote！因为同一任期内不能投票多次！
	// Term到底啥时候+1？发起一次选举就+1！
	// 对于一个机器节点来说，当超时没收到心跳后，进行的下一个动作是“发起投票”
	// ——所以会有“同任期降级”的情况：因为随机化A在B发起投票之前已经拉到了多数票，此时还在同一个任期但是B要降级
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	// 统统清零！
	r.Lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = make(map[uint64]bool)
	// 换任期/换角色了，还没完成的领导权转移自然作废
	r.leadTransferee = None
	r.resetRandomizedElectionTimeout()
}

// becomeFollower transform this peer's state to Follower
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	r.reset(term)
	r.Lead = lead
	r.State = StateFollower
}

// becomeCandidate transform this peer's state to candidate
func (r *Raft) becomeCandidate() {
	// 进入新任期：term+1、清空得票记录、重置计时器（reset 负责）
	r.reset(r.Term + 1)
	// 新任期里先给自己投一票
	r.Vote = r.id
	r.votes[r.id] = true
	r.State = StateCandidate
	// 注意：这里不广播 MsgRequestVote！拉票和“单节点直接当选”的判断属于campaign流程，由Step处理MsgHup时完成
}

// becomeLeader transform this peer's state to leader
func (r *Raft) becomeLeader() {
	r.Lead = r.id
	r.State = StateLeader
	r.leadTransferee = None

	// noop: no operation，空操作
	// 新leader当选后一定要先发一条noop，因为它必须等“自己任期内有条日志被提交”时才能继续提交日志
	// 先把所有peer的Next指向“当前”日志末尾+1（此时还没追加 noop）
	// 这样下面广播时，它们正好会把noop当作第一条缺失的日志收到
	lastIndex := r.RaftLog.LastIndex()
	for id := range r.Prs {
		r.Prs[id] = &Progress{Next: lastIndex + 1}
	}

	// 追加一条noop日志（空数据，带当前 term）
	r.RaftLog.entries = append(r.RaftLog.entries, pb.Entry{
		Term:  r.Term,
		Index: lastIndex + 1,
	})
	// leader自己已经拥有全部日志（包括刚追加的 noop）
	r.Prs[r.id] = &Progress{Match: lastIndex + 1, Next: lastIndex + 2}

	// 单节点集群里自己就是多数派，noop 可以立刻提交。
	r.maybeCommit()

	// 把noop立刻广播出去，让follower尽快认可新leader
	r.bcastAppend()
}

// bcastAppend sends an append RPC to every other peer.
func (r *Raft) bcastAppend() {
	for id := range r.Prs {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

// Step the entrance of handle message, see `MessageType`
// on `eraftpb.proto` for what msgs should be handled
// Step是Raft节点唯一的输入入口
func (r *Raft) Step(m pb.Message) error {
	// 本地消息不带term，必须在任期检查之前处理。
	switch m.MsgType {
	case pb.MessageType_MsgHup: // 开始选举
		r.campaign()
		return nil
	case pb.MessageType_MsgBeat: // 提示Leader要发心跳了
		if r.State == StateLeader {
			r.bcastHeartbeat()
		}
		return nil
	case pb.MessageType_MsgPropose: // 客户端新请求
		if r.State != StateLeader {
			return ErrProposalDropped
		}
		return r.handlePropose(m)
	case pb.MessageType_MsgTransferLeader: // 3A：领导权转移（m.From = 目标节点）
		if r.Lead == None {
			return nil
		}
		if r.Lead != r.id {
			// 我不是leader，把请求转给leader（From保持为转移目标）
			m.To = r.Lead
			r.msgs = append(r.msgs, m)
			return nil
		}
		r.handleTransferLeader(m.From)
		return nil
	}

	// 网络消息：先比任期
	if m.Term > r.Term {
		r.becomeFollower(m.Term, None)
	} else if m.Term < r.Term {
		return nil // 过期消息，丢弃
	}

	switch r.State { // 分角色处理网络消息
	case StateFollower:
		r.stepFollower(m)
	case StateCandidate:
		r.stepCandidate(m)
	case StateLeader:
		r.stepLeader(m)
	}
	return nil
}

// campaign开始一轮选举，此处仅完成“号召其他节点投票”的动作
func (r *Raft) campaign() {
	if r.State == StateLeader { // 防止异常情况：leader收到MsgHup，自己把自己推翻
		return
	}
	// 自己已经不在成员列表里（被conf change删掉了）就没资格竞选
	if !r.promotable() {
		return
	}
	r.becomeCandidate()

	// 单节点集群：自己就是多数派，直接当选
	if len(r.Prs) == 1 {
		r.becomeLeader()
		return
	}

	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      id,
			From:    r.id,
			Term:    r.Term,
			Index:   lastIndex,
			LogTerm: lastTerm,
		})
	}
}

// stepFollower处理follower收到的网络消息
func (r *Raft) stepFollower(m pb.Message) {
	switch m.MsgType {
	case pb.MessageType_MsgAppend:
		r.electionElapsed = 0
		r.Lead = m.From
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		r.electionElapsed = 0
		r.Lead = m.From
		r.handleHeartbeat(m)
	case pb.MessageType_MsgSnapshot:
		r.electionElapsed = 0
		r.Lead = m.From
		r.handleSnapshot(m)
	case pb.MessageType_MsgRequestVote:
		r.handleRequestVote(m)
	case pb.MessageType_MsgTimeoutNow:
		// 3A：leader认为我够格了，让我立刻接手
		// 不等选举超时，马上发起一轮选举（campaign内部会检查自己是否还是成员）
		r.electionElapsed = 0
		r.campaign()
	}
}

// promotable判断自己是否还在Raft组里
func (r *Raft) promotable() bool {
	// 删除节点时，所有节点（包括被删的那个）都把被删id从Prs中移除
	return r.Prs[r.id] != nil
}

// stepCandidate处理candidate收到的网络消息
func (r *Raft) stepCandidate(m pb.Message) {
	switch m.MsgType {
	// 同任期的Append/Heartbeat 意味着别人已经当选了 → 退回follower。
	case pb.MessageType_MsgAppend:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case pb.MessageType_MsgSnapshot:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case pb.MessageType_MsgRequestVote:
		r.handleRequestVote(m)
	case pb.MessageType_MsgRequestVoteResponse:
		r.handleRequestVoteResponse(m)
	}
}

// stepLeader处理leader收到的网络消息
func (r *Raft) stepLeader(m pb.Message) {
	switch m.MsgType {
	case pb.MessageType_MsgAppendResponse:
		r.handleAppendResponse(m)
	case pb.MessageType_MsgHeartbeatResponse:
		// 如果对方还落后，顺手把缺的日志补发过去
		if pr := r.Prs[m.From]; pr != nil && pr.Match < r.RaftLog.LastIndex() {
			r.sendAppend(m.From)
		}
	case pb.MessageType_MsgRequestVote:
		// 这个消息是“上一轮竞选的残响”，不是新的威胁；真正的解决手段是发心跳
		// 同一任期里我已经是leader，不可能再投给别人
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
	}
}

// handleRequestVote决定是否把票投给候选人
func (r *Raft) handleRequestVote(m pb.Message) {
	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)

	// 候选人日志至少和我一样新，才可能投给他（怎么判断？比较最后一条日志的(term, indecx)的字典序）
	upToDate := m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= lastIndex)
	// 本任期还没投过，或者已经投的就是他
	canVote := r.Vote == None || r.Vote == m.From

	reject := !(canVote && upToDate)
	if !reject {
		r.Vote = m.From
		r.electionElapsed = 0
		r.resetRandomizedElectionTimeout()
	}

	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Reject:  reject,
	})
}

// handleRequestVoteResponse统计选票
func (r *Raft) handleRequestVoteResponse(m pb.Message) {
	r.votes[m.From] = !m.Reject

	granted, rejected := 0, 0
	for _, v := range r.votes {
		if v {
			granted++
		} else {
			rejected++
		}
	}

	if granted >= r.quorum() {
		r.becomeLeader()
	} else if rejected >= r.quorum() {
		r.becomeFollower(r.Term, None)
	}
}

// handlePropose把客户端请求追加到leader的日志并广播
func (r *Raft) handlePropose(m pb.Message) error {
	if len(m.Entries) == 0 {
		return nil
	}
	// 正在做领导权转移：先暂停接受新提案
	if r.leadTransferee != None {
		return ErrProposalDropped
	}
	li := r.RaftLog.LastIndex()
	for i, e := range m.Entries {
		e.Term = r.Term
		e.Index = li + 1 + uint64(i) // 给日志按顺序编号
		r.RaftLog.entries = append(r.RaftLog.entries, *e)
	}
	// leader自己已经拥有这些日志
	r.Prs[r.id].Match = r.RaftLog.LastIndex()
	r.Prs[r.id].Next = r.Prs[r.id].Match + 1

	// 单节点集群里自己就是多数派，这一步就能直接提交。
	r.maybeCommit()

	r.bcastAppend()
	return nil
}

// handleTransferLeader处理“把领导权让给transferee”（只在leader上调用）
func (r *Raft) handleTransferLeader(transferee uint64) {
	// 转给自己 = 取消当前正在进行的转移
	if transferee == r.id {
		r.leadTransferee = None
		return
	}

	// 目标根本不在成员表里，忽略
	pr, ok := r.Prs[transferee]
	if !ok {
		return
	}

	// 同一个目标重复请求，先看看它追上没有
	if pr.Match == r.RaftLog.LastIndex() {
		// 已追平：让它立刻发起选举
		r.leadTransferee = transferee
		r.sendTimeoutNow(transferee)
		return
	}

	// 落后：记下目标（暂停接受新提案），并帮它补日志
	r.leadTransferee = transferee
	r.sendAppend(transferee)
}

// sendTimeoutNow通知目标节点立即发起选举
func (r *Raft) sendTimeoutNow(to uint64) {
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgTimeoutNow,
		To:      to,
		From:    r.id,
		Term:    r.Term,
	})
}

// handleAppendResponse更新某个 follower的复制进度
func (r *Raft) handleAppendResponse(m pb.Message) {
	pr := r.Prs[m.From]
	if pr == nil {
		return
	}

	if m.Reject {
		// 对方接不上：把Next往回退一格重试
		if pr.Next > 1 {
			pr.Next--
		}
		r.sendAppend(m.From)
		return
	}

	if m.Index > pr.Match {
		pr.Match = m.Index
	}
	pr.Next = pr.Match + 1

	// 3A：正在等这个目标追平领导权转移 → 它追上了，立刻让它发起选举
	if r.leadTransferee == m.From && pr.Match == r.RaftLog.LastIndex() {
		r.sendTimeoutNow(m.From)
	}

	// 多了一个ACK的节点，去看看这条日志有没有被多数派ACK
	// 提交位置一旦前进，必须立刻把新的 commit index 广播出去，
	// 否则 follower 永远不知道自己也能 apply 了。
	if r.maybeCommit() {
		r.bcastAppend()
	}

	// 还有没发完的就接着发
	if pr.Next <= r.RaftLog.LastIndex() {
		r.sendAppend(m.From)
	}
}

// maybeCommit检查是否有新的日志可以被提交
// 返回 true 表示 committed 前进了，调用方需要把新的 commit index 广播出去。
func (r *Raft) maybeCommit() bool {
	lastIndex := r.RaftLog.LastIndex()
	for n := lastIndex; n > r.RaftLog.committed; n-- { // 从后往前检查日志
		term, err := r.RaftLog.Term(n)
		if err != nil || term != r.Term {
			continue // 只能提交本任期的日志
		}
		count := 0 // 计数“已经收到了这条日志的节点”
		for id := range r.Prs {
			match := r.Prs[id].Match
			if id == r.id {
				match = lastIndex // leader 自己始终拥有全部日志
			}
			if match >= n {
				count++
			}
		}
		if count >= r.quorum() { // 被多数派ACK，更新committed
			r.RaftLog.committed = n
			return true
		}
	}
	return false
}

// bcastHeartbeat向所有其他节点发送心跳
func (r *Raft) bcastHeartbeat() {
	for id := range r.Prs {
		if id != r.id {
			r.sendHeartbeat(id)
		}
	}
}

// quorum返回多数派需要的票数
func (r *Raft) quorum() int {
	return len(r.Prs)/2 + 1
}

// handleAppendEntries handle AppendEntries RPC request
func (r *Raft) handleAppendEntries(m pb.Message) {
	// prevLogIndex超出我的日志范围 → 拒绝
	if m.Index > r.RaftLog.LastIndex() {
		r.replyAppend(m.From, m.Index, true)
		return
	}
	// prevLogTerm 对不上 → 拒绝（说明我这段日志和leader的不一样）
	if t, _ := r.RaftLog.Term(m.Index); t != m.LogTerm {
		r.replyAppend(m.From, m.Index, true)
		return
	}

	// 找出第一条“我没有”或“和我不一样”的条目
	conflict := uint64(0)
	for _, e := range m.Entries {
		if t, _ := r.RaftLog.Term(e.Index); t != e.Term {
			conflict = e.Index
			break
		}
	}

	// 从冲突点开始截断，再把leader的条目补上
	if conflict != 0 {
		if len(r.RaftLog.entries) > 0 {
			base := r.RaftLog.entries[0].Index
			if conflict >= base {
				r.RaftLog.entries = r.RaftLog.entries[:conflict-base]
			}
		}
		// 被覆盖的部分不再算“已落盘”，必须重新持久化
		if r.RaftLog.stabled >= conflict {
			r.RaftLog.stabled = conflict - 1
		}
		for _, e := range m.Entries {
			if e.Index >= conflict {
				r.RaftLog.entries = append(r.RaftLog.entries, *e)
			}
		}
	}

	// 推进提交位置
	// m.Commit：leader说“已提交到哪”
	// lastNewIndex：这条消息覆盖到哪
	// r.RaftLog.committed：自己现在的提交位置
	// r.RaftLog.committed不能越过m.Commit，因为“已提交”是一个集群级的事实，而只有leader能判断它
	lastNewIndex := m.Index + uint64(len(m.Entries))
	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, lastNewIndex)
	}

	r.replyAppend(m.From, lastNewIndex, false)
}

// replyAppend回一条MsgAppendResponse
func (r *Raft) replyAppend(to, index uint64, reject bool) {
	r.msgs = append(r.msgs, pb.Message {
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		Index:   index,
		Reject:  reject,
	})
}

// handleHeartbeat handle Heartbeat RPC request
func (r *Raft) handleHeartbeat(m pb.Message) {
	// 先回执：告诉leader“我还活着”，让它有机会发现我落后并补发日志
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
	})

	// 心跳同样携带leader的提交位置，顺手推进本地的committed
	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, r.RaftLog.LastIndex())
	}
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	meta := m.Snapshot.GetMetadata()
	if meta == nil || meta.GetIndex() <= r.RaftLog.committed {
		// 快照比我已经提交的位置还旧，装上等于倒退，直接忽略
		return
	}

	// 任期取较大者（快照可能来自更晚的任期）
	r.Term = max(r.Term, meta.GetTerm())
	r.Lead = m.From

	// 日志全部作废，只留下"待应用的快照"。
	r.RaftLog.pendingSnapshot = m.Snapshot
	r.RaftLog.entries = nil
	r.RaftLog.committed = meta.GetIndex()
	r.RaftLog.stabled = meta.GetIndex()

	// 成员列表以快照里的ConfState为准
	if nodes := meta.GetConfState().GetNodes(); len(nodes) > 0 {
		r.Prs = make(map[uint64]*Progress, len(nodes))
		for _, id := range nodes {
			r.Prs[id] = &Progress{}
		}
	}

	// 告诉leader：“我已经到Index了，别再往我这儿发旧日志了”
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Index:   meta.GetIndex(),
	})
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	// 必须幂等：同一个节点可能被重复添加
	if _, ok := r.Prs[id]; ok {
		return
	}
	// next先记末尾加1，乐观假设它追平了；之后靠reject慢慢找回真实位置
	r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	if _, ok := r.Prs[id]; !ok {
		return
	}
	delete(r.Prs, id)

	// 集群空了，没什么可提交的
	if len(r.Prs) == 0 {
		return
	}

	// 多数派变小了：之前凑不够票的日志，现在可能就够了
	if r.maybeCommit() {
		r.bcastAppend()
	}

	// 正要转移领导权的目标被删掉了，转移作废
	if r.State == StateLeader && r.leadTransferee == id {
		r.leadTransferee = None
	}
}
