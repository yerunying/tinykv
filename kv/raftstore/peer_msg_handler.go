package raftstore

import (
	"bytes"
	"fmt"
	"time"

	"github.com/Connor1996/badger"
	"github.com/Connor1996/badger/y"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/message"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/meta"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/runner"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/snap"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/util"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/metapb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/raft_cmdpb"
	rspb "github.com/pingcap-incubator/tinykv/proto/pkg/raft_serverpb"
	"github.com/pingcap-incubator/tinykv/raft"
	"github.com/pingcap-incubator/tinykv/scheduler/pkg/btree"
	"github.com/pingcap/errors"
)

type PeerTick int

const (
	PeerTickRaft               PeerTick = 0
	PeerTickRaftLogGC          PeerTick = 1
	PeerTickSplitRegionCheck   PeerTick = 2
	PeerTickSchedulerHeartbeat PeerTick = 3
)

type peerMsgHandler struct {
	*peer
	ctx *GlobalContext
}

func newPeerMsgHandler(peer *peer, ctx *GlobalContext) *peerMsgHandler {
	return &peerMsgHandler{
		peer: peer,
		ctx:  ctx,
	}
}

// raftWorker的循环->触发HandleRaftReady()
// 层级关系：raftstore包：HandleRaftReady()里处理Ready()（此时进入raft包处理）->SaveReadyState(&rd)->Send(rd.Messages)->process(&rd)->Advance(rd)
func (d *peerMsgHandler) HandleRaftReady() {
	if d.stopped {
		return
	}
	if !d.RaftGroup.HasReady() {
		return
	}

	rd := d.RaftGroup.Ready()

	// 持久化：日志与HardState先落盘
	applySnapResult, err := d.peerStorage.SaveReadyState(&rd)
	if err != nil {
		panic(err)
	}

	// 装过快照的话，region的范围/成员可能变了，缓存要跟着更新
	// region是一段连续的key范围，是复制和调度的最小单位；每一个region都是一个独立的Raft组
	// storeMeta是缓存，存储key和peer的对应关系：这个key由哪个region/哪个Raft组负责？
	if applySnapResult != nil {
		d.ctx.storeMeta.Lock()
		d.ctx.storeMeta.regionRanges.Delete(&regionItem{region: applySnapResult.PrevRegion})
		d.ctx.storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: applySnapResult.Region})
		d.ctx.storeMeta.setRegion(applySnapResult.Region, d.peer)
		d.ctx.storeMeta.Unlock()
	}

	// 把Raft消息发给其他peer
	d.Send(d.ctx.trans, rd.Messages)

	// 把已提交的日志应用到状态机（写kvdb、回复客户端）
	d.process(&rd)

	// 告诉Raft：这一批处理完了，可以推进stabled/applied
	d.RaftGroup.Advance(rd)
}

// process把这一批Ready里已提交的日志真正执行到状态机
func (d *peerMsgHandler) process(rd *raft.Ready) {
	// 装快照会让旧日志全部作废，之前未完成的提案都不可能再生效
	if !raft.IsEmptySnap(&rd.Snapshot) {
		for _, p := range d.proposals {
			p.cb.Done(ErrResp(&util.ErrStaleCommand{}))
		}
		d.proposals = nil
	}

	if len(rd.CommittedEntries) == 0 {
		return
	}

	kvWB := new(engine_util.WriteBatch)

	// 先不急着回包：等数据真正写进kvdb之后再说，否则Snap请求拿到的读事务会看不到本批次刚写入的数据
	type pendingResp struct {
		cb   *message.Callback
		resp *raft_cmdpb.RaftCmdResponse
	}
	var pendings []pendingResp

	// 本批里是否把我自己删掉了（要等数据提交之后再真正销毁）
	var selfRemoved bool

	// 本批里CompactLog推进到哪了（要等TruncatedState落盘之后再删日志）
	var gcCompactIndex uint64

	for _, entry := range rd.CommittedEntries {
		// 3B：成员变更条目，Data里是ConfChange而不是RaftCmdRequest
		if entry.EntryType == eraftpb.EntryType_EntryConfChange {
			var cc eraftpb.ConfChange
			if err := cc.Unmarshal(entry.Data); err != nil {
				panic(err)
			}
			cb := d.takeProposal(entry.Index, entry.Term) // 该把结果回给谁
			resp, removeSelf := d.applyConfChange(&cc, kvWB) // 执行增删节点
			if removeSelf {
				selfRemoved = true
			}
			if cb != nil { // 不当场回复，要等数据真正落盘才回
				pendings = append(pendings, pendingResp{cb: cb, resp: resp})
			}
			continue
		}

		if entry.EntryType != eraftpb.EntryType_EntryNormal {
			continue
		}
		if len(entry.Data) == 0 {
			// noop或已空的条目
			continue
		}

		// 命令拆开看
		var cmd raft_cmdpb.RaftCmdRequest
		if err := cmd.Unmarshal(entry.Data); err != nil {
			panic(err)
		}

		// 执行命令
		cb := d.takeProposal(entry.Index, entry.Term) // 找“该回谁”，结果记录在pending里
		var resp *raft_cmdpb.RaftCmdResponse
		if cmd.AdminRequest != nil {
			// 管理命令（日志GC的CompactLog等）
			var gcIndex uint64
			resp, gcIndex = d.applyAdminCommand(cmd.AdminRequest, kvWB)
			if gcIndex > gcCompactIndex { // 取推进的最大值
				gcCompactIndex = gcIndex
			}
		} else if isSnapRequest(&cmd) && cmd.GetHeader().GetRegionEpoch() != nil &&
			util.CheckRegionEpoch(&cmd, d.Region(), true) != nil {
			// epoch是region元信息的一部分，记录“这个region的元信息被改过几次”
			// 只对只读的Snap做apply时的epoch复核：apply时region可能已经分裂，
			// Snap会返回一个不含该key的region，客户端Seek会崩
			// 再判断带不带epoch
			// 最后用epoch确认“region真的被改了”
			resp = ErrResp(util.CheckRegionEpoch(&cmd, d.Region(), true))
			// 读取不了，给客户端回复EpochNotMatch，在业务层上拒绝
		} else {
			resp = d.applyCommand(&cmd, kvWB) // 执行：读直接读了，结果记录在回执上；写要先攒着，后面一次性写
		}
		// pending记录“回执要送到哪里”
		// 会出现找不到的情况：如果自己是follower，这条日志是leader提的，就只执行不回话
		if cb != nil {
			pendings = append(pendings, pendingResp{cb: cb, resp: resp})
		}
	}

	// 前面for循环里批量记录完操作后，再一次性写进数据库
	// AppliedIndex必须和本批数据写入放在同一个WriteBatch里原子提交，保证原子性
	d.peerStorage.applyState.AppliedIndex = rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
	kvWB.SetMeta(meta.ApplyStateKey(d.regionId), d.peerStorage.applyState)
	if err := kvWB.WriteToDB(d.peerStorage.Engines.Kv); err != nil {
		panic(err)
	}

	// TruncatedState已经落盘，现在才可以真正去删raftdb里的旧日志
	if gcCompactIndex > 0 {
		d.ScheduleCompactLog(gcCompactIndex)
	}

	// 数据已落库，现在回包
	for _, p := range pendings {
		if len(p.resp.Responses) == 1 && p.resp.Responses[0].CmdType == raft_cmdpb.CmdType_Snap {
			// Snap命令要用一个读事务把快照句柄交给上层
			p.cb.Txn = d.peerStorage.Engines.Kv.NewTransaction(false)
		}
		p.cb.Done(p.resp)
	}

	// 自己被删掉了：数据已经落库，现在可以真正销毁这个peer
	if selfRemoved {
		d.destroyPeer()
	}
}

// applyCommand执行一条RaftCmdRequest，返回响应
// 关于这里的写指令的“攒批”：和RaftLog.entries的记录不一样！一个是Raft内部的账，一个是磁盘上的账
func (d *peerMsgHandler) applyCommand(cmd *raft_cmdpb.RaftCmdRequest, kvWB *engine_util.WriteBatch) *raft_cmdpb.RaftCmdResponse {
	resp := newCmdResp()

	for _, req := range cmd.Requests { // 为什么这里还要有个循环？因为一条日志里可以有多个请求！！！在同一个日志里是为了保证这条操作的原子性！！！
		switch req.CmdType { // 读、写指令不同处理
		case raft_cmdpb.CmdType_Get:
			val, err := engine_util.GetCF(d.peerStorage.Engines.Kv, req.Get.Cf, req.Get.Key)
			if err != nil && err != badger.ErrKeyNotFound {
				panic(err)
			}
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Get,
				Get:     &raft_cmdpb.GetResponse{Value: val},
			})
		case raft_cmdpb.CmdType_Put:
			kvWB.SetCF(req.Put.Cf, req.Put.Key, req.Put.Value) // 只是记下“要改这里”
			// 3B：累积本region的增量大小，供split checker判断是否需要重新扫描
			// split checker：负责判断“这个region是不是1太大了，该分裂了”，并算出从哪里切
			// 只有增量大到一定程度才扫描，因为开销太大
			d.SizeDiffHint += uint64(len(req.Put.Key) + len(req.Put.Value))
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Put,
				Put:     &raft_cmdpb.PutResponse{},
			})
		case raft_cmdpb.CmdType_Delete:
			kvWB.DeleteCF(req.Delete.Cf, req.Delete.Key) // 只是记下“要改这里”
			// SizeDiffHint是“自上次扫描后，这块数据被改动了多少”的廉价估计
			// 但是被删去的数据无从得知value多大，只能累加key作为下界
			d.SizeDiffHint += uint64(len(req.Delete.Key))
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Delete,
				Delete:  &raft_cmdpb.DeleteResponse{},
			})
		case raft_cmdpb.CmdType_Snap:
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Snap,
				// 快照必须照region的拷贝副本，因为d.Region本身会变来变去，而快照只看那一瞬间
				Snap: &raft_cmdpb.SnapResponse{Region: cloneRegion(d.Region())},
			})
		}
	}
	return resp
}

// applyAdminCommand执行管理命令
// 返回：响应；以及“需要在提交后触发日志GC的截断点”（0表示不需要）
func (d *peerMsgHandler) applyAdminCommand(req *raft_cmdpb.AdminRequest, kvWB *engine_util.WriteBatch) (*raft_cmdpb.RaftCmdResponse, uint64) {
	resp := newCmdResp()
	var gcCompactIndex uint64

	switch req.CmdType {
	case raft_cmdpb.AdminCmdType_CompactLog:
		compactIndex := req.CompactLog.GetCompactIndex()
		compactTerm := req.CompactLog.GetCompactTerm()

		if compactIndex > d.peerStorage.applyState.TruncatedState.GetIndex() {
			// 记录“日志被截断到哪了”，它会随本批WriteBatch一起落盘
			d.peerStorage.applyState.TruncatedState = &rspb.RaftTruncatedState{
				Index: compactIndex,
				Term:  compactTerm,
			}
			gcCompactIndex = compactIndex
		}

		resp.AdminResponse = &raft_cmdpb.AdminResponse{
			CmdType:    raft_cmdpb.AdminCmdType_CompactLog,
			CompactLog: &raft_cmdpb.CompactLogResponse{},
		}
	case raft_cmdpb.AdminCmdType_Split:
		// 分裂要同时改老region、建新 region
		return d.applySplit(req.Split, kvWB), 0
	}

	return resp, gcCompactIndex
}

// applySplit把一个region一分为二：
// 老region保留[start, splitKey)，新region拿[splitKey, end)
func (d *peerMsgHandler) applySplit(req *raft_cmdpb.SplitRequest, kvWB *engine_util.WriteBatch) *raft_cmdpb.RaftCmdResponse {
	region := d.Region()
	splitKey := req.GetSplitKey()

	resp := newCmdResp()
	resp.AdminResponse = &raft_cmdpb.AdminResponse{
		CmdType: raft_cmdpb.AdminCmdType_Split,
		Split:   &raft_cmdpb.SplitResponse{},
	}

	// 校验：splitKey必须落在region内部（注意endKey为空表示“无穷大”）
	if len(splitKey) == 0 ||
		bytes.Compare(splitKey, region.GetStartKey()) <= 0 ||
		engine_util.ExceedEndKey(splitKey, region.GetEndKey()) {
		BindRespError(resp, &util.ErrKeyNotInRegion{Key: splitKey, Region: region})
		return resp
	}
	if len(req.GetNewPeerIds()) != len(region.GetPeers()) {
		// 因为要把req中的新peer ids分配给老peer对应的store，所以要求两个列表长度相等
		BindRespError(resp, errors.New("split: peer ids count mismatch"))
		return resp
	}

	// 构造新region（此时还不能动老region，后面要读它的字段）
	newRegion := &metapb.Region{
		Id:       req.GetNewRegionId(),
		StartKey: splitKey,
		EndKey:   region.GetEndKey(),
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: region.GetRegionEpoch().GetConfVer(),
			Version: region.GetRegionEpoch().GetVersion() + 1,
		},
	}
	// NewPeerIds与region.Peers是同一顺序，按索引分配给相同的store
	for i, p := range region.GetPeers() {
		newRegion.Peers = append(newRegion.Peers, &metapb.Peer{
			Id:      req.GetNewPeerIds()[i],
			StoreId: p.GetStoreId(),
		})
	}

	// 老region缩短，version++
	region.EndKey = splitKey
	region.RegionEpoch.Version++

	// 两份RegionLocalState都写进本批（和AppliedIndex一起原子提交）
	kvWB.SetMeta(meta.RegionStateKey(region.GetId()), &rspb.RegionLocalState{
		Region: region,
		State:  rspb.PeerState_Normal,
	})
	kvWB.SetMeta(meta.RegionStateKey(newRegion.GetId()), &rspb.RegionLocalState{
		Region: newRegion,
		State:  rspb.PeerState_Normal,
	})

	// 在本store上创建新region的peer
	newPeer, err := createPeer(d.storeID(), d.ctx.cfg, d.ctx.regionTaskSender, d.ctx.engine, newRegion)
	if err != nil {
		panic(err)
	}

	// 更新本store的region缓存
	d.ctx.storeMeta.Lock()
	d.ctx.storeMeta.regions[newRegion.GetId()] = newRegion
	d.ctx.storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: newRegion})
	d.ctx.storeMeta.setRegion(region, d.peer)
	d.ctx.storeMeta.Unlock()

	// 注册并启动新peer，否则它不接收任何消息
	d.ctx.router.register(newPeer)
	d.ctx.router.send(newRegion.GetId(), message.Msg{
		RegionID: newRegion.GetId(),
		Type:     message.MsgTypeStart,
	})

	// 同样要给副本：这两个对象之后还会被继续修改
	resp.AdminResponse.Split.Regions = []*metapb.Region{cloneRegion(region), cloneRegion(newRegion)}
	return resp
}

// cloneRegion深拷贝一份region，避免把内部可变对象直接交给外部
func cloneRegion(region *metapb.Region) *metapb.Region {
	c := new(metapb.Region)
	if err := util.CloneMsg(region, c); err != nil {
		panic(err)
	}
	return c
}

// applyConfChange把一条成员变更日志应用到本节点
// 返回：给客户端的响应；以及“是不是把我自己删掉了”（交给process在提交后处理）
func (d *peerMsgHandler) applyConfChange(cc *eraftpb.ConfChange, kvWB *engine_util.WriteBatch) (*raft_cmdpb.RaftCmdResponse, bool) {
	// Context里带着完整的Peer（含StoreId），ConfChange本身只有node_id
	peer := new(metapb.Peer)
	if len(cc.Context) > 0 {
		if err := peer.Unmarshal(cc.Context); err != nil {
			panic(err)
		}
	}

	region := d.Region()

	// 改本地的Region元信息。注意幂等：同一条conf change可能被重复下发
	switch cc.ChangeType {
	case eraftpb.ConfChangeType_AddNode:
		if util.FindPeer(region, peer.GetStoreId()) == nil {
			region.Peers = append(region.Peers, peer)
			region.RegionEpoch.ConfVer++
		}
		// 发消息时要靠peerCache把peer id映射到 store id
		// 新peer必须登记进去，否则消息会被发到旧地址或者发不出去
		d.insertPeerCache(peer)
	case eraftpb.ConfChangeType_RemoveNode:
		if util.FindPeer(region, peer.GetStoreId()) != nil {
			util.RemovePeer(region, peer.GetStoreId())
			region.RegionEpoch.ConfVer++
		}
		d.removePeerCache(peer.GetId())
	}

	// storeID唯一标识一台机器（一个节点）
	// 和peer区分：peer只是“某个特定的Raft组”“在这个store上的”那一份
	removeSelf := cc.ChangeType == eraftpb.ConfChangeType_RemoveNode &&
		peer.GetStoreId() == d.storeID() // 判断被删的是不是自己

	// 写磁盘（如果删的是自己，稍后Destroy会写Tombstone）
	if !removeSelf {
		kvWB.SetMeta(meta.RegionStateKey(d.regionId), &rspb.RegionLocalState{
			Region: region,
			State:  rspb.PeerState_Normal,
		})
	}

	// 更新缓存+peer自己持有的region
	d.ctx.storeMeta.Lock()
	d.ctx.storeMeta.setRegion(region, d.peer)
	d.ctx.storeMeta.Unlock()

	// 通知Raft：成员表变了（3A的addNode/removeNode）
	d.RaftGroup.ApplyConfChange(*cc)

	resp := newCmdResp()
	resp.AdminResponse = &raft_cmdpb.AdminResponse{
		CmdType:    raft_cmdpb.AdminCmdType_ChangePeer,
		ChangePeer: &raft_cmdpb.ChangePeerResponse{Region: cloneRegion(region)},
	}
	return resp, removeSelf
}

// takeProposal取出index/term对应的回调；顺手把已被覆盖的过期提案回掉
func (d *peerMsgHandler) takeProposal(index, term uint64) *message.Callback {
	for len(d.proposals) > 0 {
		p := d.proposals[0]
		if p.index > index {
			// 还没轮到它，它之后的命令队列也肯定没轮到
			return nil
		}
		d.proposals = d.proposals[1:]
		// 完全匹配：交出回调
		if p.index == index && p.term == term {
			return p.cb
		}
		// index更小（日志被新leader覆盖）或term不符 → 这条提案作废
		// 遇到这种情况怎么办？客户端会立刻重试！这是可重试错误
		p.cb.Done(ErrResp(&util.ErrStaleCommand{}))
	}
	return nil
}

func (d *peerMsgHandler) HandleMsg(msg message.Msg) {
	switch msg.Type {
	case message.MsgTypeRaftMessage:
		raftMsg := msg.Data.(*rspb.RaftMessage)
		if err := d.onRaftMsg(raftMsg); err != nil {
			log.Errorf("%s handle raft message error %v", d.Tag, err)
		}
	case message.MsgTypeRaftCmd:
		raftCMD := msg.Data.(*message.MsgRaftCmd)
		d.proposeRaftCommand(raftCMD.Request, raftCMD.Callback)
	case message.MsgTypeTick:
		d.onTick()
	case message.MsgTypeSplitRegion:
		split := msg.Data.(*message.MsgSplitRegion)
		log.Infof("%s on split with %v", d.Tag, split.SplitKey)
		d.onPrepareSplitRegion(split.RegionEpoch, split.SplitKey, split.Callback)
	case message.MsgTypeRegionApproximateSize:
		d.onApproximateRegionSize(msg.Data.(uint64))
	case message.MsgTypeGcSnap:
		gcSnap := msg.Data.(*message.MsgGCSnap)
		d.onGCSnap(gcSnap.Snaps)
	case message.MsgTypeStart:
		d.startTicker()
	}
}

func (d *peerMsgHandler) preProposeRaftCommand(req *raft_cmdpb.RaftCmdRequest) error {
	// Check store_id, make sure that the msg is dispatched to the right place.
	if err := util.CheckStoreID(req, d.storeID()); err != nil {
		return err
	}

	// Check whether the store has the right peer to handle the request.
	regionID := d.regionId
	leaderID := d.LeaderId()
	if !d.IsLeader() {
		leader := d.getPeerFromCache(leaderID)
		return &util.ErrNotLeader{RegionId: regionID, Leader: leader}
	}
	// peer_id must be the same as peer's.
	if err := util.CheckPeerID(req, d.PeerId()); err != nil {
		return err
	}
	// Check whether the term is stale.
	if err := util.CheckTerm(req, d.Term()); err != nil {
		return err
	}
	err := util.CheckRegionEpoch(req, d.Region(), true)
	if errEpochNotMatching, ok := err.(*util.ErrEpochNotMatch); ok {
		// Attach the region which might be split from the current region. But it doesn't
		// matter if the region is not split from the current region. If the region meta
		// received by the TiKV driver is newer than the meta cached in the driver, the meta is
		// updated.
		siblingRegion := d.findSiblingRegion()
		if siblingRegion != nil {
			errEpochNotMatching.Regions = append(errEpochNotMatching.Regions, siblingRegion)
		}
		return errEpochNotMatching
	}

	// 这里按key再校验一次，不匹配就回ErrKeyNotInRegion让它去刷新region信息
	if err := checkRequestKeys(req, d.Region()); err != nil {
		return err
	}
	return err
}

// isSnapRequest判断这条命令是不是只读的快照读
func isSnapRequest(cmd *raft_cmdpb.RaftCmdRequest) bool {
	for _, r := range cmd.GetRequests() {
		if r.GetCmdType() == raft_cmdpb.CmdType_Snap {
			return true
		}
	}
	return false
}

// checkRequestKeys校验请求里的key是否都落在本region的[start, end)内
func checkRequestKeys(req *raft_cmdpb.RaftCmdRequest, region *metapb.Region) error {
	for _, r := range req.GetRequests() {
		var key []byte
		switch r.GetCmdType() {
		case raft_cmdpb.CmdType_Get:
			key = r.GetGet().GetKey()
		case raft_cmdpb.CmdType_Put:
			key = r.GetPut().GetKey()
		case raft_cmdpb.CmdType_Delete:
			key = r.GetDelete().GetKey()
		case raft_cmdpb.CmdType_Snap:
			continue // 快照读没有具体key
		}
		if err := util.CheckKeyInRegion(key, region); err != nil {
			return err
		}
	}
	return nil
}

// 接收客户端请求，把请求塞进Raft管道（但此时不执行任何读写）
// 不是只有leader才会调用这个函数；它只是“在收到请求的节点上处理”
// 是不是leader由preProposeRaftCommand检查；如果发错了客户端会收到err并重试
func (d *peerMsgHandler) proposeRaftCommand(msg *raft_cmdpb.RaftCmdRequest, cb *message.Callback) {
	err := d.preProposeRaftCommand(msg) // 检查是否是leader节点
	if err != nil {
		cb.Done(ErrResp(err))
		return
	}

	// 3B：TransferLeader不需要复制给其他节点，只是在当前leader上触发一个动作，所以不走Propose
	if msg.AdminRequest != nil && msg.AdminRequest.CmdType == raft_cmdpb.AdminCmdType_TransferLeader {
		// 在当前leader上触发Raft里写好的换leader逻辑
		d.RaftGroup.TransferLeader(msg.AdminRequest.TransferLeader.GetPeer().GetId())

		// 回复AdminRequest
		resp := newCmdResp()
		resp.AdminResponse = &raft_cmdpb.AdminResponse{
			CmdType:        raft_cmdpb.AdminCmdType_TransferLeader,
			TransferLeader: &raft_cmdpb.TransferLeaderResponse{},
		}
		cb.Done(resp)
		return
	}

	// 3B：ChangePeer要产生一条EntryConfChange日志，所以走 ProposeConfChange。
	if msg.AdminRequest != nil && msg.AdminRequest.CmdType == raft_cmdpb.AdminCmdType_ChangePeer {
		changePeer := msg.AdminRequest.ChangePeer

		peerData, err := changePeer.GetPeer().Marshal()
		if err != nil {
			cb.Done(ErrResp(err))
			return
		}
		cc := eraftpb.ConfChange{
			ChangeType: changePeer.GetChangeType(),
			NodeId:     changePeer.GetPeer().GetId(),
			Context:    peerData,
		}

		if err := d.RaftGroup.ProposeConfChange(cc); err != nil {
			cb.Done(ErrResp(err))
			return
		}
		d.proposals = append(d.proposals, &proposal{
			index: d.RaftGroup.Raft.RaftLog.LastIndex(),
			term:  d.Term(),
			cb:    cb,
		})
		return
	}

	// 序列化成一个字节串，它会成为Raft日志条目的Data
	data, err := msg.Marshal()
	if err != nil {
		cb.Done(ErrResp(err))
		return
	}

	// 交给Raft：追加日志 + 广播复制
	if err := d.RaftGroup.Propose(data); err != nil {
		cb.Done(ErrResp(err))
		return
	}

	// 记下“这次提案落在哪个index”“哪个 term”“该回谁”
	// 等这条日志被apply时，再靠index找回cb并回复
	d.proposals = append(d.proposals, &proposal{
		index: d.RaftGroup.Raft.RaftLog.LastIndex(),
		term:  d.Term(),
		cb:    cb,
	})
}

func (d *peerMsgHandler) onTick() {
	if d.stopped {
		return
	}
	d.ticker.tickClock()
	if d.ticker.isOnTick(PeerTickRaft) {
		d.onRaftBaseTick()
	}
	if d.ticker.isOnTick(PeerTickRaftLogGC) {
		d.onRaftGCLogTick()
	}
	if d.ticker.isOnTick(PeerTickSchedulerHeartbeat) {
		d.onSchedulerHeartbeatTick()
	}
	if d.ticker.isOnTick(PeerTickSplitRegionCheck) {
		d.onSplitRegionCheckTick()
	}
	d.ctx.tickDriverSender <- d.regionId
}

func (d *peerMsgHandler) startTicker() {
	d.ticker = newTicker(d.regionId, d.ctx.cfg)
	d.ctx.tickDriverSender <- d.regionId
	d.ticker.schedule(PeerTickRaft)
	d.ticker.schedule(PeerTickRaftLogGC)
	d.ticker.schedule(PeerTickSplitRegionCheck)
	d.ticker.schedule(PeerTickSchedulerHeartbeat)
}

func (d *peerMsgHandler) onRaftBaseTick() {
	d.RaftGroup.Tick()
	d.ticker.schedule(PeerTickRaft)
}

func (d *peerMsgHandler) ScheduleCompactLog(truncatedIndex uint64) {
	raftLogGCTask := &runner.RaftLogGCTask{
		RaftEngine: d.ctx.engine.Raft,
		RegionID:   d.regionId,
		StartIdx:   d.LastCompactedIdx,
		EndIdx:     truncatedIndex + 1,
	}
	d.LastCompactedIdx = raftLogGCTask.EndIdx
	d.ctx.raftLogGCTaskSender <- raftLogGCTask
}

func (d *peerMsgHandler) onRaftMsg(msg *rspb.RaftMessage) error {
	log.Debugf("%s handle raft message %s from %d to %d",
		d.Tag, msg.GetMessage().GetMsgType(), msg.GetFromPeer().GetId(), msg.GetToPeer().GetId())
	if !d.validateRaftMessage(msg) {
		return nil
	}
	if d.stopped {
		return nil
	}
	if msg.GetIsTombstone() {
		// we receive a message tells us to remove self.
		d.handleGCPeerMsg(msg)
		return nil
	}
	if d.checkMessage(msg) {
		return nil
	}
	key, err := d.checkSnapshot(msg)
	if err != nil {
		return err
	}
	if key != nil {
		// If the snapshot file is not used again, then it's OK to
		// delete them here. If the snapshot file will be reused when
		// receiving, then it will fail to pass the check again, so
		// missing snapshot files should not be noticed.
		s, err1 := d.ctx.snapMgr.GetSnapshotForApplying(*key)
		if err1 != nil {
			return err1
		}
		d.ctx.snapMgr.DeleteSnapshot(*key, s, false)
		return nil
	}
	d.insertPeerCache(msg.GetFromPeer())
	err = d.RaftGroup.Step(*msg.GetMessage())
	if err != nil {
		return err
	}
	if d.AnyNewPeerCatchUp(msg.FromPeer.Id) {
		d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
	}
	return nil
}

// return false means the message is invalid, and can be ignored.
func (d *peerMsgHandler) validateRaftMessage(msg *rspb.RaftMessage) bool {
	regionID := msg.GetRegionId()
	from := msg.GetFromPeer()
	to := msg.GetToPeer()
	log.Debugf("[region %d] handle raft message %s from %d to %d", regionID, msg, from.GetId(), to.GetId())
	if to.GetStoreId() != d.storeID() {
		log.Warnf("[region %d] store not match, to store id %d, mine %d, ignore it",
			regionID, to.GetStoreId(), d.storeID())
		return false
	}
	if msg.RegionEpoch == nil {
		log.Errorf("[region %d] missing epoch in raft message, ignore it", regionID)
		return false
	}
	return true
}

/// Checks if the message is sent to the correct peer.
///
/// Returns true means that the message can be dropped silently.
func (d *peerMsgHandler) checkMessage(msg *rspb.RaftMessage) bool {
	fromEpoch := msg.GetRegionEpoch()
	isVoteMsg := util.IsVoteMessage(msg.Message)
	fromStoreID := msg.FromPeer.GetStoreId()

	// Let's consider following cases with three nodes [1, 2, 3] and 1 is leader:
	// a. 1 removes 2, 2 may still send MsgAppendResponse to 1.
	//  We should ignore this stale message and let 2 remove itself after
	//  applying the ConfChange log.
	// b. 2 is isolated, 1 removes 2. When 2 rejoins the cluster, 2 will
	//  send stale MsgRequestVote to 1 and 3, at this time, we should tell 2 to gc itself.
	// c. 2 is isolated but can communicate with 3. 1 removes 3.
	//  2 will send stale MsgRequestVote to 3, 3 should ignore this message.
	// d. 2 is isolated but can communicate with 3. 1 removes 2, then adds 4, remove 3.
	//  2 will send stale MsgRequestVote to 3, 3 should tell 2 to gc itself.
	// e. 2 is isolated. 1 adds 4, 5, 6, removes 3, 1. Now assume 4 is leader.
	//  After 2 rejoins the cluster, 2 may send stale MsgRequestVote to 1 and 3,
	//  1 and 3 will ignore this message. Later 4 will send messages to 2 and 2 will
	//  rejoin the raft group again.
	// f. 2 is isolated. 1 adds 4, 5, 6, removes 3, 1. Now assume 4 is leader, and 4 removes 2.
	//  unlike case e, 2 will be stale forever.
	// TODO: for case f, if 2 is stale for a long time, 2 will communicate with scheduler and scheduler will
	// tell 2 is stale, so 2 can remove itself.
	region := d.Region()
	if util.IsEpochStale(fromEpoch, region.RegionEpoch) && util.FindPeer(region, fromStoreID) == nil {
		// The message is stale and not in current region.
		handleStaleMsg(d.ctx.trans, msg, region.RegionEpoch, isVoteMsg)
		return true
	}
	target := msg.GetToPeer()
	if target.Id < d.PeerId() {
		log.Infof("%s target peer ID %d is less than %d, msg maybe stale", d.Tag, target.Id, d.PeerId())
		return true
	} else if target.Id > d.PeerId() {
		if d.MaybeDestroy() {
			log.Infof("%s is stale as received a larger peer %s, destroying", d.Tag, target)
			d.destroyPeer()
			d.ctx.router.sendStore(message.NewMsg(message.MsgTypeStoreRaftMessage, msg))
		}
		return true
	}
	return false
}

func handleStaleMsg(trans Transport, msg *rspb.RaftMessage, curEpoch *metapb.RegionEpoch,
	needGC bool) {
	regionID := msg.RegionId
	fromPeer := msg.FromPeer
	toPeer := msg.ToPeer
	msgType := msg.Message.GetMsgType()

	if !needGC {
		log.Infof("[region %d] raft message %s is stale, current %v ignore it",
			regionID, msgType, curEpoch)
		return
	}
	gcMsg := &rspb.RaftMessage{
		RegionId:    regionID,
		FromPeer:    toPeer,
		ToPeer:      fromPeer,
		RegionEpoch: curEpoch,
		IsTombstone: true,
	}
	if err := trans.Send(gcMsg); err != nil {
		log.Errorf("[region %d] send message failed %v", regionID, err)
	}
}

func (d *peerMsgHandler) handleGCPeerMsg(msg *rspb.RaftMessage) {
	fromEpoch := msg.RegionEpoch
	if !util.IsEpochStale(d.Region().RegionEpoch, fromEpoch) {
		return
	}
	if !util.PeerEqual(d.Meta, msg.ToPeer) {
		log.Infof("%s receive stale gc msg, ignore", d.Tag)
		return
	}
	log.Infof("%s peer %s receives gc message, trying to remove", d.Tag, msg.ToPeer)
	if d.MaybeDestroy() {
		d.destroyPeer()
	}
}

// Returns `None` if the `msg` doesn't contain a snapshot or it contains a snapshot which
// doesn't conflict with any other snapshots or regions. Otherwise a `snap.SnapKey` is returned.
func (d *peerMsgHandler) checkSnapshot(msg *rspb.RaftMessage) (*snap.SnapKey, error) {
	if msg.Message.Snapshot == nil {
		return nil, nil
	}
	regionID := msg.RegionId
	snapshot := msg.Message.Snapshot
	key := snap.SnapKeyFromRegionSnap(regionID, snapshot)
	snapData := new(rspb.RaftSnapshotData)
	err := snapData.Unmarshal(snapshot.Data)
	if err != nil {
		return nil, err
	}
	snapRegion := snapData.Region
	peerID := msg.ToPeer.Id
	var contains bool
	for _, peer := range snapRegion.Peers {
		if peer.Id == peerID {
			contains = true
			break
		}
	}
	if !contains {
		log.Infof("%s %s doesn't contains peer %d, skip", d.Tag, snapRegion, peerID)
		return &key, nil
	}
	meta := d.ctx.storeMeta
	meta.Lock()
	defer meta.Unlock()
	if !util.RegionEqual(meta.regions[d.regionId], d.Region()) {
		if !d.isInitialized() {
			log.Infof("%s stale delegate detected, skip", d.Tag)
			return &key, nil
		} else {
			panic(fmt.Sprintf("%s meta corrupted %s != %s", d.Tag, meta.regions[d.regionId], d.Region()))
		}
	}

	existRegions := meta.getOverlapRegions(snapRegion)
	for _, existRegion := range existRegions {
		if existRegion.GetId() == snapRegion.GetId() {
			continue
		}
		log.Infof("%s region overlapped %s %s", d.Tag, existRegion, snapRegion)
		return &key, nil
	}

	// check if snapshot file exists.
	_, err = d.ctx.snapMgr.GetSnapshotForApplying(key)
	if err != nil {
		return nil, err
	}
	return nil, nil
}

func (d *peerMsgHandler) destroyPeer() {
	log.Infof("%s starts destroy", d.Tag)
	regionID := d.regionId
	// We can't destroy a peer which is applying snapshot.
	meta := d.ctx.storeMeta
	meta.Lock()
	defer meta.Unlock()
	isInitialized := d.isInitialized()
	if err := d.Destroy(d.ctx.engine, false); err != nil {
		// If not panic here, the peer will be recreated in the next restart,
		// then it will be gc again. But if some overlap region is created
		// before restarting, the gc action will delete the overlap region's
		// data too.
		panic(fmt.Sprintf("%s destroy peer %v", d.Tag, err))
	}
	d.ctx.router.close(regionID)
	d.stopped = true
	if isInitialized && meta.regionRanges.Delete(&regionItem{region: d.Region()}) == nil {
		panic(d.Tag + " meta corruption detected")
	}
	if _, ok := meta.regions[regionID]; !ok {
		panic(d.Tag + " meta corruption detected")
	}
	delete(meta.regions, regionID)
}

func (d *peerMsgHandler) findSiblingRegion() (result *metapb.Region) {
	meta := d.ctx.storeMeta
	meta.RLock()
	defer meta.RUnlock()
	item := &regionItem{region: d.Region()}
	meta.regionRanges.AscendGreaterOrEqual(item, func(i btree.Item) bool {
		result = i.(*regionItem).region
		return true
	})
	return
}

func (d *peerMsgHandler) onRaftGCLogTick() {
	d.ticker.schedule(PeerTickRaftLogGC)
	if !d.IsLeader() {
		return
	}

	appliedIdx := d.peerStorage.AppliedIndex()
	firstIdx, _ := d.peerStorage.FirstIndex()
	var compactIdx uint64
	if appliedIdx > firstIdx && appliedIdx-firstIdx >= d.ctx.cfg.RaftLogGcCountLimit {
		compactIdx = appliedIdx
	} else {
		return
	}

	y.Assert(compactIdx > 0)
	compactIdx -= 1
	if compactIdx < firstIdx {
		// In case compact_idx == first_idx before subtraction.
		return
	}

	term, err := d.RaftGroup.Raft.RaftLog.Term(compactIdx)
	if err != nil {
		log.Fatalf("appliedIdx: %d, firstIdx: %d, compactIdx: %d", appliedIdx, firstIdx, compactIdx)
		panic(err)
	}

	// Create a compact log request and notify directly.
	regionID := d.regionId
	request := newCompactLogRequest(regionID, d.Meta, compactIdx, term)
	d.proposeRaftCommand(request, nil)
}

func (d *peerMsgHandler) onSplitRegionCheckTick() {
	d.ticker.schedule(PeerTickSplitRegionCheck)
	// To avoid frequent scan, we only add new scan tasks if all previous tasks
	// have finished.
	if len(d.ctx.splitCheckTaskSender) > 0 {
		return
	}

	if !d.IsLeader() {
		return
	}
	if d.ApproximateSize != nil && d.SizeDiffHint < d.ctx.cfg.RegionSplitSize/8 {
		return
	}
	d.ctx.splitCheckTaskSender <- &runner.SplitCheckTask{
		Region: d.Region(),
	}
	d.SizeDiffHint = 0
}

func (d *peerMsgHandler) onPrepareSplitRegion(regionEpoch *metapb.RegionEpoch, splitKey []byte, cb *message.Callback) {
	if err := d.validateSplitRegion(regionEpoch, splitKey); err != nil {
		cb.Done(ErrResp(err))
		return
	}
	region := d.Region()
	d.ctx.schedulerTaskSender <- &runner.SchedulerAskSplitTask{
		Region:   region,
		SplitKey: splitKey,
		Peer:     d.Meta,
		Callback: cb,
	}
}

func (d *peerMsgHandler) validateSplitRegion(epoch *metapb.RegionEpoch, splitKey []byte) error {
	if len(splitKey) == 0 {
		err := errors.Errorf("%s split key should not be empty", d.Tag)
		log.Error(err)
		return err
	}

	if !d.IsLeader() {
		// region on this store is no longer leader, skipped.
		log.Infof("%s not leader, skip", d.Tag)
		return &util.ErrNotLeader{
			RegionId: d.regionId,
			Leader:   d.getPeerFromCache(d.LeaderId()),
		}
	}

	region := d.Region()
	latestEpoch := region.GetRegionEpoch()

	// This is a little difference for `check_region_epoch` in region split case.
	// Here we just need to check `version` because `conf_ver` will be update
	// to the latest value of the peer, and then send to Scheduler.
	if latestEpoch.Version != epoch.Version {
		log.Infof("%s epoch changed, retry later, prev_epoch: %s, epoch %s",
			d.Tag, latestEpoch, epoch)
		return &util.ErrEpochNotMatch{
			Message: fmt.Sprintf("%s epoch changed %s != %s, retry later", d.Tag, latestEpoch, epoch),
			Regions: []*metapb.Region{region},
		}
	}
	return nil
}

func (d *peerMsgHandler) onApproximateRegionSize(size uint64) {
	d.ApproximateSize = &size
}

func (d *peerMsgHandler) onSchedulerHeartbeatTick() {
	d.ticker.schedule(PeerTickSchedulerHeartbeat)

	if !d.IsLeader() {
		return
	}
	d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
}

func (d *peerMsgHandler) onGCSnap(snaps []snap.SnapKeyWithSending) {
	compactedIdx := d.peerStorage.truncatedIndex()
	compactedTerm := d.peerStorage.truncatedTerm()
	for _, snapKeyWithSending := range snaps {
		key := snapKeyWithSending.SnapKey
		if snapKeyWithSending.IsSending {
			snap, err := d.ctx.snapMgr.GetSnapshotForSending(key)
			if err != nil {
				log.Errorf("%s failed to load snapshot for %s %v", d.Tag, key, err)
				continue
			}
			if key.Term < compactedTerm || key.Index < compactedIdx {
				log.Infof("%s snap file %s has been compacted, delete", d.Tag, key)
				d.ctx.snapMgr.DeleteSnapshot(key, snap, false)
			} else if fi, err1 := snap.Meta(); err1 == nil {
				modTime := fi.ModTime()
				if time.Since(modTime) > 4*time.Hour {
					log.Infof("%s snap file %s has been expired, delete", d.Tag, key)
					d.ctx.snapMgr.DeleteSnapshot(key, snap, false)
				}
			}
		} else if key.Term <= compactedTerm &&
			(key.Index < compactedIdx || key.Index == compactedIdx) {
			log.Infof("%s snap file %s has been applied, delete", d.Tag, key)
			a, err := d.ctx.snapMgr.GetSnapshotForApplying(key)
			if err != nil {
				log.Errorf("%s failed to load snapshot for %s %v", d.Tag, key, err)
				continue
			}
			d.ctx.snapMgr.DeleteSnapshot(key, a, false)
		}
	}
}

func newAdminRequest(regionID uint64, peer *metapb.Peer) *raft_cmdpb.RaftCmdRequest {
	return &raft_cmdpb.RaftCmdRequest{
		Header: &raft_cmdpb.RaftRequestHeader{
			RegionId: regionID,
			Peer:     peer,
		},
	}
}

func newCompactLogRequest(regionID uint64, peer *metapb.Peer, compactIndex, compactTerm uint64) *raft_cmdpb.RaftCmdRequest {
	req := newAdminRequest(regionID, peer)
	req.AdminRequest = &raft_cmdpb.AdminRequest{
		CmdType: raft_cmdpb.AdminCmdType_CompactLog,
		CompactLog: &raft_cmdpb.CompactLogRequest{
			CompactIndex: compactIndex,
			CompactTerm:  compactTerm,
		},
	}
	return req
}
