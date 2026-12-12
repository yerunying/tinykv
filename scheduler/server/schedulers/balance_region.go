// Copyright 2017 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package schedulers

import (
	"sort"

	"github.com/pingcap-incubator/tinykv/scheduler/server/core"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/filter"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/operator"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/opt"
)

func init() {
	schedule.RegisterSliceDecoderBuilder("balance-region", func(args []string) schedule.ConfigDecoder {
		return func(v interface{}) error {
			return nil
		}
	})
	schedule.RegisterScheduler("balance-region", func(opController *schedule.OperatorController, storage *core.Storage, decoder schedule.ConfigDecoder) (schedule.Scheduler, error) {
		return newBalanceRegionScheduler(opController), nil
	})
}

const (
	// balanceRegionRetryLimit is the limit to retry schedule for selected store.
	balanceRegionRetryLimit = 10
	balanceRegionName       = "balance-region-scheduler"
)

type balanceRegionScheduler struct {
	*baseScheduler
	name         string
	opController *schedule.OperatorController
	// 存储“哪些store没资格参与本轮搬region”的清单
	// 内部有两个变量，分别表明是否被排除出source/target
	filters      []filter.Filter
}

// newBalanceRegionScheduler creates a scheduler that tends to keep regions on
// each store balanced.
func newBalanceRegionScheduler(opController *schedule.OperatorController, opts ...BalanceRegionCreateOption) schedule.Scheduler {
	base := newBaseScheduler(opController)
	s := &balanceRegionScheduler{
		baseScheduler: base,
		opController:  opController,
	}
	for _, opt := range opts {
		opt(s)
	}
	// 搬region时可能同时要转移leader（如果要删掉的peer刚好是这个region的leader）
	// 所以TransferLeader也要保守置true
	s.filters = []filter.Filter{filter.StoreStateFilter{
		ActionScope:    s.GetName(),
		TransferLeader: true,
		MoveRegion:     true,
	}}
	return s
}

// BalanceRegionCreateOption is used to create a scheduler with an option.
type BalanceRegionCreateOption func(s *balanceRegionScheduler)

func (s *balanceRegionScheduler) GetName() string {
	if s.name != "" {
		return s.name
	}
	return balanceRegionName
}

func (s *balanceRegionScheduler) GetType() string {
	return "balance-region"
}

func (s *balanceRegionScheduler) IsScheduleAllowed(cluster opt.Cluster) bool {
	return s.opController.OperatorCount(operator.OpRegion) < cluster.GetRegionScheduleLimit()
}

func (s *balanceRegionScheduler) Schedule(cluster opt.Cluster) *operator.Operator {
	stores := cluster.GetStores()
	sources := filter.SelectSourceStores(stores, s.filters, cluster)
	targets := filter.SelectTargetStores(stores, s.filters, cluster)

	// 源：数据量大的在前（从最重的开始往外搬）
	sort.Slice(sources, func(i, j int) bool {
		return sources[i].GetRegionSize() > sources[j].GetRegionSize()
	})
	// 目标：数据量小的在前（优先搬到最轻的）
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].GetRegionSize() < targets[j].GetRegionSize()
	})

	for _, source := range sources { // 从最重的store上，找一个能搬走的region
		sourceID := source.GetID()
		for i := 0; i < balanceRegionRetryLimit; i++ { // 有一定重试次数
			region := pickRegion(cluster, sourceID) // 随机挑选一个region，为它找目标store
			if region == nil { // 这台store上一个region都没有，不用重试了
				break
			}
			// 副本数不足的region应该由replica checker补副本，而不是在这里搬
			if len(region.GetPeers()) < cluster.GetMaxReplicas() {
				continue
			}
			if op := s.createOperator(cluster, region, source, targets); op != nil { // 搬成功了！
				return op
			}
		}
	}
	return nil
}

// pickRegion从这个store上挑一个要搬走的region
// 优先pending（往往意味着磁盘过载），其次follower，最后leader
func pickRegion(cluster opt.Cluster, storeID uint64) *core.RegionInfo {
	var region *core.RegionInfo

	cluster.GetPendingRegionsWithLock(storeID, func(container core.RegionsContainer) {
		region = container.RandomRegion(nil, nil)
	})
	if region != nil {
		return region
	}

	cluster.GetFollowersWithLock(storeID, func(container core.RegionsContainer) {
		region = container.RandomRegion(nil, nil)
	})
	if region != nil {
		return region
	}

	cluster.GetLeadersWithLock(storeID, func(container core.RegionsContainer) {
		region = container.RandomRegion(nil, nil)
	})
	return region
}

// createOperator为region选一个目标store，并生成“迁移peer”算子
func (s *balanceRegionScheduler) createOperator(cluster opt.Cluster, region *core.RegionInfo,
	source *core.StoreInfo, targets []*core.StoreInfo) *operator.Operator {
	sourceID := source.GetID()

	// targets已按region size升序
	for _, target := range targets {
		targetID := target.GetID()
		if targetID == sourceID {
			continue
		}
		// 目标上已经有这个region的副本了
		if region.GetStorePeer(targetID) != nil {
			continue
		}
		// 搬过去之后target必须仍然比source小，否则下一轮又要搬回来 → 来回震荡
		if source.GetRegionSize()-target.GetRegionSize() <= 2*region.GetApproximateSize() {
			continue
		}

		newPeer, err := cluster.AllocPeer(targetID)
		if err != nil {
			return nil
		}
		op, err := operator.CreateMovePeerOperator("balance-region", cluster, region,
			operator.OpBalance, sourceID, targetID, newPeer.GetId())
		if err != nil {
			return nil
		}
		return op
	}
	return nil
}
