package shardctrler

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
)

type ShardCtrler struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	// Your data here.
	configs   []Config // indexed by config num
	persister *raft.Persister
	lastSeq   map[int64]int
	waitChs   map[int]chan OpResult
}

type Op struct {
	// Your data here.
	OpType   string // "Join", "Leave", "Move", "Query"
	ClientId int64
	SeqId    int
	Servers  map[int][]string // Join
	GIDs     []int            // Leave
	Shard    int              // Move
	GID      int              // Move
	Num      int              // Query
}

type OpResult struct {
	ClientId    int64
	SeqId       int
	WrongLeader bool
	Err         Err
	Config      Config
}

func (sc *ShardCtrler) submitOp(op Op) OpResult {
	index, _, isLeader := sc.rf.Start(op)
	if !isLeader {
		return OpResult{WrongLeader: true}
	}

	sc.mu.Lock()
	ch := make(chan OpResult, 1)
	if sc.waitChs != nil {
		sc.waitChs[index] = ch
	}
	sc.mu.Unlock()

	defer func() {
		sc.mu.Lock()
		delete(sc.waitChs, index)
		sc.mu.Unlock()
	}()

	select {
	case res := <-ch:
		// 防止旧 Leader 提交失败后，相同 index 被新 Leader 的其他命令覆盖
		if res.ClientId != op.ClientId || res.SeqId != op.SeqId {
			return OpResult{WrongLeader: true}
		}
		return res
	case <-time.After(500 * time.Millisecond):
		return OpResult{WrongLeader: true}
	}
}

func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	op := Op{
		OpType:   "Join",
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
		Servers:  args.Servers,
	}
	res := sc.submitOp(op)
	reply.WrongLeader = res.WrongLeader
	reply.Err = res.Err
}

func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	op := Op{
		OpType:   "Leave",
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
		GIDs:     args.GIDs,
	}
	res := sc.submitOp(op)
	reply.WrongLeader = res.WrongLeader
	reply.Err = res.Err
}

func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	op := Op{
		OpType:   "Move",
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
		Shard:    args.Shard,
		GID:      args.GID,
	}
	res := sc.submitOp(op)
	reply.WrongLeader = res.WrongLeader
	reply.Err = res.Err
}

func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	op := Op{
		OpType: "Query",
		Num:    args.Num,
	}
	res := sc.submitOp(op)
	reply.WrongLeader = res.WrongLeader
	reply.Err = res.Err
	reply.Config = res.Config
}

func (sc *ShardCtrler) applier() {
	for !sc.killed() {
		msg := <-sc.applyCh
		if !msg.CommandValid {
			continue
		}

		op := msg.Command.(Op)
		sc.mu.Lock()

		res := OpResult{
			ClientId: op.ClientId,
			SeqId:    op.SeqId,
			Err:      OK,
		}

		if op.OpType == "Query" {
			idx := op.Num
			if idx < 0 || idx >= len(sc.configs) {
				idx = len(sc.configs) - 1
			}
			res.Config = sc.cloneConfig(sc.configs[idx])
		} else if op.SeqId > sc.lastSeq[op.ClientId] {
			switch op.OpType {
			case "Join":
				sc.applyJoin(op.Servers)
			case "Leave":
				sc.applyLeave(op.GIDs)
			case "Move":
				sc.applyMove(op.Shard, op.GID)
			}
			sc.lastSeq[op.ClientId] = op.SeqId
		}

		if ch, ok := sc.waitChs[msg.CommandIndex]; ok {
			ch <- res
		}
		sc.mu.Unlock()
	}
}

func (sc *ShardCtrler) cloneConfig(cfg Config) Config {
	newCfg := Config{
		Num:    cfg.Num,
		Shards: cfg.Shards,
		Groups: make(map[int][]string, len(cfg.Groups)),
	}
	for gid, servers := range cfg.Groups {
		s := make([]string, len(servers))
		copy(s, servers)
		newCfg.Groups[gid] = s
	}
	return newCfg
}

func (sc *ShardCtrler) rebalance(shards [NShards]int, groups map[int][]string) [NShards]int {
	var newShards [NShards]int
	if len(groups) == 0 {
		return newShards
	}

	gids := make([]int, 0, len(groups))
	gidToShards := make(map[int][]int, len(groups))
	for gid := range groups {
		gids = append(gids, gid)
		gidToShards[gid] = nil
	}
	sort.Ints(gids)

	var unassigned []int
	for shard, gid := range shards {
		if _, ok := groups[gid]; ok {
			gidToShards[gid] = append(gidToShards[gid], shard)
		} else {
			unassigned = append(unassigned, shard)
		}
	}

	avg := NShards / len(gids)
	rem := NShards % len(gids)

	// 先回收超出目标数量的分片
	for i, gid := range gids {
		target := avg
		if i < rem {
			target++
		}
		if len(gidToShards[gid]) > target {
			unassigned = append(unassigned, gidToShards[gid][target:]...)
			gidToShards[gid] = gidToShards[gid][:target]
		}
	}

	// 再将未分配的分片补齐到不足目标数量的组
	for i, gid := range gids {
		target := avg
		if i < rem {
			target++
		}
		need := target - len(gidToShards[gid])
		if need > 0 {
			gidToShards[gid] = append(gidToShards[gid], unassigned[:need]...)
			unassigned = unassigned[need:]
		}
	}

	for gid, assigned := range gidToShards {
		for _, shard := range assigned {
			newShards[shard] = gid
		}
	}
	return newShards
}

func (sc *ShardCtrler) applyJoin(servers map[int][]string) {
	newCfg := sc.cloneConfig(sc.configs[len(sc.configs)-1])
	newCfg.Num++
	for gid, srvs := range servers {
		s := make([]string, len(srvs))
		copy(s, srvs)
		newCfg.Groups[gid] = s
	}
	newCfg.Shards = sc.rebalance(newCfg.Shards, newCfg.Groups)
	sc.configs = append(sc.configs, newCfg)
}

func (sc *ShardCtrler) applyLeave(gids []int) {
	newCfg := sc.cloneConfig(sc.configs[len(sc.configs)-1])
	newCfg.Num++
	for _, gid := range gids {
		delete(newCfg.Groups, gid)
	}
	newCfg.Shards = sc.rebalance(newCfg.Shards, newCfg.Groups)
	sc.configs = append(sc.configs, newCfg)
}

func (sc *ShardCtrler) applyMove(shard int, gid int) {
	newCfg := sc.cloneConfig(sc.configs[len(sc.configs)-1])
	newCfg.Num++
	newCfg.Shards[shard] = gid
	sc.configs = append(sc.configs, newCfg)
}

// the tester calls Kill() when a ShardCtrler instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (sc *ShardCtrler) Kill() {
	atomic.StoreInt32(&sc.dead, 1)
	sc.rf.Kill()
	// Your code here, if desired.
}

func (sc *ShardCtrler) killed() bool {
	z := atomic.LoadInt32(&sc.dead)
	return z == 1
}

// needed by shardkv tester
func (sc *ShardCtrler) Raft() *raft.Raft {
	return sc.rf
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant shardctrler service.
// me is the index of the current server in servers[].
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	sc := new(ShardCtrler)
	sc.me = me

	sc.configs = make([]Config, 1)
	sc.configs[0].Groups = map[int][]string{}
	sc.lastSeq = make(map[int64]int)
	sc.waitChs = make(map[int]chan OpResult)

	labgob.Register(Op{})
	sc.applyCh = make(chan raft.ApplyMsg)
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)
	sc.persister = persister

	go sc.applier()
	return sc
}
