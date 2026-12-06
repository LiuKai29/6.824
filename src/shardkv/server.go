package shardkv

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
	"6.824/shardctrler"
)

const (
	OpGet          = "Get"
	OpPut          = "Put"
	OpAppend       = "Append"
	OpConfigChange = "ConfigChange"
	OpInsertShard  = "InsertShard"
)

type ShardStatus int

const (
	Serving   ShardStatus = iota // 正常对外提供服务
	Pulling                      // 正在从旧组拉取数据，暂不服务
	BePulling                    // 已不再属于本组，保留数据等待新组拉取
)

type Shard struct {
	Data   map[string]string
	Status ShardStatus
}

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	OpType   string
	Key      string
	Value    string
	ClientId int64
	SeqId    int

	// ConfigChange
	Config shardctrler.Config

	// InsertShard
	ConfigNum int
	Shard     int
	ShardData map[string]string
	LastSeq   map[int64]int
}

type OpResult struct {
	ClientId int64
	SeqId    int
	Value    string
	Err      Err
}

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // snapshot if log grows this big

	// Your definitions here.
	dead        int32 // set by Kill()
	mck         *shardctrler.Clerk
	shards      [shardctrler.NShards]Shard
	lastSeq     map[int64]int
	waitChs     map[int]chan OpResult
	persister   *raft.Persister
	lastApplied int
	config      shardctrler.Config
	prevConfig  shardctrler.Config
}

func (kv *ShardKV) canServeLocked(shard int) bool {
	return kv.config.Shards[shard] == kv.gid && kv.shards[shard].Status == Serving
}

func (kv *ShardKV) submitOp(op Op) OpResult {
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		return OpResult{Err: ErrWrongLeader}
	}

	kv.mu.Lock()
	ch := make(chan OpResult, 1)
	if kv.waitChs != nil {
		kv.waitChs[index] = ch
	}
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		delete(kv.waitChs, index)
		kv.mu.Unlock()
	}()

	select {
	case res := <-ch:
		// 防止旧 Leader 提交失败后，相同 index 被新 Leader 的其他命令覆盖
		if res.ClientId != op.ClientId || res.SeqId != op.SeqId {
			return OpResult{Err: ErrWrongLeader}
		}
		return res
	case <-time.After(500 * time.Millisecond):
		return OpResult{Err: ErrWrongLeader}
	}
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	kv.mu.Lock()
	if !kv.canServeLocked(key2shard(args.Key)) {
		kv.mu.Unlock()
		reply.Err = ErrWrongGroup
		return
	}
	kv.mu.Unlock()

	op := Op{
		OpType:   OpGet,
		Key:      args.Key,
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
	}
	res := kv.submitOp(op)
	reply.Err = res.Err
	reply.Value = res.Value
}

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	kv.mu.Lock()
	if !kv.canServeLocked(key2shard(args.Key)) {
		kv.mu.Unlock()
		reply.Err = ErrWrongGroup
		return
	}
	kv.mu.Unlock()

	op := Op{
		OpType:   args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
	}
	res := kv.submitOp(op)
	reply.Err = res.Err
}

func (kv *ShardKV) PullShard(args *PullShardArgs, reply *PullShardReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.config.Num < args.ConfigNum {
		reply.Err = ErrWrongLeader
		return
	}

	reply.Err = OK
	reply.Data = make(map[string]string, len(kv.shards[args.Shard].Data))
	for k, v := range kv.shards[args.Shard].Data {
		reply.Data[k] = v
	}
	reply.LastSeq = make(map[int64]int, len(kv.lastSeq))
	for cid, seq := range kv.lastSeq {
		reply.LastSeq[cid] = seq
	}
}

// the tester calls Kill() when a ShardKV instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (kv *ShardKV) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

func (kv *ShardKV) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

func (kv *ShardKV) applyClientOpLocked(op Op) OpResult {
	res := OpResult{
		ClientId: op.ClientId,
		SeqId:    op.SeqId,
		Err:      OK,
	}

	shard := key2shard(op.Key)
	if !kv.canServeLocked(shard) {
		res.Err = ErrWrongGroup
		return res
	}

	if op.OpType == OpGet {
		if val, ok := kv.shards[shard].Data[op.Key]; ok {
			res.Value = val
		} else {
			res.Err = ErrNoKey
		}
		return res
	}

	if op.SeqId > kv.lastSeq[op.ClientId] {
		if kv.shards[shard].Data == nil {
			kv.shards[shard].Data = make(map[string]string)
		}
		switch op.OpType {
		case OpPut:
			kv.shards[shard].Data[op.Key] = op.Value
		case OpAppend:
			kv.shards[shard].Data[op.Key] += op.Value
		}
		kv.lastSeq[op.ClientId] = op.SeqId
	}
	return res
}

func (kv *ShardKV) applyConfigChangeLocked(newConfig shardctrler.Config) {
	if newConfig.Num != kv.config.Num+1 {
		return
	}
	kv.prevConfig = kv.config
	kv.config = newConfig
	for s := 0; s < shardctrler.NShards; s++ {
		oldGid := kv.prevConfig.Shards[s]
		newGid := kv.config.Shards[s]
		if oldGid != kv.gid && newGid == kv.gid {
			if oldGid == 0 {
				kv.shards[s].Status = Serving
			} else {
				kv.shards[s].Status = Pulling
			}
		} else if oldGid == kv.gid && newGid != kv.gid {
			kv.shards[s].Status = BePulling
		}
	}
}

func (kv *ShardKV) applyInsertShardLocked(op Op) {
	if op.ConfigNum != kv.config.Num || kv.shards[op.Shard].Status != Pulling {
		return
	}
	newData := make(map[string]string, len(op.ShardData))
	for k, v := range op.ShardData {
		newData[k] = v
	}
	kv.shards[op.Shard].Data = newData
	kv.shards[op.Shard].Status = Serving
	for cid, seq := range op.LastSeq {
		if seq > kv.lastSeq[cid] {
			kv.lastSeq[cid] = seq
		}
	}
}

func (kv *ShardKV) applier() {
	for !kv.killed() {
		msg := <-kv.applyCh
		// 处理 Snapshot 情况
		if msg.SnapshotValid {
			kv.mu.Lock()
			if kv.rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
				kv.lastApplied = msg.SnapshotIndex
				r := bytes.NewBuffer(msg.Snapshot)
				d := labgob.NewDecoder(r)
				var shards [shardctrler.NShards]Shard
				var lastSeq map[int64]int
				var config shardctrler.Config
				var prevConfig shardctrler.Config
				if d.Decode(&shards) == nil &&
					d.Decode(&lastSeq) == nil &&
					d.Decode(&config) == nil &&
					d.Decode(&prevConfig) == nil {
					kv.shards = shards
					kv.lastSeq = lastSeq
					kv.config = config
					kv.prevConfig = prevConfig
				}
			}
			kv.mu.Unlock()
			continue
		}

		if !msg.CommandValid {
			continue
		}

		op := msg.Command.(Op)
		kv.mu.Lock()

		var res OpResult
		switch op.OpType {
		case OpGet, OpPut, OpAppend:
			res = kv.applyClientOpLocked(op)
		case OpConfigChange:
			kv.applyConfigChangeLocked(op.Config)
		case OpInsertShard:
			kv.applyInsertShardLocked(op)
		}

		kv.lastApplied = msg.CommandIndex
		if ch, ok := kv.waitChs[msg.CommandIndex]; ok {
			ch <- res
		}
		kv.mu.Unlock()
	}
}

func (kv *ShardKV) configPoller() {
	for !kv.killed() {
		if _, isLeader := kv.rf.GetState(); isLeader {
			kv.mu.Lock()
			canPullNext := true
			for s := 0; s < shardctrler.NShards; s++ {
				if kv.shards[s].Status == Pulling {
					canPullNext = false
					break
				}
			}
			nextNum := kv.config.Num + 1
			kv.mu.Unlock()

			if canPullNext {
				newConfig := kv.mck.Query(nextNum)
				if newConfig.Num == nextNum {
					kv.rf.Start(Op{
						OpType: OpConfigChange,
						Config: newConfig,
					})
				}
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
}

func (kv *ShardKV) pullShards() {
	for !kv.killed() {
		if _, isLeader := kv.rf.GetState(); isLeader {
			kv.mu.Lock()
			type pullTask struct {
				shard   int
				servers []string
			}
			var tasks []pullTask
			configNum := kv.config.Num
			for s := 0; s < shardctrler.NShards; s++ {
				if kv.shards[s].Status == Pulling {
					gid := kv.prevConfig.Shards[s]
					srvs := kv.prevConfig.Groups[gid]
					srvsCopy := make([]string, len(srvs))
					copy(srvsCopy, srvs)
					tasks = append(tasks, pullTask{shard: s, servers: srvsCopy})
				}
			}
			kv.mu.Unlock()

			var wg sync.WaitGroup
			for _, task := range tasks {
				wg.Add(1)
				go func(t pullTask) {
					defer wg.Done()
					args := PullShardArgs{
						ConfigNum: configNum,
						Shard:     t.shard,
					}
					for _, srvName := range t.servers {
						srv := kv.make_end(srvName)
						var reply PullShardReply
						if srv.Call("ShardKV.PullShard", &args, &reply) && reply.Err == OK {
							kv.rf.Start(Op{
								OpType:    OpInsertShard,
								ConfigNum: configNum,
								Shard:     t.shard,
								ShardData: reply.Data,
								LastSeq:   reply.LastSeq,
							})
							return
						}
					}
				}(task)
			}
			wg.Wait()
		}
		time.Sleep(80 * time.Millisecond)
	}
}

// maxraftstate 与 persister.RaftStateSize() 进行比较
// 超过时使用 rf.Snapshot() 进行快照，maxraftstate == -1 时不需要快照
func (kv *ShardKV) checkSnapshot() {
	for !kv.killed() {
		kv.mu.Lock()
		if kv.maxraftstate != -1 && kv.lastApplied > 0 && kv.persister.RaftStateSize() > kv.maxraftstate {
			w := new(bytes.Buffer)
			e := labgob.NewEncoder(w)
			e.Encode(kv.shards)
			e.Encode(kv.lastSeq)
			e.Encode(kv.config)
			e.Encode(kv.prevConfig)
			data := w.Bytes()
			kv.rf.Snapshot(kv.lastApplied, data)
		}
		kv.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

// servers[] contains the ports of the servers in this group.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
//
// the k/v server should snapshot when Raft's saved state exceeds
// maxraftstate bytes, in order to allow Raft to garbage-collect its
// log. if maxraftstate is -1, you don't need to snapshot.
//
// gid is this group's GID, for interacting with the shardctrler.
//
// pass ctrlers[] to shardctrler.MakeClerk() so you can send
// RPCs to the shardctrler.
//
// make_end(servername) turns a server name from a
// Config.Groups[gid][i] into a labrpc.ClientEnd on which you can
// send RPCs. You'll need this to send RPCs to other groups.
//
// look at client.go for examples of how to use ctrlers[]
// and make_end() to send RPCs to the group owning a specific shard.
//
// StartServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})
	labgob.Register(shardctrler.Config{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers

	// Your initialization code here.
	kv.mck = shardctrler.MakeClerk(kv.ctrlers)
	for s := 0; s < shardctrler.NShards; s++ {
		kv.shards[s] = Shard{
			Data:   make(map[string]string),
			Status: Serving,
		}
	}
	kv.lastSeq = make(map[int64]int)
	kv.waitChs = make(map[int]chan OpResult)
	kv.persister = persister
	kv.lastApplied = 0

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	go kv.applier()
	go kv.configPoller()
	go kv.pullShards()
	if kv.maxraftstate != -1 {
		go kv.checkSnapshot()
	}

	return kv
}
