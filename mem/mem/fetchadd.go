package mem

import (
	"reflect"

	"github.com/sarchlab/akita/v4/mem/vm"
	"github.com/sarchlab/akita/v4/sim"
)

// FetchAddReq atomically adds Operand to an aligned little-endian uint64.
// Its DataReadyRsp carries the previous eight bytes.
type FetchAddReq struct {
	sim.MsgMeta
	Address, Operand uint64
	PID              vm.PID
}

// NewFetchAddReq creates a fixed-width request for a capable cache.
func NewFetchAddReq(src, dst sim.RemotePort, pid vm.PID, address, operand uint64) *FetchAddReq {
	if address%8 != 0 {
		panic("unaligned fetch-add")
	}
	r := &FetchAddReq{Address: address, Operand: operand, PID: pid}
	r.ID = sim.GetIDGenerator().Generate()
	r.Src, r.Dst = src, dst
	r.TrafficBytes = accessReqByteOverhead + 8
	r.TrafficClass = reflect.TypeOf(FetchAddReq{}).String()
	return r
}

func (r *FetchAddReq) Meta() *sim.MsgMeta  { return &r.MsgMeta }
func (r *FetchAddReq) GetAddress() uint64  { return r.Address }
func (r *FetchAddReq) GetByteSize() uint64 { return 8 }
func (r *FetchAddReq) GetPID() vm.PID      { return r.PID }
func (r *FetchAddReq) Clone() sim.Msg {
	clone := *r
	clone.ID = sim.GetIDGenerator().Generate()
	return &clone
}
