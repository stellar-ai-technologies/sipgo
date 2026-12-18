package sipgo

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/emiago/sipgo/sip"
)

var (
	ErrDialogOutsideDialog   = errors.New("Call/Transaction Outside Dialog")
	ErrDialogDoesNotExists   = errors.New("Call/Transaction Does Not Exist")
	ErrDialogInviteNoContact = errors.New("no Contact header")
	ErrDialogInvalidCseq     = errors.New("invalid CSEQ number")
)

type ErrDialogResponse struct {
	Res *sip.Response
}

func (e ErrDialogResponse) Error() string {
	if cseq := e.Res.CSeq(); cseq != nil && cseq.MethodName == sip.BYE {
		return fmt.Sprintf("BYE failed with response: %s", e.Res.StartLine())
	}
	return fmt.Sprintf("Invite failed with response: %s", e.Res.StartLine())
}

type DialogStateFn func(s sip.DialogState)
type Dialog struct {
	ID string

	// InviteRequest is set when dialog is created. It is not thread safe!
	// Use it only as read only and use methods to change headers
	InviteRequest *sip.Request

	// lastCSeqNo is set for every request within dialog except ACK CANCEL
	lastCSeqNo   atomic.Uint32
	remoteCSeqNo atomic.Uint32

	// InviteResponse is last response received or sent. It is not thread safe!
	// Use it only as read only and do not change values
	InviteResponse *sip.Response

	state      atomic.Int32
	byeStarted atomic.Bool
	closed     atomic.Bool

	ctx    context.Context
	cancel context.CancelCauseFunc

	onStatePointer atomic.Pointer[DialogStateFn]
}

// Init setups dialog state
func (d *Dialog) Init() {
	d.ctx, d.cancel = context.WithCancelCause(context.Background())
	d.state = atomic.Int32{}
	d.byeStarted = atomic.Bool{}
	d.closed = atomic.Bool{}
	d.lastCSeqNo = atomic.Uint32{}

	// We may have sequence number initialized
	if cseq := d.InviteRequest.CSeq(); cseq != nil {
		d.lastCSeqNo.Store(cseq.SeqNo)
		d.remoteCSeqNo.Store(cseq.SeqNo)
	}
	d.onStatePointer = atomic.Pointer[DialogStateFn]{}
}

func (d *Dialog) OnState(f DialogStateFn) {
	for {
		current := d.onStatePointer.Load()
		newCB := f
		if current != nil {
			cb := *current
			newCB = func(s sip.DialogState) {
				f(s)
				cb(s)
			}
		}
		if d.onStatePointer.CompareAndSwap(current, &newCB) {
			return
		}
	}

}

func (d *Dialog) OnStateReplay(f DialogStateFn) sip.DialogState {
	d.OnState(f)
	state := d.LoadState()
	f(state)
	return state
}

func (d *Dialog) InitWithState(s sip.DialogState) {
	d.Init()
	d.state.Store(int32(s))
}

func (d *Dialog) setState(s sip.DialogState) {
	d.setStateWithCause(s, nil)
}

func (d *Dialog) endWithCause(err error) {
	d.setStateWithCause(sip.DialogStateEnded, err)
}

func (d *Dialog) setStateWithCause(s sip.DialogState, err error) {
	// Ended is terminal. A late ACK must not resurrect a cleared dialog.
	for {
		old := d.LoadState()
		if old == s || old == sip.DialogStateEnded {
			return
		}
		if d.state.CompareAndSwap(int32(old), int32(s)) {
			break
		}
	}
	if s == sip.DialogStateEnded {
		d.cancel(err)
	}
	if f := d.onStatePointer.Load(); f != nil {
		(*f)(s)
	}
}

// Claim the local BYE only once it is eligible to go on the wire. In
// particular, timing out waiting for an ACK still leaves a BYE to send.
func (d *Dialog) beginBye() bool {
	return d.byeStarted.CompareAndSwap(false, true) && d.LoadState() != sip.DialogStateEnded
}

// IsTerminating reports whether the dialog has ended or a final local BYE
// has started. In-dialog requests may arrive before the BYE reply.
func (d *Dialog) IsTerminating() bool {
	return d.byeStarted.Load() || d.LoadState() == sip.DialogStateEnded
}

func waitBye(ctx context.Context, tx sip.ClientTransaction) error {
	for {
		select {
		case res := <-tx.Responses():
			if res.IsProvisional() {
				continue
			}
			if !res.IsSuccess() {
				return ErrDialogResponse{res}
			}
			return nil
		case <-tx.Done():
			if err := tx.Err(); err != nil {
				return err
			}
			return sip.ErrTransactionTerminated
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Err returns error that caused dialog termination
func (d *Dialog) err() error {
	return context.Cause(d.Context())
}

func (d *Dialog) LoadState() sip.DialogState {
	return sip.DialogState(d.state.Load())
}

func (d *Dialog) StateRead() <-chan sip.DialogState {
	ch := make(chan sip.DialogState, 5)
	d.OnState(func(s sip.DialogState) {
		select {
		case ch <- s:
		default:
		}
	})

	return ch
}

func (d *Dialog) CSEQ() uint32 {
	return d.lastCSeqNo.Load()
}

func (d *Dialog) Context() context.Context {
	return d.ctx
}

func (d *Dialog) ReadRequest(req *sip.Request, tx sip.ServerTransaction) error {
	// UAS role of dialog SHOULD be
	// prepared to receive and process requests with CSeq values more than
	// one higher than the previous received request.
	oldCseq := d.remoteCSeqNo.Load()
	newSeqNo := req.CSeq().SeqNo
	if newSeqNo < oldCseq {
		return ErrDialogInvalidCseq
	}

	// 	A UAS that receives a second INVITE before it sends the final
	//    response to a first INVITE with a lower CSeq sequence number on the
	//    same dialog MUST return a 500 (Server Internal Error) respons
	if !d.remoteCSeqNo.CompareAndSwap(oldCseq, newSeqNo) {
		return ErrDialogInvalidCseq
	}

	return nil
}
