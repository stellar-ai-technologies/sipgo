package sipgo

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/emiago/sipgo/fakes"
	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/stretchr/testify/require"
)

type checkByeResponse struct {
	sip.ServerTransaction
	beforeWrite func()
}

func (tx checkByeResponse) Respond(res *sip.Response) error {
	tx.beforeWrite()
	return tx.ServerTransaction.Respond(res)
}

func TestDialogServerReadByeCompletion(t *testing.T) {
	for _, name := range []string{"success", "write failure", "invalid CSeq", "unknown dialog"} {
		t.Run(name, func(t *testing.T) {
			invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "TLS", "127.0.0.1:5090")
			invite.AppendHeader(&sip.ContactHeader{Address: sip.Uri{Host: "127.0.0.1", Port: 5090}})
			inviteTx := siptest.NewServerTxRecorder(invite)
			t.Cleanup(inviteTx.Terminate)
			cache := NewDialogServerCache(nil, sip.ContactHeader{})
			dialog, err := cache.ReadInvite(invite, inviteTx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = dialog.Close() })
			dialog.setState(sip.DialogStateConfirmed)
			res := sip.NewResponseFromRequest(dialog.InviteRequest, 200, "OK", nil)
			require.NoError(t, inviteTx.Respond(res))
			bye := newByeRequestUAC(dialog.InviteRequest, res, nil)
			bye.CSeq().SeqNo++
			if name == "invalid CSeq" {
				bye.CSeq().SeqNo = invite.CSeq().SeqNo - 1
			}
			if name == "unknown dialog" {
				bye.To().Params.Add("tag", "unrelated-dialog")
			}

			var response bytes.Buffer
			writer := io.Writer(&response)
			if name == "write failure" {
				r, w := io.Pipe()
				t.Cleanup(func() { _ = r.Close() })
				require.NoError(t, w.Close())
				writer = w
			}
			conn := &sip.TCPConnection{Conn: &fakes.TCPConn{Writer: writer}}
			conn.Ref(1)
			byeTx := sip.NewServerTx("bye", bye, conn, slog.Default())
			require.NoError(t, byeTx.Init())
			t.Cleanup(byeTx.Terminate)

			err = cache.ReadBye(bye, checkByeResponse{byeTx, func() {
				require.Equal(t, sip.DialogStateEnded, dialog.LoadState())
				require.ErrorIs(t, context.Cause(dialog.Context()), context.Canceled)
			}})
			switch name {
			case "invalid CSeq", "unknown dialog":
				if name == "invalid CSeq" {
					require.ErrorIs(t, err, ErrDialogInvalidCseq)
				} else {
					require.ErrorIs(t, err, ErrDialogDoesNotExists)
				}
				require.Equal(t, sip.DialogStateConfirmed, dialog.LoadState())
				require.NoError(t, dialog.Context().Err())
				require.Same(t, dialog, cache.loadDialog(dialog.ID))
				require.Empty(t, response.String())
				select {
				case <-inviteTx.Done():
					t.Fatal("invalid BYE terminated the INVITE transaction")
				default:
				}
				return
			case "write failure":
				require.ErrorIs(t, err, sip.ErrTransactionTransport)
			default:
				require.NoError(t, err)
				require.Contains(t, response.String(), "SIP/2.0 200 OK")
			}

			// Diago closes media after ReadBye returns, so completion must already be visible.
			require.Equal(t, sip.DialogStateEnded, dialog.LoadState())
			select {
			case <-dialog.Context().Done():
			default:
				t.Fatal("valid BYE left the dialog context live")
			}
			require.Nil(t, cache.loadDialog(dialog.ID))
			select {
			case <-inviteTx.Done():
			default:
				t.Fatal("valid BYE did not terminate the INVITE transaction")
			}
		})
	}
}

func TestDialogClientReadByeResponseFailureCleanup(t *testing.T) {
	invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "TLS", "127.0.0.1:5090")
	inviteConn := &sip.TCPConnection{Conn: &fakes.TCPConn{Writer: io.Discard}}
	inviteConn.Ref(1)
	inviteTx := sip.NewClientTx("invite", invite, inviteConn, slog.Default())
	require.NoError(t, inviteTx.Init())
	t.Cleanup(inviteTx.Terminate)
	closed := false
	dialog := &DialogClientSession{
		Dialog:   Dialog{InviteRequest: invite},
		inviteTx: inviteTx,
		onClose:  func() { closed = true },
	}
	dialog.InitWithState(sip.DialogStateConfirmed)
	bye := newByeRequestUAC(invite, sip.NewResponseFromRequest(invite, 200, "OK", nil), nil)
	r, w := io.Pipe()
	t.Cleanup(func() { _ = r.Close() })
	require.NoError(t, w.Close())
	conn := &sip.TCPConnection{Conn: &fakes.TCPConn{Writer: w}}
	conn.Ref(1)
	byeTx := sip.NewServerTx("bye", bye, conn, slog.Default())
	require.NoError(t, byeTx.Init())
	t.Cleanup(byeTx.Terminate)

	err := dialog.ReadBye(bye, byeTx)
	require.ErrorIs(t, err, sip.ErrTransactionTransport)
	require.Equal(t, sip.DialogStateEnded, dialog.LoadState())
	require.Error(t, dialog.Context().Err())
	require.True(t, closed, "a failed BYE response must still remove the dialog")
	select {
	case <-inviteTx.Done():
	default:
		t.Fatal("failed BYE response left the INVITE transaction alive")
	}
}

type byeRequester func(*sip.Request) (sip.ClientTransaction, error)

func (f byeRequester) Request(_ context.Context, req *sip.Request) (sip.ClientTransaction, error) {
	return f(req)
}

type byeTransaction struct {
	sip.ClientTransaction
	responses chan *sip.Response
	done      chan struct{}
	err       error
}

func (tx *byeTransaction) Responses() <-chan *sip.Response { return tx.responses }
func (tx *byeTransaction) Done() <-chan struct{}           { return tx.done }
func (tx *byeTransaction) Err() error                      { return tx.err }
func (tx *byeTransaction) Terminate() {
	select {
	case <-tx.done:
	default:
		close(tx.done)
	}
}

func TestDialogLocalBye(t *testing.T) {
	for _, role := range []string{"UAS", "UAC"} {
		for _, tc := range []struct {
			name    string
			code    int
			wantErr error
		}{
			{"success", 200, nil},
			{"dialog gone", 481, nil},
			{"request timeout", 408, nil},
			{"transport failure", 0, sip.ErrTransactionTransport},
			{"transaction timeout", 0, sip.ErrTransactionTimeout},
			{"no response", 0, context.DeadlineExceeded},
			{"cancelled", 0, context.Canceled},
			{"crossed BYEs", 481, nil},
		} {
			t.Run(role+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				client := testClient(t, func(req *sip.Request) *sip.Response {
					return sip.NewResponseFromRequest(req, 200, "OK", nil)
				})
				t.Cleanup(func() { _ = client.UserAgent.Close() })
				var dialog *Dialog
				var bye func(context.Context) error
				var readBye func(*sip.Request, sip.ServerTransaction) error
				var inviteTx sip.Transaction
				var onClose *func()
				var cached func() bool
				if role == "UAS" {
					s, cache := establishedServerDialog(t, client)
					dialog, bye, readBye, inviteTx, onClose = &s.Dialog, s.Bye, s.ReadBye, s.inviteTx, &s.onClose
					cached = func() bool { return cache.loadDialog(s.ID) != nil }
				} else {
					invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "UDP", "127.0.0.1:5090")
					invite.AppendHeader(&sip.ContactHeader{Address: sip.Uri{Host: "127.0.0.1", Port: 5090}})
					cache := NewDialogClientCache(client, sip.ContactHeader{})
					s, err := cache.WriteInvite(ctx, invite)
					require.NoError(t, err)
					t.Cleanup(s.inviteTx.Terminate)
					require.NoError(t, s.WaitAnswer(ctx, AnswerOptions{}))
					dialog, bye, readBye, inviteTx, onClose = &s.Dialog, s.Bye, s.ReadBye, s.inviteTx, &s.onClose
					cached = func() bool { return cache.loadDialog(s.ID) != nil }
				}
				dialog.setState(sip.DialogStateConfirmed)
				require.True(t, cached())
				require.False(t, dialog.IsTerminating())
				var events []string
				dialog.OnState(func(state sip.DialogState) {
					require.ErrorIs(t, dialog.Context().Err(), context.Canceled)
					events = append(events, state.String())
				})
				closeDialog := *onClose
				*onClose = func() {
					events = append(events, "close")
					closeDialog()
				}

				requests := 0
				tx := &byeTransaction{responses: make(chan *sip.Response, 2), done: make(chan struct{})}
				client.TxRequester = byeRequester(func(req *sip.Request) (sip.ClientTransaction, error) {
					requests++
					require.Equal(t, 1, requests)
					require.Equal(t, sip.BYE, req.Method)
					require.True(t, dialog.IsTerminating())
					if tc.name == "crossed BYEs" {
						require.NoError(t, bye(ctx), "second local BYE while the first is outstanding")
						require.Empty(t, events)
						peer := newByeRequestUAC(dialog.InviteRequest, dialog.InviteResponse, nil)
						peer.CSeq().SeqNo++
						peerTx := siptest.NewServerTxRecorder(req)
						defer peerTx.Terminate()
						require.NoError(t, readBye(peer, peerTx))
						require.Equal(t, 200, peerTx.Result()[0].StatusCode)
					}
					switch tc.wantErr {
					case sip.ErrTransactionTransport:
						return nil, tc.wantErr
					case sip.ErrTransactionTimeout:
						tx.err = tc.wantErr
						close(tx.done)
					case context.Canceled:
						cancel()
					case nil:
						tx.responses <- sip.NewResponseFromRequest(req, 100, "Trying", nil)
						tx.responses <- sip.NewResponseFromRequest(req, tc.code, "Final", nil)
					}
					return tx, nil
				})

				if tc.wantErr == context.DeadlineExceeded {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, 10*time.Millisecond)
					defer stop()
				}
				err := bye(ctx)
				switch {
				case tc.wantErr != nil:
					require.ErrorIs(t, err, tc.wantErr)
				case tc.code == 200:
					require.NoError(t, err)
				default:
					var response ErrDialogResponse
					require.ErrorAs(t, err, &response)
					require.Equal(t, tc.code, response.Res.StatusCode)
					require.Contains(t, err.Error(), "BYE failed")
				}
				if err == nil || tc.name == "crossed BYEs" {
					require.ErrorIs(t, context.Cause(dialog.Context()), context.Canceled)
				} else {
					require.ErrorIs(t, context.Cause(dialog.Context()), err)
				}
				select {
				case <-inviteTx.Done():
				default:
					t.Fatal("INVITE transaction still live")
				}
				if tc.wantErr != sip.ErrTransactionTransport {
					select {
					case <-tx.Done():
					default:
						t.Fatal("BYE transaction still live")
					}
				}
				dialog.setState(sip.DialogStateConfirmed) // late ACK
				require.NoError(t, bye(ctx))
				require.Equal(t, sip.DialogStateEnded, dialog.LoadState())
				require.False(t, cached())
				require.Equal(t, []string{"Ended", "close"}, events)
				require.Equal(t, 1, requests)
			})
		}
	}
}

func establishedServerDialog(t *testing.T, client *Client) (*DialogServerSession, *DialogServerCache) {
	t.Helper()
	invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "UDP", "127.0.0.1:5090")
	invite.AppendHeader(&sip.ContactHeader{Address: sip.Uri{Host: "127.0.0.1", Port: 5090}})
	tx := siptest.NewServerTxRecorder(invite)
	t.Cleanup(tx.Terminate)
	cache := NewDialogServerCache(client, sip.ContactHeader{})
	s, err := cache.ReadInvite(invite, tx)
	require.NoError(t, err)
	s.InviteResponse = sip.NewResponseFromRequest(s.InviteRequest, 200, "OK", nil)
	s.setState(sip.DialogStateEstablished)
	require.NoError(t, tx.Respond(s.InviteResponse))
	return s, cache
}

func TestDialogServerByeAfterLostACK(t *testing.T) {
	requests := 0
	client := testClient(t, func(req *sip.Request) *sip.Response {
		requests++
		return sip.NewResponseFromRequest(req, 481, "Dialog gone", nil)
	})
	defer client.UserAgent.Close()
	s, cache := establishedServerDialog(t, client)

	expired, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	require.ErrorIs(t, s.Bye(expired), context.DeadlineExceeded)
	// INVITE termination and cancellation are now both ready.
	require.ErrorIs(t, s.Bye(expired), context.DeadlineExceeded)
	require.Zero(t, requests)
	require.Equal(t, sip.DialogStateEstablished, s.LoadState())
	require.False(t, s.IsTerminating())
	require.NoError(t, s.Context().Err())
	require.Same(t, s, cache.loadDialog(s.ID))

	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	var response ErrDialogResponse
	require.ErrorAs(t, s.Bye(ctx), &response)
	require.Equal(t, 481, response.Res.StatusCode)
	require.Equal(t, 1, requests)
	require.ErrorIs(t, s.Context().Err(), context.Canceled)
	require.Nil(t, cache.loadDialog(s.ID))
}

func TestDialogClientEarlyByeSendFailure(t *testing.T) {
	invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "UDP", "127.0.0.1:5090")
	inviteTx := &byeTransaction{done: make(chan struct{})}
	defer inviteTx.Terminate()
	client := &Client{TxRequester: byeRequester(func(*sip.Request) (sip.ClientTransaction, error) {
		return nil, sip.ErrTransactionTransport
	})}
	s := &DialogClientSession{
		Dialog:   Dialog{InviteRequest: invite, InviteResponse: sip.NewResponseFromRequest(invite, 180, "Ringing", nil)},
		UA:       &DialogUA{Client: client},
		inviteTx: inviteTx,
	}
	s.onClose = func() { t.Fatal("closed an early dialog with a live INVITE") }
	s.Init()
	require.ErrorIs(t, s.Bye(context.Background()), sip.ErrTransactionTransport)
	require.NoError(t, s.Context().Err())
	select {
	case <-inviteTx.Done():
		t.Fatal("failed early BYE terminated the pending INVITE")
	default:
	}
}

func TestDialogServerLateAckLeavesByeBudget(t *testing.T) {
	client := testClient(t, func(req *sip.Request) *sip.Response {
		return sip.NewResponseFromRequest(req, 200, "OK", nil)
	})
	defer client.UserAgent.Close()
	s, _ := establishedServerDialog(t, client)
	require.NoError(t, s.ReadAck(newAckRequestUAC(s.InviteRequest, s.InviteResponse, nil), nil))

	wait, cancel := context.WithCancel(context.Background())
	require.NoError(t, s.WaitForAck(wait))
	cancel()
	require.False(t, s.IsTerminating())
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	require.NoError(t, s.Bye(ctx))
	require.ErrorIs(t, s.Context().Err(), context.Canceled)
}
