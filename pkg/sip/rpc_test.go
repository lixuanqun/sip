package sip

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/livekit/roomrpc/siprpc"
	"github.com/livekit/sipgo/sip"
)

// recordingCall captures what rpcEndCall forwards to the call.
type recordingCall struct {
	called bool
	opts   EndCallOptions
}

func (c *recordingCall) EndCall(_ context.Context, opts EndCallOptions) error {
	c.called = true
	c.opts = opts
	return nil
}

func TestRpcEndCallValidation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     livekit.SIPStatusCode
		reason   string
		wantErr  string // empty means the request must be accepted
		wantCode sip.StatusCode
		wantText string
	}{
		{name: "unset keeps the service default", code: livekit.SIPStatusCode_SIP_STATUS_UNKNOWN, wantCode: 0},
		{name: "forbidden with custom reason", code: livekit.SIPStatusCode_SIP_STATUS_FORBIDDEN, reason: "Outside business hours", wantCode: sip.StatusForbidden, wantText: "Outside business hours"},
		{name: "temporarily unavailable", code: livekit.SIPStatusCode_SIP_STATUS_TEMPORARILY_UNAVAILABLE, wantCode: sip.StatusTemporarilyUnavailable},
		{name: "busy here stays available", code: livekit.SIPStatusCode_SIP_STATUS_BUSY_HERE, wantCode: sip.StatusBusyHere},
		{name: "2xx is not a refusal", code: livekit.SIPStatusCode_SIP_STATUS_OK, wantErr: "status_code must be a final"},
		{name: "1xx is not a refusal", code: livekit.SIPStatusCode_SIP_STATUS_RINGING, wantErr: "status_code must be a final"},
		{name: "3xx is not a refusal", code: livekit.SIPStatusCode_SIP_STATUS_MOVED_PERMANENTLY, wantErr: "status_code must be a final"},
		{name: "reason without a code is rejected", code: livekit.SIPStatusCode_SIP_STATUS_UNKNOWN, reason: "Outside business hours", wantErr: "status_reason requires status_code"},
		{name: "control characters in the reason are rejected", code: livekit.SIPStatusCode_SIP_STATUS_FORBIDDEN, reason: "no\r\nX-Injected: yes", wantErr: "control characters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := &recordingCall{}
			_, err := rpcEndCall(context.Background(), call, &siprpc.EndCallV1Request{
				StatusCode:   tc.code,
				StatusReason: tc.reason,
			})
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				assert.False(t, call.called, "an invalid request must not reach the call")
				return
			}
			require.NoError(t, err)
			require.True(t, call.called)
			assert.Equal(t, tc.wantCode, call.opts.Code)
			assert.Equal(t, tc.wantText, call.opts.StatusText)
		})
	}
}

// An agent that ends an inbound call before it was answered chooses the final
// SIP status the caller receives (livekit/sip#1056): a deliberate refusal must
// not look like a busy line, or carriers and dialers keep retrying it.
func TestInboundEndCallStatus(t *testing.T) {
	// newRingingCall starts an inbound call that rings forever, so it is still
	// unanswered when the test ends it, and returns its server-side handle.
	newRingingCall := func(t *testing.T, cfg *serviceTestConfig) (*inboundCall, sip.ClientTransaction, context.Context) {
		t.Helper()
		if cfg == nil {
			cfg = &serviceTestConfig{}
		}
		cfg.GetRoom = newTestRoomConfig(&testRoomConfig{ringForever: true})
		st := NewServiceTest(t, cfg)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		t.Cleanup(cancel)

		call := newTestCall(st.TestUA, false)
		req, localSDP, err := call.Invite(nil)
		require.NoError(t, err)
		call.SetLocalSDP(localSDP)

		tx, err := st.TestUA.Client.TransactionRequest(req)
		require.NoError(t, err)
		t.Cleanup(tx.Terminate)

		res100 := getResponseOrFailTimeout(t, ctx, tx)
		require.Equal(t, sip.StatusCode(100), res100.StatusCode, "should receive 100 Trying")
		res180 := getResponseOrFailTimeout(t, ctx, tx)
		require.Equal(t, sip.StatusCode(180), res180.StatusCode, "should receive 180 Ringing")
		remoteTag, ok := res180.To().Params.Get("tag")
		require.True(t, ok, "remote tag should be present")
		call.SetRemoteTag(LocalTag(remoteTag))

		st.Manager.cmu.RLock()
		ic := st.Manager.byLocalTag[call.remoteTag]
		st.Manager.cmu.RUnlock()
		require.NotNil(t, ic, "the ringing call should be registered")
		return ic, tx, ctx
	}

	t.Run("custom code and reason", func(t *testing.T) {
		states := &recordingStateHandler{}
		ic, tx, ctx := newRingingCall(t, &serviceTestConfig{GetStateHandler: states.GetStateHandler()})

		require.NoError(t, ic.EndCall(ctx, EndCallOptions{
			Code:       sip.StatusForbidden,
			StatusText: "Outside business hours",
		}))

		res := getFinalResponseOrFail(t, ctx, tx)
		require.Equal(t, sip.StatusForbidden, res.StatusCode, "the caller must receive the chosen status")
		require.Equal(t, "Outside business hours", res.Reason, "the caller must receive the custom reason phrase")

		require.Eventually(t, func() bool {
			last := states.Last()
			return last != nil && last.EndedAtNs != 0
		}, 5*time.Second, 10*time.Millisecond, "the ended call should be reported")
		ended := states.Last()
		require.NotNil(t, ended.CallStatusCode, "CallStatusCode must be set")
		require.Equal(t, livekit.SIPStatusCode_SIP_STATUS_FORBIDDEN, ended.CallStatusCode.Code)
		require.Zero(t, ended.StartedAtNs, "call was never answered")
	})

	t.Run("custom code with the standard reason", func(t *testing.T) {
		ic, tx, ctx := newRingingCall(t, nil)

		require.NoError(t, ic.EndCall(ctx, EndCallOptions{Code: sip.StatusTemporarilyUnavailable}))

		res := getFinalResponseOrFail(t, ctx, tx)
		require.Equal(t, sip.StatusTemporarilyUnavailable, res.StatusCode)
		require.Equal(t, sipStatus(sip.StatusTemporarilyUnavailable), res.Reason, "the standard reason phrase must be used")
	})

	t.Run("no code keeps 486", func(t *testing.T) {
		ic, tx, ctx := newRingingCall(t, nil)

		require.NoError(t, ic.EndCall(ctx, EndCallOptions{}))

		res := getFinalResponseOrFail(t, ctx, tx)
		require.Equal(t, sip.StatusBusyHere, res.StatusCode, "an EndCall without a status keeps today's default")
	})
}
