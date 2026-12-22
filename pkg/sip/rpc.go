package sip

import (
	"context"
	"strings"
	"unicode"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/livekit/roomrpc/siprpc"
	"github.com/livekit/psrpc"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/livekit/sipgo/sip"
)

// getHeadersIgnore is a set of header that are filtered out of the participant RPC response.
var getHeadersIgnore = map[string]struct{}{
	"route":               {},
	"record-route":        {},
	"via":                 {},
	"supported":           {},
	"accept":              {},
	"allow":               {},
	"allow-events":        {},
	"content-type":        {},
	"content-length":      {},
	"content-encoding":    {},
	"content-disposition": {},
	"cseq":                {},
	"event":               {},
	"expires":             {},
	"session-expires":     {},
	"min-se":              {},
	"max-forwards":        {},
}

func rpcGetHeaders(ctx context.Context, cc Signaling, r *siprpc.GetRemoteHeadersV1Request) (*siprpc.GetRemoteHeadersV1Response, error) {
	var (
		only map[string]struct{}
		skip map[string]struct{}
	)
	if list := r.Include; len(list) != 0 {
		only = make(map[string]struct{}, len(list))
		for _, h := range list {
			only[strings.ToLower(h)] = struct{}{}
		}
	}
	if list := r.Exclude; len(list) != 0 {
		skip = make(map[string]struct{}, len(list))
		for _, h := range list {
			skip[strings.ToLower(h)] = struct{}{}
		}
	}
	out := make(map[string]string)
	for _, h := range cc.RemoteHeaders() {
		name := strings.ToLower(h.Name())
		if _, ok := getHeadersIgnore[name]; ok {
			continue
		}
		if _, ok := skip[name]; ok {
			continue
		}
		if _, ok := only[name]; !ok && only != nil {
			continue
		}
		out[h.Name()] = h.Value()
	}
	return &siprpc.GetRemoteHeadersV1Response{
		Headers: out,
	}, nil
}

// EndCallOptions are the agent-provided parameters of the lk.sip.EndCall RPC.
type EndCallOptions struct {
	Headers    map[string]string // extra headers to send to the SIP peer
	Code       sip.StatusCode    // final status for an unanswered inbound call; zero keeps the service default
	StatusText string            // custom reason phrase for Code; empty uses the standard phrase
}

func rpcEndCall(ctx context.Context, call CallInterface, r *siprpc.EndCallV1Request) (*siprpc.EndCallV1Response, error) {
	code, err := endCallStatusCode(r.GetStatusCode())
	if err != nil {
		return nil, err
	}
	reason := r.GetStatusReason()
	if reason != "" && code == 0 {
		return nil, psrpc.NewErrorf(psrpc.InvalidArgument, "status_reason requires status_code")
	}
	if strings.ContainsFunc(reason, unicode.IsControl) {
		// The reason phrase goes into the SIP status line verbatim; control
		// characters would allow response splitting.
		return nil, psrpc.NewErrorf(psrpc.InvalidArgument, "status_reason must not contain control characters")
	}
	err = call.EndCall(ctx, EndCallOptions{
		Headers:    r.Headers,
		Code:       code,
		StatusText: reason,
	})
	if err != nil {
		return nil, err
	}
	return &siprpc.EndCallV1Response{}, nil
}

// endCallStatusCode validates the requested final SIP status. Zero means the
// caller did not choose one and the service default applies. Only final
// 4xx/5xx/6xx responses are allowed: provisional, successful and redirect
// responses are not a refusal of an INVITE this service handles.
func endCallStatusCode(code livekit.SIPStatusCode) (sip.StatusCode, error) {
	if code == livekit.SIPStatusCode_SIP_STATUS_UNKNOWN {
		return 0, nil
	}
	if code < 400 || code > 699 {
		return 0, psrpc.NewErrorf(psrpc.InvalidArgument, "status_code must be a final 4xx, 5xx or 6xx SIP status, got %d", int(code))
	}
	return sip.StatusCode(code), nil
}

func registerSignalingRPC(r RoomInterface, cc Signaling) error {
	err := lksdk.RegisterRPCMethodJSON(r, "lk.sip.GetRemoteHeaders", func(ctx context.Context, r *siprpc.GetRemoteHeadersV1Request) (*siprpc.GetRemoteHeadersV1Response, error) {
		return rpcGetHeaders(ctx, cc, r)
	})
	if err != nil {
		return err
	}
	return nil
}

type CallInterface interface {
	EndCall(ctx context.Context, opts EndCallOptions) error
}

func registerCallRPC(r RoomInterface, call CallInterface) error {
	err := lksdk.RegisterRPCMethodJSON(r, "lk.sip.EndCall", func(ctx context.Context, r *siprpc.EndCallV1Request) (*siprpc.EndCallV1Response, error) {
		return rpcEndCall(ctx, call, r)
	})
	if err != nil {
		return err
	}
	return nil
}
