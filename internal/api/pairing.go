package api

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// pairing serves the keys of paired browsers (ADR-0038). Reads are in the snapshot; touch and notice look at the
// stored keys first and propose only when something would change, so connecting does not grow the log.
type pairing struct{ s *Server }

func (p *pairing) keys() ([]store.Key, error) {
	if p.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	return p.s.cfg.State.Keys()
}

func (p *pairing) key(hash string) (store.Key, bool, error) {
	all, err := p.keys()
	if err != nil {
		return store.Key{}, false, err
	}
	for _, k := range all {
		if k.TokenSHA256 == hash {
			return k, true, nil
		}
	}
	return store.Key{}, false, nil
}

// run applies cmd, stamped with the node's clock, and turns refusals into the API's codes.
func (p *pairing) run(ctx context.Context, actor *foundationv1.Actor, cmd *storev1.Command) (*storev1.Result, error) {
	cfg := p.s.cfg
	if cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	if cfg.Live.Minority() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("this node is outside the majority and takes no changes"))
	}
	if cmd.ProposedAtUnixMs == 0 {
		cmd.ProposedAtUnixMs = p.s.now().UnixMilli()
	}
	if actor != nil {
		cmd.Actor = &storev1.Actor{CertHash: actor.GetCertHash(), Session: actor.GetSession()}
	}
	res, err := cfg.State.Propose(ctx, cmd)
	switch {
	case errors.Is(err, consensus.ErrUnavailable):
		return nil, connect.NewError(connect.CodeUnavailable, err)
	case err != nil:
		return nil, err
	case res.GetError() == "":
		return res, nil
	}
	code := connect.CodeInvalidArgument
	switch res.GetCode() {
	case "not-found":
		code = connect.CodeNotFound
	case "exists":
		code = connect.CodeAlreadyExists
	}
	return nil, connect.NewError(code, errors.New(res.GetError()))
}

func firstKey(res *storev1.Result) *foundationv1.DeviceKey {
	if len(res.GetKeys()) == 0 {
		return nil
	}
	return res.GetKeys()[0]
}

func (p *pairing) IssueKey(ctx context.Context, req *connect.Request[foundationv1.IssueKeyRequest]) (*connect.Response[foundationv1.IssueKeyResponse], error) {
	m := req.Msg
	if !store.ValidTokenHash(m.GetTokenSha256()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a key needs the token's SHA-256 in 64 lower-case hex digits"))
	}
	if _, err := actorHash(&foundationv1.Actor{CertHash: m.GetCertHash()}); err != nil {
		return nil, err
	}
	res, err := p.run(ctx, nil, &storev1.Command{Command: &storev1.Command_KeyIssue{KeyIssue: &storev1.KeyIssue{
		TokenSha256: m.GetTokenSha256(), CertHash: m.GetCertHash(), Name: m.GetName(), Device: m.GetDevice()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.IssueKeyResponse{Position: p.s.position(), Key: firstKey(res)}), nil
}

func (p *pairing) TouchKey(ctx context.Context, req *connect.Request[foundationv1.TouchKeyRequest]) (*connect.Response[foundationv1.TouchKeyResponse], error) {
	m := req.Msg
	k, ok, err := p.key(m.GetTokenSha256())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no such key"))
	}
	now := p.s.now().UnixMilli()
	if !k.NeedsTouch(m.GetDevice(), now) {
		return connect.NewResponse(&foundationv1.TouchKeyResponse{Position: p.s.position(), Key: k.Proto()}), nil
	}
	res, err := p.run(ctx, nil, &storev1.Command{ProposedAtUnixMs: now, Command: &storev1.Command_KeyTouch{KeyTouch: &storev1.KeyTouch{
		TokenSha256: m.GetTokenSha256(), Device: m.GetDevice()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.TouchKeyResponse{Position: p.s.position(), Key: firstKey(res)}), nil
}

func (p *pairing) NoticeKeys(ctx context.Context, req *connect.Request[foundationv1.NoticeKeysRequest]) (*connect.Response[foundationv1.NoticeKeysResponse], error) {
	m := req.Msg
	all, err := p.keys()
	if err != nil {
		return nil, err
	}
	now := p.s.now().UnixMilli()
	due := false
	for _, k := range all {
		if k.CertHash == m.GetCertHash() && k.Unnoticed(m.GetAddress(), now) {
			due = true
			break
		}
	}
	if !due {
		return connect.NewResponse(&foundationv1.NoticeKeysResponse{Position: p.s.position()}), nil
	}
	res, err := p.run(ctx, nil, &storev1.Command{ProposedAtUnixMs: now, Command: &storev1.Command_KeyNotice{KeyNotice: &storev1.KeyNotice{
		CertHash: m.GetCertHash(), Address: m.GetAddress()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.NoticeKeysResponse{Position: p.s.position(), Keys: res.GetKeys()}), nil
}

// RevokeKey checks on this node who may: whoever holds the token, the key's owner, or someone connected with Write on
// the root channel (ADR-0015 in the server).
func (p *pairing) RevokeKey(ctx context.Context, req *connect.Request[foundationv1.RevokeKeyRequest]) (*connect.Response[foundationv1.RevokeKeyResponse], error) {
	m := req.Msg
	var target store.Key
	found := false
	switch which := m.GetKey().(type) {
	case *foundationv1.RevokeKeyRequest_TokenSha256:
		k, ok, err := p.key(which.TokenSha256)
		if err != nil {
			return nil, err
		}
		target, found = k, ok
	case *foundationv1.RevokeKeyRequest_Id:
		all, err := p.keys()
		if err != nil {
			return nil, err
		}
		for _, k := range all {
			if len(which.Id) == 16 && k.ID() == which.Id {
				target, found = k, true
				break
			}
		}
		if found && target.CertHash != m.GetActor().GetCertHash() {
			hash, err := actorHash(m.GetActor())
			if err != nil {
				return nil, err
			}
			if p.s.cfg.Sessions == nil || !p.s.cfg.Sessions.SessionWrite(hash, m.GetActor().GetSession(), store.Root) {
				return nil, connect.NewError(connect.CodePermissionDenied, errors.New("someone else's key needs the actor connected with Write on the root channel"))
			}
		}
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name the key by its token hash or its id"))
	}
	if !found {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no such key"))
	}
	res, err := p.run(ctx, m.GetActor(), &storev1.Command{Command: &storev1.Command_KeyRevoke{KeyRevoke: &storev1.KeyRevoke{TokenSha256: target.TokenSHA256}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.RevokeKeyResponse{Position: p.s.position(), Key: firstKey(res)}), nil
}

// ImportKeys takes the service's tokens.json over once (ADR-0038).
func (p *pairing) ImportKeys(ctx context.Context, req *connect.Request[foundationv1.ImportKeysRequest]) (*connect.Response[foundationv1.ImportKeysResponse], error) {
	all, err := p.keys()
	if err != nil {
		return nil, err
	}
	if len(all) > 0 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("keys are stored already"))
	}
	res, err := p.run(ctx, nil, &storev1.Command{Command: &storev1.Command_KeyImport{KeyImport: &storev1.KeyImport{Keys: req.Msg.GetKeys()}}})
	if err != nil {
		var ce *connect.Error
		if errors.As(err, &ce) && ce.Code() == connect.CodeInvalidArgument {
			return nil, connect.NewError(connect.CodeFailedPrecondition, ce.Unwrap())
		}
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ImportKeysResponse{Position: p.s.position(), Imported: res.GetImported()}), nil
}
