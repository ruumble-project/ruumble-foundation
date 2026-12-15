package api

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// The board (server ADR-0011, ADR-0014) and the building settings (ADR-0016): the node checks who acts against the
// live state (board.proto), builds what needs it, and the store applies.

// BoardState is what the board reads of the stored state.
type BoardState interface {
	Posts(channel uint32) ([]*foundationv1.Post, *foundationv1.Pin, error)
	Post(id string) (*foundationv1.Post, bool, error)
	TicketSources() ([]*foundationv1.TicketSource, []*foundationv1.ForgottenProject, error)
	BoardStats() ([]*foundationv1.ChannelStats, uint64, error)
	GoneFloors() ([]*foundationv1.GoneFloor, error)
	Settings() (*foundationv1.BuildingSettings, error)
	HasPosts() (bool, error)
}

type board struct{ s *Server }

func (b *board) state() (BoardState, error) {
	if b.s.cfg.Board == nil || b.s.cfg.State == nil || b.s.cfg.Sessions == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no board"))
	}
	return b.s.cfg.Board, nil
}

// present is the acting person when their session is in a room with a board, and that room.
func (b *board) present(a *foundationv1.Actor) (*foundationv1.Person, uint32, error) {
	hash, err := actorHash(a)
	if err != nil {
		return nil, 0, err
	}
	if _, err := b.state(); err != nil {
		return nil, 0, err
	}
	ch, name, ok := b.s.cfg.Sessions.SessionAt(hash, a.GetSession())
	if !ok {
		return nil, 0, connect.NewError(connect.CodePermissionDenied, errors.New("the actor needs to be connected"))
	}
	if !store.IsRoom(b.s.cfg.Sessions.Channels(), ch) {
		return nil, 0, connect.NewError(connect.CodePermissionDenied, errors.New("the actor is not in a room with a board"))
	}
	return &foundationv1.Person{CertHash: hash, Name: name}, ch, nil
}

// inPostRoom is the acting person when they are present in the post's room, and the post.
func (b *board) inPostRoom(a *foundationv1.Actor, id string) (*foundationv1.Person, *foundationv1.Post, error) {
	who, ch, err := b.present(a)
	if err != nil {
		return nil, nil, err
	}
	p, ok, err := b.s.cfg.Board.Post(id)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, connect.NewError(connect.CodeNotFound, errors.New("no such post"))
	}
	if p.ChannelId != ch {
		return nil, nil, connect.NewError(connect.CodePermissionDenied, errors.New("only someone in the post's room"))
	}
	return who, p, nil
}

// caretaker is the acting person when they have Write on the root channel (care and maintenance, ADR-0014).
func (b *board) caretaker(a *foundationv1.Actor) (*foundationv1.Person, error) {
	hash, err := actorHash(a)
	if err != nil {
		return nil, err
	}
	if _, err := b.state(); err != nil {
		return nil, err
	}
	_, name, ok := b.s.cfg.Sessions.SessionAt(hash, a.GetSession())
	if !ok || !b.s.cfg.Sessions.SessionWrite(hash, a.GetSession(), store.Root) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("care needs Write on the root channel"))
	}
	return &foundationv1.Person{CertHash: hash, Name: name}, nil
}

// run applies cmd for who and maps the store's refusals.
func (b *board) run(ctx context.Context, who *foundationv1.Person, session uint32, cmd *storev1.Command) (*storev1.Result, error) {
	if who != nil {
		cmd.Actor = &storev1.Actor{CertHash: who.CertHash, Session: session, Name: who.Name}
	}
	return (&tasks{b.s}).run(ctx, cmd)
}

func (b *board) ListPosts(_ context.Context, req *connect.Request[foundationv1.ListPostsRequest]) (*connect.Response[foundationv1.ListPostsResponse], error) {
	st, err := b.state()
	if err != nil {
		return nil, err
	}
	posts, pin, err := st.Posts(req.Msg.GetChannelId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ListPostsResponse{Position: b.s.position(), Posts: posts, Pin: pin}), nil
}

func (b *board) GetPost(_ context.Context, req *connect.Request[foundationv1.GetPostRequest]) (*connect.Response[foundationv1.GetPostResponse], error) {
	st, err := b.state()
	if err != nil {
		return nil, err
	}
	p, ok, err := st.Post(req.Msg.GetId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no such post"))
	}
	return connect.NewResponse(&foundationv1.GetPostResponse{Position: b.s.position(), Post: p}), nil
}

func (b *board) TicketSources(context.Context, *connect.Request[foundationv1.TicketSourcesRequest]) (*connect.Response[foundationv1.TicketSourcesResponse], error) {
	st, err := b.state()
	if err != nil {
		return nil, err
	}
	src, forgotten, err := st.TicketSources()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.TicketSourcesResponse{Position: b.s.position(), Sources: src, Forgotten: forgotten}), nil
}

func (b *board) BoardStats(context.Context, *connect.Request[foundationv1.BoardStatsRequest]) (*connect.Response[foundationv1.BoardStatsResponse], error) {
	st, err := b.state()
	if err != nil {
		return nil, err
	}
	stats, used, err := st.BoardStats()
	if err != nil {
		return nil, err
	}
	floors, err := st.GoneFloors()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.BoardStatsResponse{Position: b.s.position(), Channels: stats, UsedBytes: used, GoneFloors: floors}), nil
}

func (b *board) CreatePost(ctx context.Context, req *connect.Request[foundationv1.CreatePostRequest]) (*connect.Response[foundationv1.CreatePostResponse], error) {
	m := req.Msg
	who, ch, err := b.present(m.GetActor())
	if err != nil {
		return nil, err
	}
	if ch != m.GetChannelId() {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("only someone in the room posts there"))
	}
	if a := m.GetAttachment(); a != nil {
		if b.s.cfg.Blobs == nil || !b.s.cfg.Blobs.Has(a.GetBlobHash()) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("the file is not on this node; upload it first"))
		}
	}
	p := &foundationv1.Post{Id: newID(), ChannelId: ch, Kind: m.GetKind(), Text: m.GetText(), Language: m.GetLanguage(), Attachment: m.GetAttachment(), Author: who}
	res, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardPost{BoardPost: &storev1.BoardPost{Post: p}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.CreatePostResponse{Position: b.s.position(), Post: res.Post}), nil
}

func (b *board) CopyPost(ctx context.Context, req *connect.Request[foundationv1.CopyPostRequest]) (*connect.Response[foundationv1.CopyPostResponse], error) {
	m := req.Msg
	who, src, err := b.inPostRoom(m.GetActor(), m.GetPostId())
	if err != nil {
		return nil, err
	}
	chs := b.s.cfg.Sessions.Channels()
	target := m.GetTargetChannelId()
	if target == src.ChannelId || !store.IsRoom(chs, target) {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("the target is not another room with a board"))
	}
	if !b.s.cfg.Sessions.SessionEnter(who.CertHash, m.GetActor().GetSession(), target) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("the actor may not enter the target"))
	}
	// A copy of a copy keeps naming the original author; reactions and the pin stay behind.
	author := src.GetAuthor().GetName()
	if src.CopiedFrom != nil {
		author = src.CopiedFrom.AuthorName
	}
	p := &foundationv1.Post{Id: newID(), ChannelId: target, Kind: src.Kind, Text: src.Text, Language: src.Language, Attachment: src.Attachment, Author: who,
		CopiedFrom: &foundationv1.CopiedFrom{RoomName: chs[src.ChannelId].Name, AuthorName: author}}
	res, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardPost{BoardPost: &storev1.BoardPost{Post: p, Copy: true}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.CopyPostResponse{Position: b.s.position(), Post: res.Post}), nil
}

func (b *board) UpdatePost(ctx context.Context, req *connect.Request[foundationv1.UpdatePostRequest]) (*connect.Response[foundationv1.UpdatePostResponse], error) {
	m := req.Msg
	who, _, err := b.inPostRoom(m.GetActor(), m.GetId())
	if err != nil {
		return nil, err
	}
	res, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardUpdate{BoardUpdate: &storev1.BoardUpdate{
		Id: m.GetId(), Text: m.GetText(), Language: m.GetLanguage(), Version: m.GetVersion(), EditorName: who.Name}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.UpdatePostResponse{Position: b.s.position(), Post: res.Post}), nil
}

func (b *board) DeletePost(ctx context.Context, req *connect.Request[foundationv1.DeletePostRequest]) (*connect.Response[foundationv1.DeletePostResponse], error) {
	m := req.Msg
	who, p, err := b.inPostRoom(m.GetActor(), m.GetId())
	if err != nil {
		return nil, err
	}
	if p.GetAuthor().GetCertHash() != who.CertHash && !b.s.cfg.Sessions.SessionWrite(who.CertHash, m.GetActor().GetSession(), p.ChannelId) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("only the author or someone with Write deletes"))
	}
	if _, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardDelete{BoardDelete: &storev1.BoardDelete{Id: m.GetId()}}}); err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.DeletePostResponse{Position: b.s.position()}), nil
}

func (b *board) PinPost(ctx context.Context, req *connect.Request[foundationv1.PinPostRequest]) (*connect.Response[foundationv1.PinPostResponse], error) {
	m := req.Msg
	who, p, err := b.inPostRoom(m.GetActor(), m.GetPostId())
	if err != nil {
		return nil, err
	}
	if _, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardPin{BoardPin: &storev1.BoardPin{
		ChannelId: p.ChannelId, PostId: p.Id, Title: m.GetTitle(), ByName: who.Name}}}); err != nil {
		return nil, err
	}
	_, pin, err := b.s.cfg.Board.Posts(p.ChannelId)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.PinPostResponse{Position: b.s.position(), Pin: pin}), nil
}

func (b *board) UnpinPost(ctx context.Context, req *connect.Request[foundationv1.UnpinPostRequest]) (*connect.Response[foundationv1.UnpinPostResponse], error) {
	who, ch, err := b.present(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	if _, err := b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardUnpin{BoardUnpin: &storev1.BoardUnpin{ChannelId: ch}}}); err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.UnpinPostResponse{Position: b.s.position()}), nil
}

func (b *board) React(ctx context.Context, req *connect.Request[foundationv1.ReactRequest]) (*connect.Response[foundationv1.ReactResponse], error) {
	m := req.Msg
	who, _, err := b.inPostRoom(m.GetActor(), m.GetPostId())
	if err != nil {
		return nil, err
	}
	res, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardReact{BoardReact: &storev1.BoardReact{
		PostId: m.GetPostId(), Kind: m.GetKind(), On: m.GetOn(), Person: who}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ReactResponse{Position: b.s.position(), Post: res.Post}), nil
}

func (b *board) ClearRoom(ctx context.Context, req *connect.Request[foundationv1.ClearRoomRequest]) (*connect.Response[foundationv1.ClearRoomResponse], error) {
	who, err := b.caretaker(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	res, err := b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardClear{BoardClear: &storev1.BoardClear{ChannelId: req.Msg.GetChannelId()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ClearRoomResponse{Position: b.s.position(), Posts: res.Posts}), nil
}

func (b *board) PruneRoom(ctx context.Context, req *connect.Request[foundationv1.PruneRoomRequest]) (*connect.Response[foundationv1.PruneRoomResponse], error) {
	who, err := b.caretaker(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	res, err := b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardPrune{BoardPrune: &storev1.BoardPrune{
		ChannelId: req.Msg.GetChannelId(), Days: req.Msg.GetDays()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.PruneRoomResponse{Position: b.s.position(), Posts: res.Posts}), nil
}

func (b *board) MoveRoom(ctx context.Context, req *connect.Request[foundationv1.MoveRoomRequest]) (*connect.Response[foundationv1.MoveRoomResponse], error) {
	m := req.Msg
	who, err := b.caretaker(m.GetActor())
	if err != nil {
		return nil, err
	}
	chs := b.s.cfg.Sessions.Channels()
	if !store.IsRoom(chs, m.GetToChannelId()) || m.GetFromChannelId() == m.GetToChannelId() {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("the target is not another room with a board"))
	}
	from := chs[m.GetFromChannelId()].Name
	if stats, _, err := b.s.cfg.Board.BoardStats(); err == nil && from == "" {
		for _, s := range stats {
			if s.ChannelId == m.GetFromChannelId() {
				from = s.LastName
			}
		}
	}
	res, err := b.run(ctx, who, m.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardMove{BoardMove: &storev1.BoardMove{
		FromChannelId: m.GetFromChannelId(), ToChannelId: m.GetToChannelId(), FromName: from}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.MoveRoomResponse{Position: b.s.position(), Posts: res.Posts}), nil
}

// RemoveRooms removes the data only of channels that are no longer rooms.
func (b *board) RemoveRooms(ctx context.Context, req *connect.Request[foundationv1.RemoveRoomsRequest]) (*connect.Response[foundationv1.RemoveRoomsResponse], error) {
	who, err := b.caretaker(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	chs := b.s.cfg.Sessions.Channels()
	var ids []uint32
	for _, id := range req.Msg.GetChannelIds() {
		if !store.IsRoom(chs, id) {
			ids = append(ids, id)
		}
	}
	res, err := b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardRemoveRooms{BoardRemoveRooms: &storev1.BoardRemoveRooms{ChannelIds: ids}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.RemoveRoomsResponse{Position: b.s.position(), Posts: res.Posts}), nil
}

func (b *board) ForgetTickets(ctx context.Context, req *connect.Request[foundationv1.ForgetTicketsRequest]) (*connect.Response[foundationv1.ForgetTicketsResponse], error) {
	who, err := b.caretaker(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	if _, err := b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_BoardForgetTickets{BoardForgetTickets: &storev1.BoardForgetTickets{Projects: req.Msg.GetProjects()}}}); err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ForgetTicketsResponse{Position: b.s.position()}), nil
}

// ImportBoard takes the service's board.sqlite over once, after its files were uploaded (ADR-0038).
func (b *board) ImportBoard(ctx context.Context, req *connect.Request[foundationv1.ImportBoardRequest]) (*connect.Response[foundationv1.ImportBoardResponse], error) {
	st, err := b.state()
	if err != nil {
		return nil, err
	}
	if has, err := st.HasPosts(); err != nil {
		return nil, err
	} else if has {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("posts are stored already"))
	}
	m := req.Msg
	if len(m.GetPins()) != len(m.GetPinsChannelIds()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a channel for every pin"))
	}
	imp := &storev1.BoardImport{Posts: m.GetPosts(), Gone: m.GetGone(), Forgotten: m.GetForgotten(), Settings: m.GetSettings()}
	for i, p := range m.GetPins() {
		imp.Pins = append(imp.Pins, &storev1.BoardPin{ChannelId: m.GetPinsChannelIds()[i], PostId: p.GetPostId(), Title: p.GetTitle(), ByName: p.GetPinnedByName(), AtUnixMs: p.GetPinnedAtUnixMs()})
	}
	res, err := b.run(ctx, nil, 0, &storev1.Command{Command: &storev1.Command_BoardImport{BoardImport: imp}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ImportBoardResponse{Position: b.s.position(), Posts: res.Imported}), nil
}

type maintenance struct{ b *board }

func (m *maintenance) GetSettings(context.Context, *connect.Request[foundationv1.GetSettingsRequest]) (*connect.Response[foundationv1.GetSettingsResponse], error) {
	st, err := m.b.state()
	if err != nil {
		return nil, err
	}
	s, err := st.Settings()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.GetSettingsResponse{Position: m.b.s.position(), Settings: s, Defaults: store.SettingsDefaults()}), nil
}

func (m *maintenance) SetSettings(ctx context.Context, req *connect.Request[foundationv1.SetSettingsRequest]) (*connect.Response[foundationv1.SetSettingsResponse], error) {
	who, err := m.b.caretaker(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	if s := req.Msg.GetSettings(); s == nil || !store.ValidSettings(s) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a setting is outside its range"))
	}
	if _, err := m.b.run(ctx, who, req.Msg.GetActor().GetSession(), &storev1.Command{Command: &storev1.Command_SetBuildingSettings{SetBuildingSettings: &storev1.SetBuildingSettings{Settings: req.Msg.GetSettings()}}}); err != nil {
		return nil, err
	}
	s, err := m.b.s.cfg.Board.Settings()
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.SetSettingsResponse{Position: m.b.s.position(), Settings: s}), nil
}
