package api

import (
	"context"
	"errors"
	"io"
	"io/fs"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
)

// Files by content hash (ADR-0038): the service uploads what people pin and downloads what they open.

type blobs struct{ s *Server }

const chunkSize = 64 << 10

func (b *blobs) store() (*blob.Store, error) {
	if b.s.cfg.Blobs == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no files"))
	}
	return b.s.cfg.Blobs, nil
}

// maxBlob is the largest file the building takes; 10 MB without a setting.
func (b *blobs) maxBlob() uint64 {
	if b.s.cfg.MaxBlob != nil {
		return b.s.cfg.MaxBlob()
	}
	return 10 << 20
}

// chunkReader hands the stream's chunks to the blob store as one reader.
type chunkReader struct {
	stream *connect.ClientStream[foundationv1.PutBlobRequest]
	buf    []byte
}

func (c *chunkReader) Read(p []byte) (int, error) {
	for len(c.buf) == 0 {
		if !c.stream.Receive() {
			if err := c.stream.Err(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		c.buf = c.stream.Msg().GetChunk()
	}
	n := copy(p, c.buf)
	c.buf = c.buf[n:]
	return n, nil
}

func (b *blobs) PutBlob(_ context.Context, stream *connect.ClientStream[foundationv1.PutBlobRequest]) (*connect.Response[foundationv1.PutBlobResponse], error) {
	st, err := b.store()
	if err != nil {
		return nil, err
	}
	if !stream.Receive() {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("no header"))
	}
	h := stream.Msg().GetHeader()
	if h == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("the first message is the header"))
	}
	if _, err := actorHash(h.GetActor()); err != nil {
		return nil, err
	}
	hash, err := st.Put(&chunkReader{stream: stream}, h.GetSize(), b.maxBlob())
	switch {
	case errors.Is(err, blob.ErrTooLarge):
		return nil, connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, blob.ErrShort):
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	case err != nil:
		return nil, err
	}
	return connect.NewResponse(&foundationv1.PutBlobResponse{Hash: hash, Size: h.GetSize()}), nil
}

func (b *blobs) GetBlob(ctx context.Context, req *connect.Request[foundationv1.GetBlobRequest], stream *connect.ServerStream[foundationv1.GetBlobResponse]) error {
	st, err := b.store()
	if err != nil {
		return err
	}
	f, size, err := st.Open(req.Msg.GetHash())
	if errors.Is(err, fs.ErrNotExist) && b.s.cfg.FetchBlob != nil {
		// Not here yet (posted on another node a moment ago, or missed): take it from a peer, then serve it.
		if b.s.cfg.FetchBlob(ctx, req.Msg.GetHash()) == nil {
			f, size, err = st.Open(req.Msg.GetHash())
		}
	}
	if errors.Is(err, fs.ErrNotExist) {
		return connect.NewError(connect.CodeNotFound, errors.New("no such file on this node"))
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err := stream.Send(&foundationv1.GetBlobResponse{Part: &foundationv1.GetBlobResponse_Info{Info: &foundationv1.BlobInfo{Size: uint64(size)}}}); err != nil {
		return err
	}
	buf := make([]byte, chunkSize)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			if err := stream.Send(&foundationv1.GetBlobResponse{Part: &foundationv1.GetBlobResponse_Chunk{Chunk: buf[:n]}}); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}
