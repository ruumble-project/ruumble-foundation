package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
)

func blobClient(t *testing.T, max uint64) foundationv1connect.BlobServiceClient {
	t.Helper()
	st, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, Blobs: st, MaxBlob: func() uint64 { return max }})
	return foundationv1connect.NewBlobServiceClient(hc, "http://foundation")
}

func put(t *testing.T, c foundationv1connect.BlobServiceClient, announced uint64, data []byte) (*connect.Response[foundationv1.PutBlobResponse], error) {
	t.Helper()
	s := c.PutBlob(context.Background())
	s.Send(&foundationv1.PutBlobRequest{Part: &foundationv1.PutBlobRequest_Header{Header: &foundationv1.BlobHeader{Actor: anna, Size: announced}}})
	for i := 0; i < len(data); i += 10_000 {
		s.Send(&foundationv1.PutBlobRequest{Part: &foundationv1.PutBlobRequest_Chunk{Chunk: data[i:min(i+10_000, len(data))]}})
	}
	return s.CloseAndReceive()
}

func TestBlobService(t *testing.T) {
	c := blobClient(t, 1<<20)
	data := bytes.Repeat([]byte{1, 2, 3, 4, 5, 6, 7}, 30_000) // 210 kB: several chunks both ways
	res, err := put(t, c, uint64(len(data)), data)
	sum := sha256.Sum256(data)
	if err != nil || res.Msg.Hash != hex.EncodeToString(sum[:]) || res.Msg.Size != uint64(len(data)) {
		t.Fatalf("put: %v %v", res, err)
	}
	stream, err := c.GetBlob(context.Background(), connect.NewRequest(&foundationv1.GetBlobRequest{Hash: res.Msg.Hash}))
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	var size uint64
	for stream.Receive() {
		if i := stream.Msg().GetInfo(); i != nil {
			size = i.Size
		}
		got = append(got, stream.Msg().GetChunk()...)
	}
	if stream.Err() != nil || size != uint64(len(data)) || !bytes.Equal(got, data) {
		t.Fatalf("get: size %d, %d bytes, %v", size, len(got), stream.Err())
	}
	if _, err := put(t, c, 2<<20, nil); codeOf(err) != connect.CodeResourceExhausted {
		t.Errorf("over the building's limit: %v", err)
	}
	if _, err := put(t, c, 10, []byte("12345")); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("fewer than announced: %v", err)
	}
	none, _ := c.GetBlob(context.Background(), connect.NewRequest(&foundationv1.GetBlobRequest{Hash: hex.EncodeToString(make([]byte, 32))}))
	for none.Receive() {
	}
	if codeOf(none.Err()) != connect.CodeNotFound {
		t.Errorf("unknown file: %v", none.Err())
	}
}

// A file the node lacks is taken from a peer first (ADR-0039, step 2), then served.
func TestGetBlobFetchesFromAPeer(t *testing.T) {
	st, err := blob.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("posted on the other node")
	sum := sha256.Sum256(data)
	want := hex.EncodeToString(sum[:])
	asked := 0
	fetch := func(_ context.Context, h string) error {
		asked++
		if h != want {
			return blob.ErrShort
		}
		_, err := st.Put(bytes.NewReader(data), uint64(len(data)), 1<<20)
		return err
	}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, Blobs: st, FetchBlob: fetch})
	c := foundationv1connect.NewBlobServiceClient(hc, "http://foundation")
	stream, err := c.GetBlob(context.Background(), connect.NewRequest(&foundationv1.GetBlobRequest{Hash: want}))
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for stream.Receive() {
		got = append(got, stream.Msg().GetChunk()...)
	}
	if stream.Err() != nil || !bytes.Equal(got, data) || asked != 1 {
		t.Fatalf("got %q, asked %d, %v", got, asked, stream.Err())
	}
	other := sha256.Sum256([]byte("nobody has it"))
	stream, err = c.GetBlob(context.Background(), connect.NewRequest(&foundationv1.GetBlobRequest{Hash: hex.EncodeToString(other[:])}))
	if err == nil {
		for stream.Receive() {
		}
		err = stream.Err()
	}
	if codeOf(err) != connect.CodeNotFound {
		t.Errorf("a file no peer has: %v", err)
	}
}
