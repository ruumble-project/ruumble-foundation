package wire

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleudp"
)

func TestTypeOfFollowsMumblesNumbers(t *testing.T) {
	for _, tc := range []struct {
		m    proto.Message
		want Type
	}{
		{&mumbleproto.Version{}, TypeVersion},
		{&mumbleproto.UDPTunnel{}, TypeUDPTunnel},
		{&mumbleproto.ServerSync{}, TypeServerSync},
		{&mumbleproto.ChannelRemove{}, TypeChannelRemove},
		{&mumbleproto.ChannelState{}, TypeChannelState},
		{&mumbleproto.UserRemove{}, TypeUserRemove},
		{&mumbleproto.CryptSetup{}, TypeCryptSetup},
		{&mumbleproto.PermissionQuery{}, TypePermissionQuery},
		{&mumbleproto.CodecVersion{}, TypeCodecVersion},
		{&mumbleproto.ServerConfig{}, TypeServerConfig},
	} {
		if got, ok := TypeOf(tc.m); !ok || got != tc.want {
			t.Errorf("%T: type %d, %v; want %d", tc.m, got, ok, tc.want)
		}
	}
	if _, ok := TypeOf(&mumbleproto.UserState_VolumeAdjustment{}); ok {
		t.Error("a nested message got a type")
	}
	if _, ok := TypeOf(&mumbleudp.Audio{}); ok {
		t.Error("a message of MumbleUDP.proto got a type")
	}
}
