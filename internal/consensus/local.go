package consensus

import (
	"context"
	"crypto/rand"
	"sync"
	"time"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// Local is the state of a node on its own: commands are applied to the store directly, one after the other, with
// the next index. There is no log to replay; the store is all there is.
type Local struct {
	Store *store.Store
	mu    sync.Mutex
}

// Channels returns the channel tree.
func (l *Local) Channels() ([]store.Channel, error) { return l.Store.Channels() }

// Propose stamps and applies cmd.
func (l *Local) Propose(ctx context.Context, cmd *storev1.Command) (*storev1.Result, error) {
	if len(cmd.Id) == 0 {
		cmd.Id = make([]byte, 16)
		rand.Read(cmd.Id)
	}
	if cmd.ProposedAtUnixMs == 0 {
		cmd.ProposedAtUnixMs = time.Now().UnixMilli()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.Store.Apply(l.Store.Applied()+1, cmd)
}

// Channels returns the channel tree; with Propose and the user lookups, Node is the voice server's state in a cluster.
func (n *Node) Channels() ([]store.Channel, error) { return n.store.Channels() }

// UserByCert, UserByName, UserByID and RegisteredUsers read the registered users from the store.
func (n *Node) UserByCert(h string) (store.User, bool)    { return n.store.UserByCert(h) }
func (n *Node) UserByName(name string) (store.User, bool) { return n.store.UserByName(name) }
func (n *Node) UserByID(id uint32) (store.User, bool)     { return n.store.UserByID(id) }
func (n *Node) RegisteredUsers() ([]store.User, error)    { return n.store.Users() }
func (n *Node) Bans() ([]*storev1.Ban, error)             { return n.store.Bans() }
func (n *Node) Tree() (acl.Tree, error)                   { return n.store.Tree() }

func (l *Local) UserByCert(h string) (store.User, bool)    { return l.Store.UserByCert(h) }
func (l *Local) UserByName(name string) (store.User, bool) { return l.Store.UserByName(name) }
func (l *Local) UserByID(id uint32) (store.User, bool)     { return l.Store.UserByID(id) }
func (l *Local) RegisteredUsers() ([]store.User, error)    { return l.Store.Users() }
func (l *Local) Bans() ([]*storev1.Ban, error)             { return l.Store.Bans() }
func (l *Local) Tree() (acl.Tree, error)                   { return l.Store.Tree() }

// Statuses and StatusOf read the statuses from the store (ADR-0038).
func (l *Local) Statuses() (map[string]store.Status, error)   { return l.Store.Statuses() }
func (l *Local) StatusOf(h string) (store.StatusEntry, error) { return l.Store.StatusOf(h) }
func (n *Node) Statuses() (map[string]store.Status, error)    { return n.store.Statuses() }
func (n *Node) StatusOf(h string) (store.StatusEntry, error)  { return n.store.StatusOf(h) }

// Equipment reads the rooms' and floors' equipment from the store (ADR-0038).
func (l *Local) Equipment() (map[uint32]store.Equipment, error) { return l.Store.Equipment() }
func (n *Node) Equipment() (map[uint32]store.Equipment, error)  { return n.store.Equipment() }

// Tasks reads the task board's requests from the store (ADR-0038).
func (l *Local) Tasks() ([]*foundationv1.TaskRequest, error) { return l.Store.Tasks() }
func (n *Node) Tasks() ([]*foundationv1.TaskRequest, error)  { return n.store.Tasks() }

// Textures and Texture read the registered users' avatars (ADR-0041).
func (l *Local) Textures() (map[uint32][]byte, error) { return l.Store.Textures() }
func (n *Node) Textures() (map[uint32][]byte, error)  { return n.store.Textures() }
func (l *Local) Texture(id uint32) ([]byte, error)    { return l.Store.Texture(id) }
func (n *Node) Texture(id uint32) ([]byte, error)     { return n.store.Texture(id) }

// Keys are the keys of paired browsers (ADR-0038).
func (l *Local) Keys() ([]store.Key, error) { return l.Store.Keys() }
func (n *Node) Keys() ([]store.Key, error)  { return n.store.Keys() }
