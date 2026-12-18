package murmur

import (
	"bytes"
	"compress/zlib"
	"database/sql"
	"encoding/binary"
	"fmt"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// legacyTextureSize is the old raw avatar, 600 x 60 pixels of 32-bit BGRA (spec/rules/mumble-textures.md 4.3).
const legacyTextureSize = 144000

// qCompress packs b as Qt's qCompress does: the uncompressed length as a 4-byte big-endian number, then a zlib stream.
func qCompress(b []byte) []byte {
	var out bytes.Buffer
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(b)))
	out.Write(n[:])
	w := zlib.NewWriter(&out)
	w.Write(b)
	w.Close()
	return out.Bytes()
}

// ReadTextures reads the avatars of the first virtual server of a Murmur 1.5 database, by user id, as
// spec/rules/mumble-textures.md 5.3 says: no avatar for NULL or empty, a raw legacy image compressed as Murmur serves
// it, anything else unchanged, and never one for SuperUser.
func ReadTextures(path string) ([]*storev1.UserTexture, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var version string
	if err := db.QueryRow(`SELECT value FROM meta WHERE keystring = 'version'`).Scan(&version); err != nil || version != "9" {
		return nil, fmt.Errorf("%s: not a Murmur 1.5 database (schema version 9)", path)
	}
	var srv int64
	if err := db.QueryRow(`SELECT min(server_id) FROM servers`).Scan(&srv); err != nil {
		return nil, err
	}
	rows, err := db.Query(`SELECT user_id, texture FROM users WHERE server_id = ? AND user_id > 0 AND texture IS NOT NULL AND length(texture) > 0 ORDER BY user_id`, srv)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*storev1.UserTexture
	for rows.Next() {
		var id uint32
		var b []byte
		if err := rows.Scan(&id, &b); err != nil {
			return nil, err
		}
		if len(b) == legacyTextureSize {
			b = qCompress(b)
		}
		out = append(out, &storev1.UserTexture{UserId: id, Texture: b})
	}
	return out, rows.Err()
}
