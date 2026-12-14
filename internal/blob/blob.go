package blob

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"

	"github.com/klauspost/compress/zstd"
)

// Store is the content-addressed archive: identical bodies occupy one file, and the
// file name is the hash of the bytes, so a record's blob_path is self-verifying.
type Store struct {
	root string
	enc  *zstd.Encoder
}

func Open(root string) (*Store, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return nil, err
	}
	return &Store{root: root, enc: enc}, nil
}

func (s *Store) Root() string { return s.root }

// Put writes body if it is not already present and returns the relative path,
// the sha256 of the uncompressed body, and its size in bytes.
func (s *Store) Put(_ context.Context, body []byte) (string, string, int, error) {
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	rel := filepath.Join(hash[:2], hash+".zst")
	abs := filepath.Join(s.root, rel)

	if _, err := os.Stat(abs); err == nil {
		return rel, hash, len(body), nil
	}
	compressed := s.enc.EncodeAll(body, nil)

	tmp, err := os.CreateTemp(s.root, ".tmp-*")
	if err != nil {
		return "", "", 0, err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(compressed); err != nil {
		tmp.Close()
		return "", "", 0, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", "", 0, err
	}
	if err := tmp.Close(); err != nil {
		return "", "", 0, err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return "", "", 0, err
	}
	// Rename is atomic per file; a duplicate writer loses harmlessly.
	if err := os.Rename(tmp.Name(), abs); err != nil {
		if _, statErr := os.Stat(abs); statErr == nil {
			return rel, hash, len(body), nil
		}
		return "", "", 0, err
	}
	return rel, hash, len(body), nil
}

// Get reads and decompresses an archived body, verifying its hash.
func (s *Store) Get(_ context.Context, rel, wantHash string) ([]byte, error) {
	raw, err := os.ReadFile(filepath.Join(s.root, rel))
	if err != nil {
		return nil, err
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	body, err := dec.DecodeAll(raw, nil)
	if err != nil {
		return nil, fmt.Errorf("decompress %s: %w", rel, err)
	}
	if wantHash != "" {
		sum := sha256.Sum256(body)
		if got := hex.EncodeToString(sum[:]); got != wantHash {
			return nil, fmt.Errorf("hash mismatch for %s: want %s got %s", rel, wantHash, got)
		}
	}
	return body, nil
}
