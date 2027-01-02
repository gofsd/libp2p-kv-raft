package foldersync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
)

// fetch brings one committed version of one file here, from whichever node
// of the set will serve it: the node that published it first, then the rest.
// An interrupted fetch leaves its temp file behind, and the next one resumes
// from where it stopped.
func (e *Engine) fetch(ctx context.Context, f *folder, v *view, path string, want Version) error {
	holders := []string{}
	if en := v.entries[path]; en != nil && en.By != e.cfg.Self {
		if _, member := v.folders[en.By]; member {
			holders = append(holders, en.By)
		}
	}
	var rest []string
	for peer, pf := range v.folders {
		if peer != e.cfg.Self && pf.State == FolderActive && (len(holders) == 0 || peer != holders[0]) {
			rest = append(rest, peer)
		}
	}
	sort.Strings(rest)
	holders = append(holders, rest...)
	if len(holders) == 0 {
		return errors.New("no other node of the set to fetch it from")
	}
	var last error
	for _, peer := range holders {
		err := e.fetchFrom(ctx, f, peer, path, want)
		if err == nil {
			return nil
		}
		last = fmt.Errorf("%s: %w", peer, err)
	}
	return last
}

// localCopyOf names a file in this folder that already holds the wanted
// bytes, so they need not travel. A file this same pass has already removed
// is not offered.
func localCopyOf(local map[string]localFile, removed map[string]string, digest, except string) string {
	var found []string
	for p, lf := range local {
		if _, gone := removed[p]; !gone && p != except && lf.SHA256 == digest {
			found = append(found, p)
		}
	}
	if len(found) == 0 {
		return ""
	}
	sort.Strings(found)
	return found[0]
}

// copyLocal makes path out of another file in the same folder, through the
// same temp-then-swap a fetch uses and with the same digest check.
func (e *Engine) copyLocal(f *folder, from, path string, want Version) error {
	src, err := f.store.Open(from, 0)
	if err != nil {
		return err
	}
	defer src.Close()
	tmp, err := f.store.OpenTemp(path, want.SHA256)
	if err != nil {
		return err
	}
	_ = tmp.Abort() // a partial from an earlier network attempt is not worth splicing
	if tmp, err = f.store.OpenTemp(path, want.SHA256); err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), src)
	if err != nil || n != want.Size || hex.EncodeToString(h.Sum(nil)) != want.SHA256 {
		_ = tmp.Abort()
		return errors.New("the local copy is not the wanted bytes")
	}
	return tmp.Commit()
}

func (e *Engine) fetchFrom(ctx context.Context, f *folder, peer, path string, want Version) error {
	tmp, err := f.store.OpenTemp(path, want.SHA256)
	if err != nil {
		return err
	}
	// What an earlier attempt left is hashed first, so the digest at the end
	// is of the whole file and not of the part that travelled this time.
	h := sha256.New()
	have, err := io.Copy(h, tmp)
	if err != nil {
		_ = tmp.Abort()
		return err
	}
	if have > want.Size {
		_ = tmp.Abort()
		return errors.New("the partial file is longer than the file; discarded")
	}

	conn, err := e.cfg.Transport.Dial(ctx, peer)
	if err != nil {
		tmp.Close()
		return err
	}
	defer conn.Close()

	send := func(frame any) error {
		raw, err := EncodeFrame(frame)
		if err != nil {
			return err
		}
		return conn.Send(ctx, true, raw)
	}
	recvControl := func() (any, error) {
		control, chunk, err := conn.Recv(ctx)
		if err != nil {
			return nil, err
		}
		if !control {
			return nil, errors.New("file bytes where a control frame was due")
		}
		return DecodeFrame(chunk)
	}

	if err := send(Hello{Proto: ProtoVersion, Alias: f.alias}); err != nil {
		tmp.Close()
		return err
	}
	frame, err := recvControl()
	if err != nil {
		tmp.Close()
		return err
	}
	reply, ok := frame.(HelloReply)
	if !ok {
		tmp.Close()
		return fmt.Errorf("%T where a hello reply was due", frame)
	}
	if !reply.OK {
		tmp.Close()
		if reply.Why != "" {
			return errors.New(reply.Why)
		}
		return fmt.Errorf("the other node speaks protocol %v, this one speaks %d", reply.Speaks, ProtoVersion)
	}
	if err := send(Want{Path: path, SHA256: want.SHA256, Offset: have}); err != nil {
		tmp.Close()
		return err
	}
	frame, err = recvControl()
	if err != nil {
		tmp.Close()
		return err
	}
	switch fr := frame.(type) {
	case Refuse:
		tmp.Close()
		return errors.New(fr.Why)
	case Begin:
		if fr.Path != path || fr.SHA256 != want.SHA256 || fr.Size != want.Size || fr.Offset != have {
			tmp.Close()
			return errors.New("the other node began a different file than the one asked for")
		}
	default:
		tmp.Close()
		return fmt.Errorf("%T where a begin was due", frame)
	}
	for {
		control, chunk, err := conn.Recv(ctx)
		if err != nil {
			tmp.Close() // keep what arrived; the next attempt resumes
			return err
		}
		if !control {
			if have+int64(len(chunk)) > want.Size {
				_ = tmp.Abort()
				return errors.New("more bytes arrived than the file holds")
			}
			if _, err := tmp.Write(chunk); err != nil {
				tmp.Close()
				return err
			}
			h.Write(chunk)
			have += int64(len(chunk))
			continue
		}
		frame, err := DecodeFrame(chunk)
		if err != nil {
			tmp.Close()
			return err
		}
		end, ok := frame.(End)
		if !ok {
			tmp.Close()
			return fmt.Errorf("%T in the middle of a file", frame)
		}
		got := hex.EncodeToString(h.Sum(nil))
		if have != want.Size || got != want.SHA256 || end.SHA256 != want.SHA256 {
			// Wrong bytes are worth nothing to resume from.
			_ = tmp.Abort()
			return fmt.Errorf("received %d of %d bytes with digest %.12s, wanted %.12s", have, want.Size, got, want.SHA256)
		}
		return tmp.Commit()
	}
}

// Serve answers one incoming sync channel from remote. Whoever owns the
// node's accept loop calls it for a channel whose first chunk carries the
// sync purpose, and it returns when the channel ends.
//
// It serves a path only to a node with an active folder in the same set,
// only at a committed digest, and only from inside this node's own folder.
func (e *Engine) Serve(ctx context.Context, conn Conn, remote string) error {
	defer conn.Close()
	send := func(frame any) error {
		raw, err := EncodeFrame(frame)
		if err != nil {
			return err
		}
		return conn.Send(ctx, true, raw)
	}
	control, chunk, err := conn.Recv(ctx)
	if err != nil {
		return err
	}
	if !control {
		return errors.New("foldersync: a sync channel must open with a hello")
	}
	frame, err := DecodeFrame(chunk)
	hello, isHello := frame.(Hello)
	if errors.Is(err, ErrUnknownVersion) && isHello {
		return send(HelloReply{OK: false})
	}
	if err != nil {
		return err
	}
	if !isHello {
		return errors.New("foldersync: a sync channel must open with a hello")
	}
	f := e.folder(hello.Alias)
	member := func(peer string) bool {
		raw, found, err := e.cfg.KV.Get(ctx, FolderKey(hello.Alias, peer))
		if err != nil || !found {
			return false
		}
		pf, err := DecodeFolder([]byte(raw))
		return err == nil && pf.State == FolderActive
	}
	if f == nil || !member(e.cfg.Self) || !member(remote) {
		return send(HelloReply{OK: false, Why: WhyNotInSet})
	}
	if err := send(HelloReply{OK: true}); err != nil {
		return err
	}
	for {
		control, chunk, err := conn.Recv(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if !control {
			return errors.New("foldersync: file bytes from the asking side")
		}
		frame, err := DecodeFrame(chunk)
		if err != nil {
			return err // a path that is not in normal form dies here, before it is a path
		}
		want, ok := frame.(Want)
		if !ok {
			return fmt.Errorf("foldersync: %T where a want was due", frame)
		}
		if err := e.serveOne(ctx, f, conn, send, want); err != nil {
			return err
		}
	}
}

func (e *Engine) serveOne(ctx context.Context, f *folder, conn Conn, send func(any) error, want Want) error {
	refuse := func(why string) error { return send(Refuse{Path: want.Path, Why: why}) }

	raw, found, err := e.cfg.KV.Get(ctx, IndexKey(f.alias, want.Path))
	if err != nil {
		return err
	}
	if !found {
		return refuse(WhyNotCommitted)
	}
	en, err := DecodeEntry([]byte(raw))
	if err != nil {
		return refuse(WhyNotCommitted)
	}
	c := en.Committed()
	if c == nil || c.Deleted || c.SHA256 != want.SHA256 {
		return refuse(WhyNotCommitted)
	}
	if want.Offset > c.Size {
		return refuse(WhyNotCommitted)
	}
	// The bytes on disk must be the bytes asked for. The digest remembered
	// from the last pass is trusted only while size and time still match.
	digest, size, err := hashFile(f.store, want.Path)
	if err != nil || digest != want.SHA256 || size != c.Size {
		return refuse(WhyGone)
	}
	rc, err := f.store.Open(want.Path, want.Offset)
	if err != nil {
		return refuse(WhyGone)
	}
	defer rc.Close()
	if err := send(Begin{Path: want.Path, SHA256: want.SHA256, Size: c.Size, Offset: want.Offset}); err != nil {
		return err
	}
	buf := make([]byte, ChunkBytes)
	for {
		n, err := io.ReadFull(rc, buf)
		if n > 0 {
			if sendErr := conn.Send(ctx, false, append([]byte(nil), buf[:n]...)); sendErr != nil {
				return sendErr
			}
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
	}
	return send(End{SHA256: want.SHA256})
}
