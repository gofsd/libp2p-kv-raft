package foldersync

import (
	"encoding/json"
	"errors"
	"fmt"
)

// ProtoVersion is the wire protocol this code speaks.
const ProtoVersion = 1

// ChannelPurposeName is the purpose tag of a sync channel's control frames,
// in the form kvmobile and pkg/shmevent accept for a custom purpose: a plain
// decimal number. A sync channel opens with a control frame under this tag,
// which is how the one accept loop tells it from a `transfer` (purpose
// "control") and from the optical harness's signal channel (purpose "data").
// File bytes inside an open sync channel travel as ordinary "data" chunks.
const ChannelPurposeName = "16"

// ChunkBytes is the size of a data chunk: the same 64 KiB the `transfer`
// command uses, well inside pkg/chandata's 256 KiB cap.
const ChunkBytes = 64 * 1024

// Frame types. Every control frame is a small JSON object with a "type".
const (
	TypeHello      = "hello"
	TypeHelloReply = "hello_reply"
	TypeWant       = "want"
	TypeBegin      = "begin"
	TypeEnd        = "end"
	TypeRefuse     = "refuse"
)

// Hello opens a sync channel.
type Hello struct {
	Type  string `json:"type"`
	Proto int    `json:"proto"`
	Alias string `json:"alias"`
}

// HelloReply answers a Hello. When OK is false the channel is closed after
// it; Speaks lists the protocol versions the answering side does speak, so a
// mismatch can be reported as one and not as a dead channel.
type HelloReply struct {
	Type   string `json:"type"`
	OK     bool   `json:"ok"`
	Speaks []int  `json:"speaks"`
	Why    string `json:"why,omitempty"`
}

// Want asks the holder for one committed version of one file, from Offset on.
// Offset is what lets an interrupted large file resume.
type Want struct {
	Type   string `json:"type"`
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Offset int64  `json:"offset"`
}

// Begin precedes a file's data chunks. Size is the whole file's size, not the
// remainder, so both ends can report progress as a fraction.
type Begin struct {
	Type   string `json:"type"`
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
	Offset int64  `json:"offset"`
}

// End follows a file's last data chunk. The digest is of the whole file, and
// is what makes "received" mean the same bytes.
type End struct {
	Type   string `json:"type"`
	SHA256 string `json:"sha256"`
}

// Refuse answers a Want the holder will not or cannot serve.
type Refuse struct {
	Type string `json:"type"`
	Path string `json:"path"`
	Why  string `json:"why"`
}

// Reasons a holder gives in a Refuse. They are wire text: the other side
// matches on them.
const (
	WhyNotInSet     = "requester has no active folder in this set"
	WhyNotCommitted = "no committed version with that digest"
	WhyOutside      = "path is outside the shared folder"
	WhyGone         = "the file is no longer here"
)

// EncodeFrame returns the wire form of a control frame, stamping its type.
func EncodeFrame(frame any) ([]byte, error) {
	switch f := frame.(type) {
	case Hello:
		f.Type = TypeHello
		return json.Marshal(f)
	case HelloReply:
		f.Type = TypeHelloReply
		if f.Speaks == nil {
			f.Speaks = []int{ProtoVersion}
		}
		return json.Marshal(f)
	case Want:
		f.Type = TypeWant
		return json.Marshal(f)
	case Begin:
		f.Type = TypeBegin
		return json.Marshal(f)
	case End:
		f.Type = TypeEnd
		return json.Marshal(f)
	case Refuse:
		f.Type = TypeRefuse
		return json.Marshal(f)
	}
	return nil, fmt.Errorf("foldersync: %T is not a frame", frame)
}

// DecodeFrame reads a control frame into the struct its type names. A Hello
// in a protocol this code does not speak is returned together with
// ErrUnknownVersion, so the caller can still answer it with what it speaks.
func DecodeFrame(data []byte) (any, error) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return nil, fmt.Errorf("foldersync: not a frame: %w", err)
	}
	switch head.Type {
	case TypeHello:
		var f Hello
		if err := json.Unmarshal(data, &f); err != nil {
			return nil, err
		}
		if err := ValidateAlias(f.Alias); err != nil {
			return nil, err
		}
		if f.Proto != ProtoVersion {
			return f, fmt.Errorf("%w: protocol %d, this code speaks %d", ErrUnknownVersion, f.Proto, ProtoVersion)
		}
		return f, nil
	case TypeHelloReply:
		var f HelloReply
		return f, unmarshalInto(data, &f)
	case TypeWant:
		var f Want
		if err := json.Unmarshal(data, &f); err != nil {
			return nil, err
		}
		if err := checkWire(f.Path, f.SHA256, f.Offset); err != nil {
			return nil, err
		}
		return f, nil
	case TypeBegin:
		var f Begin
		if err := json.Unmarshal(data, &f); err != nil {
			return nil, err
		}
		if err := checkWire(f.Path, f.SHA256, f.Offset); err != nil {
			return nil, err
		}
		if f.Size < 0 || f.Offset > f.Size {
			return nil, fmt.Errorf("foldersync: begin size %d, offset %d", f.Size, f.Offset)
		}
		return f, nil
	case TypeEnd:
		var f End
		if err := json.Unmarshal(data, &f); err != nil {
			return nil, err
		}
		if !validDigest(f.SHA256) {
			return nil, fmt.Errorf("foldersync: end digest %q", f.SHA256)
		}
		return f, nil
	case TypeRefuse:
		var f Refuse
		return f, unmarshalInto(data, &f)
	case "":
		return nil, errors.New("foldersync: frame has no type")
	}
	return nil, fmt.Errorf("foldersync: unknown frame type %q", head.Type)
}

func unmarshalInto[T any](data []byte, into *T) error { return json.Unmarshal(data, into) }

// checkWire holds a path that arrived over a channel to the same form a
// stored one has. A holder must never resolve a path that is not in normal
// form: that is where "..", an absolute path or a doubled slash would get in.
func checkWire(path, digest string, offset int64) error {
	norm, err := NormalizePath(path)
	if err != nil {
		return err
	}
	if norm != path {
		return fmt.Errorf("foldersync: path %q is not in normal form", path)
	}
	if !validDigest(digest) {
		return fmt.Errorf("foldersync: digest %q", digest)
	}
	if offset < 0 {
		return fmt.Errorf("foldersync: offset %d", offset)
	}
	return nil
}
