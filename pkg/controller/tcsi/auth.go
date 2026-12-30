package tcsi

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/dravanet/truenas-csi/pkg/config"
)

const (
	authVersionV1 = "truenas-csi-auth-v1\x00"
	authVersionV2 = "truenas-csi-auth-v2\x00"

	metadataTimestamp = "x-csi-timestamp"
	metadataNonce     = "x-csi-nonce"
	metadataKeyID     = "x-csi-key-id"
	metadataSignature = "x-csi-signature"

	nonceSize = 16
)

type requestSigner struct {
	signingKey *config.SigningKey
	now        func() time.Time
	random     io.Reader
}

func newRequestSigner(signingKey *config.SigningKey) (*requestSigner, error) {
	if signingKey == nil {
		return nil, fmt.Errorf("privatekey is required for TCSI signing")
	}

	return &requestSigner{
		signingKey: signingKey,
		now:        time.Now,
		random:     rand.Reader,
	}, nil
}

func appendUint32(dst []byte, value uint32) []byte {
	var encoded [4]byte
	binary.BigEndian.PutUint32(encoded[:], value)
	return append(dst, encoded[:]...)
}

func appendLengthPrefixed(dst, value []byte) []byte {
	dst = appendUint32(dst, uint32(len(value)))
	return append(dst, value...)
}

func canonicalPayloadV1(
	method, timestamp string,
	nonce []byte,
	digest []byte,
) []byte {
	payload := make([]byte, 0, 64+len(method)+len(timestamp)+len(nonce)+len(digest))
	payload = append(payload, authVersionV1...)
	payload = appendLengthPrefixed(payload, []byte(method))
	payload = appendLengthPrefixed(payload, []byte(timestamp))
	payload = appendLengthPrefixed(payload, nonce)
	payload = appendLengthPrefixed(payload, digest)
	return payload
}

func canonicalPayloadV2(
	method, timestamp, keyID string,
	nonce []byte,
	digest []byte,
) []byte {
	payload := make([]byte, 0, 64+len(keyID)+len(method)+len(timestamp)+len(nonce)+len(digest))
	payload = append(payload, authVersionV2...)
	payload = appendLengthPrefixed(payload, []byte(keyID))
	payload = appendLengthPrefixed(payload, []byte(method))
	payload = appendLengthPrefixed(payload, []byte(timestamp))
	payload = appendLengthPrefixed(payload, nonce)
	payload = appendLengthPrefixed(payload, digest)
	return payload
}

func canonicalValue(
	field protoreflect.FieldDescriptor,
	value protoreflect.Value,
) ([]byte, error) {
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return canonicalMessage(value.Message().Interface())
	case protoreflect.StringKind:
		return []byte(value.String()), nil
	case protoreflect.BytesKind:
		return value.Bytes(), nil
	case protoreflect.BoolKind:
		if value.Bool() {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case protoreflect.EnumKind:
		return []byte(strconv.FormatInt(int64(value.Enum()), 10)), nil
	case protoreflect.Int32Kind, protoreflect.Int64Kind,
		protoreflect.Sint32Kind, protoreflect.Sint64Kind,
		protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
		return []byte(strconv.FormatInt(value.Int(), 10)), nil
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind,
		protoreflect.Fixed32Kind, protoreflect.Fixed64Kind:
		return []byte(strconv.FormatUint(value.Uint(), 10)), nil
	case protoreflect.FloatKind:
		var encoded [4]byte
		binary.BigEndian.PutUint32(
			encoded[:], math.Float32bits(float32(value.Float())),
		)
		return encoded[:], nil
	case protoreflect.DoubleKind:
		var encoded [8]byte
		binary.BigEndian.PutUint64(
			encoded[:], math.Float64bits(value.Float()),
		)
		return encoded[:], nil
	default:
		return nil, fmt.Errorf(
			"unsupported protobuf field kind %s", field.Kind(),
		)
	}
}

// canonicalMessage encodes a protobuf message independent of each runtime's
// field serialization order, including sorting map entries by key.
func canonicalMessage(message proto.Message) ([]byte, error) {
	reflected := message.ProtoReflect()

	type fieldEntry struct {
		field protoreflect.FieldDescriptor
		value protoreflect.Value
	}
	entries := make([]fieldEntry, 0)
	reflected.Range(func(
		field protoreflect.FieldDescriptor,
		value protoreflect.Value,
	) bool {
		entries = append(entries, fieldEntry{field: field, value: value})
		return true
	})
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].field.Number() < entries[j].field.Number()
	})

	output := appendLengthPrefixed(
		make([]byte, 0, 64),
		[]byte(reflected.Descriptor().FullName()),
	)
	output = appendUint32(output, uint32(len(entries)))

	for _, entry := range entries {
		field := entry.field
		output = appendUint32(output, uint32(field.Number()))

		switch {
		case field.IsMap():
			keyField := field.MapKey()
			valueField := field.MapValue()
			type mapEntry struct {
				key   []byte
				value protoreflect.Value
			}
			mapEntries := make([]mapEntry, 0)
			var mapErr error
			entry.value.Map().Range(func(
				key protoreflect.MapKey,
				value protoreflect.Value,
			) bool {
				encodedKey, err := canonicalValue(
					keyField, key.Value(),
				)
				if err != nil {
					mapErr = err
					return false
				}
				mapEntries = append(mapEntries, mapEntry{
					key:   encodedKey,
					value: value,
				})
				return true
			})
			if mapErr != nil {
				return nil, mapErr
			}
			sort.Slice(mapEntries, func(i, j int) bool {
				return bytes.Compare(
					mapEntries[i].key, mapEntries[j].key,
				) < 0
			})
			output = appendUint32(output, uint32(len(mapEntries)))
			for _, mapEntry := range mapEntries {
				encodedValue, err := canonicalValue(
					valueField, mapEntry.value,
				)
				if err != nil {
					return nil, err
				}
				encodedEntry := appendLengthPrefixed(
					make([]byte, 0, len(mapEntry.key)+len(encodedValue)+8),
					mapEntry.key,
				)
				encodedEntry = appendLengthPrefixed(
					encodedEntry, encodedValue,
				)
				output = appendLengthPrefixed(output, encodedEntry)
			}
		case field.IsList():
			list := entry.value.List()
			output = appendUint32(output, uint32(list.Len()))
			for i := 0; i < list.Len(); i++ {
				encoded, err := canonicalValue(field, list.Get(i))
				if err != nil {
					return nil, err
				}
				output = appendLengthPrefixed(output, encoded)
			}
		default:
			encoded, err := canonicalValue(field, entry.value)
			if err != nil {
				return nil, err
			}
			output = appendLengthPrefixed(output, encoded)
		}
	}

	return output, nil
}

func canonicalRequest(request proto.Message) ([]byte, error) {
	return canonicalMessage(request)
}

func requestDigest(request proto.Message) ([]byte, error) {
	canonical, err := canonicalRequest(request)
	if err != nil {
		return nil, fmt.Errorf("canonicalizing request: %w", err)
	}
	digest := sha256.Sum256(canonical)
	return digest[:], nil
}

func (s *requestSigner) sign(
	ctx context.Context,
	method string,
	request proto.Message,
) (context.Context, error) {
	timestamp := strconv.FormatInt(s.now().Unix(), 10)
	nonce := make([]byte, nonceSize)
	if _, err := io.ReadFull(s.random, nonce); err != nil {
		return ctx, fmt.Errorf("generating nonce: %w", err)
	}
	digest, err := requestDigest(request)
	if err != nil {
		return ctx, err
	}

	keyID := s.signingKey.KeyID()
	payload := canonicalPayloadV2(method, timestamp, keyID, nonce, digest)
	signature, err := s.signingKey.Sign(payload)
	if err != nil {
		return ctx, fmt.Errorf("signing request: %w", err)
	}

	ctx = metadata.AppendToOutgoingContext(
		ctx,
		metadataTimestamp, timestamp,
		metadataNonce, base64.StdEncoding.EncodeToString(nonce),
		metadataKeyID, keyID,
		metadataSignature, base64.StdEncoding.EncodeToString(signature),
	)
	return ctx, nil
}

func (s *requestSigner) unaryInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		message, ok := req.(proto.Message)
		if !ok {
			return fmt.Errorf("request %T is not a protobuf message", req)
		}
		signedCtx, err := s.sign(ctx, method, message)
		if err != nil {
			return err
		}
		return invoker(signedCtx, method, req, reply, cc, opts...)
	}
}
