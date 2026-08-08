package query

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tink-crypto/tink-go/v2/tink"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrInvalidPageToken = errors.New("invalid page token")
	ErrInvalidOrder     = errors.New("invalid order for message type")
)

// DecodeCursor parses a Page Token string
func DecodeCursor[S any, M interface {
	proto.Message
	*S
}](token string, order []OrderBy, aead tink.AEAD, aad []byte) (CursorValue, error) {
	if len(order) < 1 {
		return CursorValue{}, fmt.Errorf("can't create unordered cursor")
	}

	if token == "" {
		return CursorValue{first: true}, nil
	}

	cipher, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return CursorValue{}, fmt.Errorf("%w: %w", ErrInvalidPageToken, err)
	}

	aad = slices.Concat(aad, []byte{0}, serializeOrderByText(order))
	data, err := aead.Decrypt(cipher, aad)
	if err != nil {
		return CursorValue{}, fmt.Errorf("%w: %w", ErrInvalidPageToken, err)
	}

	var zero S
	var msg M = &zero

	err = proto.Unmarshal(data, msg)
	if err != nil {
		return CursorValue{}, fmt.Errorf("%w: %w", ErrInvalidPageToken, err)
	}

	return CursorValue{
		m:     msg,
		order: order,
	}, nil
}

// CursorFilter generates a filter from a proto.Message and an iteration order.
//
// If the order validates for the message type, it returns a function
// that accept a proto.Message value of the same type and returns true
// if the parameter comes after the cursor message in the sort order.
func CursorFilter[S any, M interface {
	*S
	proto.Message
}](cursor CursorValue) (func(M) bool, error) {
	m, ok := cursor.m.(M)
	if !ok {
		return nil, fmt.Errorf("cursor (%T) and filter (%T) types don't match", new(S), cursor.m)
	}

	less, err := Less[M](cursor.order)
	if err != nil {
		return nil, err
	}

	return func(msg M) bool {
		return less(m, msg)
	}, nil
}

func NewCursor(m proto.Message, order []OrderBy, aead tink.AEAD, aad []byte) (string, error) {
	if len(order) < 1 {
		return "", fmt.Errorf("can't create unordered cursor")
	}
	pruned, err := pruneMessage(m, order)
	if err != nil {
		return "", fmt.Errorf("pruning message: %w", err)
	}

	raw, err := proto.Marshal(pruned)
	if err != nil {
		return "", fmt.Errorf("marshaling pruned message: %w", err)
	}

	aad = slices.Concat(aad, []byte{0}, serializeOrderByText(order))
	ciphertext, err := aead.Encrypt(raw, aad)
	if err != nil {
		return "", fmt.Errorf("encrypting token: %w", err)
	}

	return base64.RawURLEncoding.EncodeToString(ciphertext), nil
}

func serializeOrderByText(order []OrderBy) []byte {
	parts := make([]string, len(order))
	for i, ob := range order {
		dir := "asc"
		if ob.Descending {
			dir = "desc"
		}
		parts[i] = ob.FieldPath.canonical + ":" + dir
	}
	return []byte(strings.Join(parts, "|"))
}

// pruneMessage returns a new proto.Message containing only the fields needed for the sort order.
func pruneMessage(msg proto.Message, orderBy []OrderBy) (proto.Message, error) {
	m := msg.ProtoReflect()
	pruned := m.New().Interface()

	for _, ob := range orderBy {
		if err := copyFieldPath(m, pruned.ProtoReflect(), ob.FieldPath.segments); err != nil {
			return nil, fmt.Errorf("copying field %s: %w", ob.FieldPath.canonical, err)
		}
	}

	return pruned, nil
}

// copyFieldPath recursively copies a nested field from src to dst based on segments.
func copyFieldPath(src, dst protoreflect.Message, segments []string) error {
	if len(segments) == 0 {
		return nil
	}

	fieldName := protoreflect.Name(segments[0])
	fieldDesc := src.Descriptor().Fields().ByName(fieldName)
	if fieldDesc == nil {
		return fmt.Errorf("field %s not found in message %s", fieldName, src.Descriptor().FullName())
	}
	if fieldDesc.Cardinality() == protoreflect.Repeated {
		return fmt.Errorf("cannot sort on repeated field %s in message %s", segments[0], fieldDesc.FullName())
	}

	val := src.Get(fieldDesc)
	if len(segments) == 1 {
		dst.Set(fieldDesc, val)
		return nil
	}

	if fieldDesc.Message() == nil {
		return fmt.Errorf("field %s is not a message, cannot descend", fieldName)
	}

	var childDst protoreflect.Message
	if dst.Has(fieldDesc) {
		childDst = dst.Mutable(fieldDesc).Message()
	} else {
		childDst = dst.NewField(fieldDesc).Message()
		dst.Set(fieldDesc, protoreflect.ValueOfMessage(childDst))
	}

	return copyFieldPath(val.Message(), childDst, segments[1:])
}

type CursorValue struct {
	m     proto.Message
	order []OrderBy
	first bool
}

// PageWhereClause returns a WHERE clause and parameter bindings for a Page Token.
//
// Minimally, the returned clause shall be "TRUE" if no OrderBy is provided, or if
// a "First Page" token (the result of parsing the empty string) is passed.
//
// The returned parameters shall be prefixed with the given prefix to avoid
// name collisions.
func (t *Table) PageWhereClause(page CursorValue, prefix string) (string, map[string]any, error) {
	if len(page.order) == 0 || page.first {
		return "TRUE", nil, nil
	}

	lhs := make([]string, 0, len(page.order))
	rhs := make([]string, 0, len(page.order))
	args := make(map[string]any, len(page.order))

	values, err := pageTokenTokenize(page.m, page.order)
	if err != nil {
		return "", nil, err
	}

	for i, v := range page.order {
		col, err := t.SortableColumnByFieldPath(v.FieldPath)
		if err != nil {
			return "", nil, err
		}

		param := fmt.Sprintf("%s%d", prefix, i)
		if col.argSubstitute == nil {
			args[param] = values[i]
		} else if s, ok := values[i].(string); ok {
			args[param] = col.argSubstitute(s)
		} else {
			return "", nil, fmt.Errorf("page values for substituted fields must be strings")
		}

		if v.Descending {
			lhs = append(lhs, "@"+param)
			rhs = append(rhs, col.databaseName)
		} else {
			lhs = append(lhs, col.databaseName)
			rhs = append(rhs, "@"+param)
		}
	}

	lhsExpr := strings.Join(lhs, ", ")
	rhsExpr := strings.Join(rhs, ", ")
	return fmt.Sprintf("((%s) > (%s))", lhsExpr, rhsExpr), args, nil
}

func pageTokenTokenize(m proto.Message, order []OrderBy) ([]any, error) {
	out := make([]any, 0, len(order))
	for _, v := range order {
		val, err := fieldByPath(m, v.FieldPath.String())
		if err != nil {
			return nil, err
		}
		out = append(out, val)
	}
	return out, nil
}

func fieldByPath(m proto.Message, path string) (any, error) {
	msg := m.ProtoReflect()
	md := msg.Descriptor()
	var out any
	if !rangeFields(path, func(field string) bool {
		if md == nil {
			return false
		}

		fd := md.Fields().ByName(protoreflect.Name(field))
		if fd == nil {
			return false
		}

		switch fd.Kind() {
		case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Fixed32Kind:
			out = msg.Get(fd).Int()
		case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Fixed64Kind:
			out = msg.Get(fd).Int()
		case protoreflect.FloatKind, protoreflect.DoubleKind:
			out = msg.Get(fd).Float()
		case protoreflect.MessageKind:
			msg = msg.Get(fd).Message()
			out = msg
		case protoreflect.BytesKind:
			out = msg.Get(fd).Bytes()
		case protoreflect.EnumKind:
			out = string(fd.Enum().Values().ByNumber(msg.Get(fd).Enum()).Name())
		default:
			out = msg.Get(fd).String()
		}

		md = fd.Message()
		return true
	}) {
		return nil, errors.New("invalid path")
	}

	switch v := out.(type) {
	case *timestamppb.Timestamp:
		return v.AsTime(), nil
	case *durationpb.Duration:
		return v.AsDuration(), nil
	default:
		return v, nil
	}
}

// rangeFields is like strings.Split(path, "."), but avoids allocations by
// iterating over each field in place and calling a iterator function.
func rangeFields(path string, f func(field string) bool) bool {
	for {
		var field string
		if i := strings.IndexByte(path, '.'); i >= 0 {
			field, path = path[:i], path[i:]
		} else {
			field, path = path, ""
		}

		if !f(field) {
			return false
		}

		if path == "" {
			return true
		}
		path = strings.TrimPrefix(path, ".")
	}
}
