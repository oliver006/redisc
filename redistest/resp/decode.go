// Package resp implements an efficient decoder for the Redis Serialization Protocol (RESP).
//
// See http://redis.io/topics/protocol for the reference.
package resp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
)

var (
	// ErrInvalidPrefix is returned if the data contains an unrecognized prefix.
	ErrInvalidPrefix = errors.New("resp: invalid prefix")

	// ErrMissingCRLF is returned if a \r\n is missing in the data slice.
	ErrMissingCRLF = errors.New("resp: missing CRLF")

	// ErrInvalidInteger is returned if an invalid character is found while parsing an integer.
	ErrInvalidInteger = errors.New("resp: invalid integer character")

	// ErrInvalidBulkString is returned if the bulk string data cannot be decoded.
	ErrInvalidBulkString = errors.New("resp: invalid bulk string")

	// ErrInvalidArray is returned if the array data cannot be decoded.
	ErrInvalidArray = errors.New("resp: invalid array")

	// ErrNotAnArray is returned if the DecodeRequest function is called and
	// the decoded value is not an array.
	ErrNotAnArray = errors.New("resp: expected an array type")

	// ErrInvalidRequest is returned if the DecodeRequest function is called and
	// the decoded value is not an array containing only bulk strings, and at least 1 element.
	ErrInvalidRequest = errors.New("resp: invalid request, must be an array of bulk strings with at least one element")
)

// BytesReader defines the methods required for the Decode* family of methods.
// Notably, a *bufio.Reader and a *bytes.Buffer both satisfy this interface.
type BytesReader interface {
	io.Reader
	io.ByteReader
	ReadBytes(byte) ([]byte, error)
}

// Array represents an array of values, as defined by the RESP.
type Array []interface{}

// String is the Stringer implementation for the Array.
func (a Array) String() string {
	var buf bytes.Buffer
	for i, v := range a {
		buf.WriteString(fmt.Sprintf("[%2d] %[2]v (%[2]T)\n", i, v))
	}
	return buf.String()
}

// DecodeRequest decodes the provided byte slice and returns the array
// representing the request. If the encoded value is not an array, it
// returns ErrNotAnArray, and if it is not a valid request, it returns ErrInvalidRequest.
func DecodeRequest(r BytesReader) ([]string, error) {
	// Check each prefix before decoding. Decode represents simple strings,
	// errors and bulk strings with the same Go type.
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if prefix != '*' {
		return nil, ErrNotAnArray
	}
	count, err := decodeInteger(r)
	if err != nil {
		return nil, err
	}
	if count < 1 || count > 1<<20 {
		return nil, ErrInvalidRequest
	}
	var args []string //nolint:prealloc // Grow only as elements arrive.
	for i := int64(0); i < count; i++ {
		prefix, err = r.ReadByte()
		if err != nil {
			return nil, err
		}
		if prefix != '$' {
			return nil, ErrInvalidRequest
		}
		value, err := decodeBulkString(r)
		if err != nil {
			return nil, err
		}
		arg, ok := value.(string)
		if !ok {
			return nil, ErrInvalidRequest
		}
		args = append(args, arg)
	}
	return args, nil
}

// Decode decodes the provided byte slice and returns the parsed value.
func Decode(r BytesReader) (interface{}, error) {
	return decodeValue(r)
}

// decodeValue parses the byte slice and decodes the value based on its
// prefix, as defined by the RESP protocol.
func decodeValue(r BytesReader) (interface{}, error) {
	ch, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	var val interface{}
	switch ch {
	case '+':
		// Simple string
		val, err = decodeSimpleString(r)
	case '-':
		// Error
		val, err = decodeError(r)
	case ':':
		// Integer
		val, err = decodeInteger(r)
	case '$':
		// Bulk string
		val, err = decodeBulkString(r)
	case '*':
		// Array
		val, err = decodeArray(r)
	default:
		err = ErrInvalidPrefix
	}

	return val, err
}

// decodeArray decodes the byte slice as an array. It assumes the
// '*' prefix is already consumed.
func decodeArray(r BytesReader) (Array, error) {
	// First comes the number of elements in the array
	cnt, err := decodeInteger(r)
	if err != nil {
		return nil, err
	}
	switch {
	case cnt == -1:
		// Nil array
		return nil, nil

	case cnt == 0:
		// Empty, but allocated, array
		return Array{}, nil

	case cnt < 0 || cnt > 1<<20:
		// Invalid length
		return nil, ErrInvalidArray

	default:
		// Grow only as elements arrive.
		var ar Array
		for i := int64(0); i < cnt; i++ {
			val, err := decodeValue(r)
			if err != nil {
				return nil, err
			}
			ar = append(ar, val)
		}
		return ar, nil
	}
}

// decodeBulkString decodes the byte slice as a binary-safe string. The
// '$' prefix is assumed to be already consumed.
func decodeBulkString(r BytesReader) (interface{}, error) {
	// First comes the length of the bulk string, an integer
	cnt, err := decodeInteger(r)
	if err != nil {
		return nil, err
	}
	switch {
	case cnt == -1:
		// Special case to represent a nil bulk string
		return nil, nil

	case cnt < -1 || cnt > 512<<20:
		return nil, ErrInvalidBulkString
	}

	// Do not allocate the advertised length before reading the payload.
	var buf bytes.Buffer
	if _, err := io.CopyN(&buf, progressReader{r}, cnt+2); err != nil {
		return nil, err
	}
	if !bytes.HasSuffix(buf.Bytes(), []byte("\r\n")) {
		return nil, ErrMissingCRLF
	}
	return string(buf.Bytes()[:cnt]), nil
}

type progressReader struct{ io.Reader }

func (r progressReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n == 0 && err == nil {
		return 0, io.ErrNoProgress
	}
	return n, err
}

// A signed 64-bit integer has at most 19 decimal digits and a sign.
func decodeInteger(r BytesReader) (int64, error) {
	var digits [20]byte
	for n := 0; ; n++ {
		ch, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		if ch == '\r' {
			end, err := r.ReadByte()
			if err != nil {
				return 0, err
			}
			if end != '\n' {
				return 0, ErrMissingCRLF
			}
			v, err := strconv.ParseInt(string(digits[:n]), 10, 64)
			if err != nil {
				return 0, ErrInvalidInteger
			}
			return v, nil
		}
		if ch == '\n' {
			return 0, ErrMissingCRLF
		}
		if n == len(digits) {
			return 0, ErrInvalidInteger
		}
		digits[n] = ch
	}
}

// decodeSimpleString decodes the byte slice as a SimpleString. The
// '+' prefix is assumed to be already consumed.
func decodeSimpleString(r BytesReader) (interface{}, error) {
	v, err := r.ReadBytes('\r')
	if err != nil {
		return nil, err
	}
	end, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if end != '\n' || bytes.IndexByte(v, '\n') >= 0 {
		return nil, ErrMissingCRLF
	}
	return string(v[:len(v)-1]), nil
}

// decodeError decodes the byte slice as an Error. The '-' prefix
// is assumed to be already consumed.
func decodeError(r BytesReader) (interface{}, error) {
	return decodeSimpleString(r)
}
