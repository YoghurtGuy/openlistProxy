package openlist

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"path"
	"strconv"
	"strings"
	"time"
)

var (
	ErrSignMissing   = errors.New("sign missing")
	ErrSignExpired   = errors.New("sign expired")
	ErrSignInvalid   = errors.New("sign invalid")
	ErrExpireInvalid = errors.New("expire invalid")
	ErrExpireMissing = errors.New("expire missing")
	ErrInvalidPath   = errors.New("invalid proxy path")
)

// GenerateSign generates an OpenList-compatible HMAC-SHA256 signature for reqPath and expire unix timestamp.
// expire == 0 indicates a non-expiring signature, matching OpenList pkg/sign/hmac.go.
func GenerateSign(secret, reqPath string, expire int64) string {
	h := hmac.New(sha256.New, []byte(secret))
	exp := strconv.FormatInt(expire, 10)
	_, _ = io.WriteString(h, reqPath+":"+exp)
	return base64.URLEncoding.EncodeToString(h.Sum(nil)) + ":" + exp
}

// VerifySign verifies an OpenList-compatible HMAC-SHA256 signature against reqPath.
func VerifySign(secret, reqPath, sign string, now time.Time) error {
	sign = strings.TrimSuffix(sign, "/")
	if sign == "" {
		return ErrSignMissing
	}
	lastColon := strings.LastIndex(sign, ":")
	if lastColon < 0 {
		return ErrExpireMissing
	}
	expStr := sign[lastColon+1:]
	if expStr == "" {
		return ErrExpireMissing
	}
	expires, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return ErrExpireInvalid
	}
	if expires != 0 && expires < now.Unix() {
		return ErrSignExpired
	}
	expected := GenerateSign(secret, reqPath, expires)
	if !hmac.Equal([]byte(expected), []byte(sign)) {
		return ErrSignInvalid
	}
	return nil
}

// CleanProxyPath validates and normalizes a requested media path, rejecting directory traversal.
func CleanProxyPath(rawPath string) (string, error) {
	if rawPath == "" || strings.ContainsRune(rawPath, '\x00') {
		return "", ErrInvalidPath
	}
	normalized := strings.ReplaceAll(rawPath, "\\", "/")
	for _, seg := range strings.Split(normalized, "/") {
		if seg == ".." {
			return "", ErrInvalidPath
		}
	}
	cleaned := path.Clean("/" + strings.TrimPrefix(normalized, "/"))
	if cleaned == "/" || cleaned == "" {
		return "", ErrInvalidPath
	}
	return cleaned, nil
}
