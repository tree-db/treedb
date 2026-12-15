package objstore

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	defaultListMaxKeys          = 1000
	maxListObjectsResponseBytes = 32 << 20 // 32 MiB safety cap
)

// ObjectEntry describes one object returned by ListBackend.List.
type ObjectEntry struct {
	Key          string
	Size         int64
	ETag         string
	LastModified time.Time
}

// ListPage is a paginated listing response returned by ListBackend.List.
type ListPage struct {
	Objects    []ObjectEntry
	NextCursor string
	Truncated  bool
}

// ListBackend is an optional Backend extension supporting lexicographically
// ordered prefix listing with cursor pagination.
type ListBackend interface {
	List(ctx context.Context, prefix, cursor string, maxKeys int) (ListPage, error)
}

func cleanListPrefix(prefix string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(prefix, "\\", "/"))
	trimmed = strings.TrimPrefix(trimmed, "/")
	if trimmed == "" {
		return "", nil
	}
	hasTrailingSlash := strings.HasSuffix(trimmed, "/")
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("objstore: invalid list prefix %q", prefix)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." {
		return "", nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: invalid list prefix %q", prefix)
	}
	if hasTrailingSlash {
		return cleaned + "/", nil
	}
	return cleaned, nil
}

func paginateObjectEntries(sorted []ObjectEntry, cursor string, maxKeys int) ListPage {
	if maxKeys <= 0 {
		maxKeys = defaultListMaxKeys
	}
	start := 0
	if cursor != "" {
		start = sort.Search(len(sorted), func(i int) bool {
			return sorted[i].Key > cursor
		})
	}
	if start >= len(sorted) {
		return ListPage{}
	}
	remaining := sorted[start:]
	if len(remaining) > maxKeys {
		pageObjs := make([]ObjectEntry, maxKeys)
		copy(pageObjs, remaining[:maxKeys])
		return ListPage{
			Objects:    pageObjs,
			NextCursor: pageObjs[maxKeys-1].Key,
			Truncated:  true,
		}
	}
	pageObjs := make([]ObjectEntry, len(remaining))
	copy(pageObjs, remaining)
	return ListPage{
		Objects: pageObjs,
	}
}

type s3ListContentsXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

// List queries an S3-compatible bucket-root BaseURL using ListObjectsV2
// (GET <BaseURL>?list-type=2&prefix=...&continuation-token=...&max-keys=...)
// and streams the XML <ListBucketResult> response with a 32 MiB safety cap.
//
// List expects HTTPBackend.BaseURL to point at the bucket root (either
// virtual-hosted style such as "https://bucket.s3.region.amazonaws.com" or
// path-style such as "https://endpoint/bucket"). When maxKeys <= 0, it
// defaults to 1000. Zero-byte directory-marker keys ending in "/" are skipped.
func (b *HTTPBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (ListPage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b == nil || strings.TrimSpace(b.BaseURL) == "" {
		return ListPage{}, errors.New("objstore: HTTPBackend BaseURL is empty")
	}
	cleanPrefix, err := cleanListPrefix(prefix)
	if err != nil {
		return ListPage{}, err
	}
	if maxKeys <= 0 {
		maxKeys = defaultListMaxKeys
	}

	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(b.BaseURL), "/"))
	if err != nil {
		return ListPage{}, fmt.Errorf("objstore: invalid HTTPBackend BaseURL %q: %w", b.BaseURL, err)
	}
	if u.Path == "" {
		u.Path = "/"
	}
	q := u.Query()
	q.Set("list-type", "2")
	if cleanPrefix != "" {
		q.Set("prefix", cleanPrefix)
	}
	if cursor != "" {
		q.Set("continuation-token", cursor)
	}
	q.Set("max-keys", strconv.Itoa(maxKeys))
	// Use RFC 3986 sorted query encoding so the wire query string matches
	// AWS SigV4 canonicalQueryString exactly (including %20, %2B, %2F, %3D).
	u.RawQuery = canonicalQueryString(q)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return ListPage{}, err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := b.httpClient().Do(req)
	if err != nil {
		return ListPage{}, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return ListPage{}, fmt.Errorf("objstore: LIST %q failed with status %d", cleanPrefix, resp.StatusCode)
	}

	page, err := decodeListObjectsV2XML(resp.Body)
	if err != nil {
		_ = resp.Body.Close()
		return ListPage{}, err
	}
	_, _ = io.CopyN(io.Discard, resp.Body, 4<<10)
	_ = resp.Body.Close()
	return page, nil
}

func decodeListObjectsV2XML(r io.Reader) (ListPage, error) {
	lr := &io.LimitedReader{R: r, N: maxListObjectsResponseBytes + 1}
	dec := xml.NewDecoder(lr)

	var (
		page           ListPage
		sawRoot        bool
		sawIsTruncated bool
		encodingType   string
	)

	// Locate root element.
	for {
		tok, err := dec.Token()
		if err != nil {
			if lr.N == 0 {
				return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
			}
			return ListPage{}, fmt.Errorf("objstore: parse ListObjectsV2 XML: %w", err)
		}
		if start, ok := tok.(xml.StartElement); ok {
			if start.Name.Local != "ListBucketResult" {
				return ListPage{}, fmt.Errorf("objstore: unexpected ListObjectsV2 XML root <%s>", start.Name.Local)
			}
			sawRoot = true
			break
		}
	}
	if !sawRoot {
		return ListPage{}, errors.New("objstore: empty ListObjectsV2 XML response")
	}

	// Stream direct children of <ListBucketResult>.
	for {
		tok, err := dec.Token()
		if err != nil {
			if lr.N == 0 {
				return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
			}
			if errors.Is(err, io.EOF) {
				return ListPage{}, errors.New("objstore: truncated ListObjectsV2 XML response")
			}
			return ListPage{}, fmt.Errorf("objstore: parse ListObjectsV2 XML: %w", err)
		}
		switch t := tok.(type) {
		case xml.EndElement:
			if t.Name.Local == "ListBucketResult" {
				if lr.N == 0 {
					return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
				}
				if strings.EqualFold(encodingType, "url") {
					filtered := page.Objects[:0]
					for _, obj := range page.Objects {
						if unescaped, uErr := url.QueryUnescape(obj.Key); uErr == nil {
							obj.Key = unescaped
						}
						if obj.Size == 0 && strings.HasSuffix(obj.Key, "/") {
							continue
						}
						filtered = append(filtered, obj)
					}
					page.Objects = filtered
					// NextContinuationToken is opaque and not URL-encoded by S3
					// EncodingType=url; preserve page.NextCursor verbatim.
				} else {
					filtered := page.Objects[:0]
					for _, obj := range page.Objects {
						if obj.Size == 0 && strings.HasSuffix(obj.Key, "/") {
							continue
						}
						filtered = append(filtered, obj)
					}
					page.Objects = filtered
				}
				if !sawIsTruncated {
					return ListPage{}, errors.New("objstore: ListObjectsV2 response missing <IsTruncated>")
				}
				if page.Truncated && page.NextCursor == "" {
					return ListPage{}, errors.New("objstore: ListObjectsV2 response truncated without NextContinuationToken")
				}
				if !page.Truncated && page.NextCursor != "" {
					return ListPage{}, errors.New("objstore: ListObjectsV2 response has IsTruncated=false with non-empty NextContinuationToken")
				}
				// Verify no trailing garbage, second root element, or read/size-limit
				// error follows </ListBucketResult>.
				for {
					tailTok, tailErr := dec.Token()
					if errors.Is(tailErr, io.EOF) {
						break
					}
					if tailErr != nil {
						if lr.N == 0 {
							return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
						}
						return ListPage{}, fmt.Errorf("objstore: parse trailing ListObjectsV2 XML: %w", tailErr)
					}
					if cd, ok := tailTok.(xml.CharData); ok && len(strings.TrimSpace(string(cd))) == 0 {
						continue
					}
					return ListPage{}, errors.New("objstore: unexpected trailing content after </ListBucketResult>")
				}
				return page, nil
			}
		case xml.StartElement:
			switch t.Name.Local {
			case "Contents":
				var item s3ListContentsXML
				if err := dec.DecodeElement(&item, &t); err != nil {
					if lr.N == 0 {
						return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
					}
					return ListPage{}, fmt.Errorf("objstore: decode ListObjectsV2 <Contents>: %w", err)
				}
				var lastMod time.Time
				if rawTS := strings.TrimSpace(item.LastModified); rawTS != "" {
					parsed, pErr := time.Parse(time.RFC3339Nano, rawTS)
					if pErr != nil {
						return ListPage{}, fmt.Errorf("objstore: parse ListObjectsV2 LastModified %q: %w", rawTS, pErr)
					}
					lastMod = parsed.UTC()
				}
				page.Objects = append(page.Objects, ObjectEntry{
					Key:          item.Key,
					Size:         item.Size,
					ETag:         normalizeETag(item.ETag),
					LastModified: lastMod,
				})
			case "IsTruncated":
				var raw string
				if err := dec.DecodeElement(&raw, &t); err != nil {
					if lr.N == 0 {
						return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
					}
					return ListPage{}, fmt.Errorf("objstore: decode ListObjectsV2 <IsTruncated>: %w", err)
				}
				switch strings.ToLower(strings.TrimSpace(raw)) {
				case "true", "1":
					page.Truncated = true
				case "false", "0":
					page.Truncated = false
				default:
					return ListPage{}, fmt.Errorf("objstore: invalid ListObjectsV2 <IsTruncated> value %q", raw)
				}
				sawIsTruncated = true
			case "NextContinuationToken":
				var raw string
				if err := dec.DecodeElement(&raw, &t); err != nil {
					if lr.N == 0 {
						return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
					}
					return ListPage{}, fmt.Errorf("objstore: decode ListObjectsV2 <NextContinuationToken>: %w", err)
				}
				page.NextCursor = raw
			case "EncodingType":
				var raw string
				if err := dec.DecodeElement(&raw, &t); err != nil {
					if lr.N == 0 {
						return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
					}
					return ListPage{}, fmt.Errorf("objstore: decode ListObjectsV2 <EncodingType>: %w", err)
				}
				encodingType = strings.TrimSpace(raw)
			default:
				if err := dec.Skip(); err != nil {
					if lr.N == 0 {
						return ListPage{}, fmt.Errorf("objstore: ListObjectsV2 response exceeds %d byte limit", maxListObjectsResponseBytes)
					}
					return ListPage{}, fmt.Errorf("objstore: skip ListObjectsV2 <%s>: %w", t.Name.Local, err)
				}
			}
		}
	}
}

func isFSTempFileName(base string) bool {
	return strings.HasPrefix(base, ".objstore-") && strings.HasSuffix(base, ".tmp")
}

// List walks <Root>/<prefix> (resolving symlinked roots and pruning
// non-matching directories), sorts matching object keys, selects the requested
// cursor/maxKeys page BEFORE opening or hashing files, and returns sorted
// ObjectEntry pages with cursor pagination.
func (b *FSBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (ListPage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ListPage{}, err
		}
	}
	if b == nil || strings.TrimSpace(b.Root) == "" {
		return ListPage{}, errors.New("objstore: FSBackend root is empty")
	}
	cleanPrefix, err := cleanListPrefix(prefix)
	if err != nil {
		return ListPage{}, err
	}
	if maxKeys <= 0 {
		maxKeys = defaultListMaxKeys
	}

	root := filepath.Clean(b.Root)
	if resolved, evalErr := filepath.EvalSymlinks(root); evalErr == nil {
		root = resolved
	}
	walkRoot := root
	if cleanPrefix != "" {
		if strings.HasSuffix(cleanPrefix, "/") {
			walkRoot = filepath.Join(root, filepath.FromSlash(strings.TrimSuffix(cleanPrefix, "/")))
		} else if dir := path.Dir(cleanPrefix); dir != "." && dir != "" {
			walkRoot = filepath.Join(root, filepath.FromSlash(dir))
		}
	}

	info, err := os.Stat(walkRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || (walkRoot != root && isNotDirError(err)) {
			return ListPage{}, nil
		}
		return ListPage{}, err
	}
	if !info.IsDir() {
		return ListPage{}, nil
	}

	type fsListCandidate struct {
		key     string
		absPath string
	}
	var candidates []fsListCandidate
	walkErr := filepath.WalkDir(walkRoot, func(absPath string, d fs.DirEntry, err error) error {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
		}
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if absPath == root {
			return nil
		}
		rel, relErr := filepath.Rel(root, absPath)
		if relErr != nil {
			return relErr
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			if cleanPrefix != "" {
				dirPrefix := relSlash + "/"
				if !strings.HasPrefix(dirPrefix, cleanPrefix) && !strings.HasPrefix(cleanPrefix, dirPrefix) {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if isFSTempFileName(d.Name()) {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if cleanPrefix != "" && !strings.HasPrefix(relSlash, cleanPrefix) {
			return nil
		}
		candidates = append(candidates, fsListCandidate{
			key:     relSlash,
			absPath: absPath,
		})
		return nil
	})
	if walkErr != nil {
		return ListPage{}, walkErr
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].key < candidates[j].key
	})
	start := 0
	if cursor != "" {
		start = sort.Search(len(candidates), func(i int) bool {
			return candidates[i].key > cursor
		})
	}
	if start >= len(candidates) {
		return ListPage{}, nil
	}

	pageObjs := make([]ObjectEntry, 0, min(maxKeys, len(candidates)-start))
	truncated := false
	for i := start; i < len(candidates); i++ {
		if len(pageObjs) >= maxKeys {
			truncated = true
			break
		}
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return ListPage{}, cerr
			}
		}
		cand := candidates[i]
		f, fi, openErr := openRegularNoBlock(cand.absPath)
		if openErr != nil {
			if errors.Is(openErr, os.ErrNotExist) || errors.Is(openErr, errFSNonRegular) {
				continue
			}
			return ListPage{}, openErr
		}
		etag, etagErr := b.objectETagFromFile(cand.key, f, fi)
		_ = f.Close()
		if etagErr != nil {
			return ListPage{}, etagErr
		}
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return ListPage{}, cerr
			}
		}
		pageObjs = append(pageObjs, ObjectEntry{
			Key:          cand.key,
			Size:         fi.Size(),
			ETag:         etag,
			LastModified: fi.ModTime().UTC(),
		})
	}
	if ctx != nil {
		if cerr := ctx.Err(); cerr != nil {
			return ListPage{}, cerr
		}
	}

	var nextCursor string
	if truncated && len(pageObjs) > 0 {
		nextCursor = pageObjs[len(pageObjs)-1].Key
	}
	return ListPage{
		Objects:    pageObjs,
		NextCursor: nextCursor,
		Truncated:  truncated,
	}, nil
}
