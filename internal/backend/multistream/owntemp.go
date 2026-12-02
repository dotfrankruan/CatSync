package multistream

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/pkg/sftp"
)

// ErrNotOwnTemp rejects a cleanup whose path is not CatSync's temporary
// object for the given final path. Nothing is removed.
var ErrNotOwnTemp = errors.New("multistream: not this transfer's temporary object")

// tempPrefix starts the name of every temporary object (randomTempPath,
// randomLocalTempPath).
const tempPrefix = ".catsync-tmp-"

// tempTokenLen is the length of the random hex suffix of a temp name.
const tempTokenLen = 24

// isOwnTempName reports whether tempBase is the name randomTempPath and
// randomLocalTempPath give a temp of a final file named finalBase:
// ".catsync-tmp-<finalBase>-<24 lowercase hex digits>".
func isOwnTempName(finalBase, tempBase string) bool {
	rest, ok := strings.CutPrefix(tempBase, tempPrefix+finalBase+"-")
	if !ok || len(rest) != tempTokenLen {
		return false
	}
	for _, r := range rest {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// IsOwnRemoteTemp reports whether the remote POSIX path tempPath is a
// temporary object CatSync creates for finalPath: same directory, and the
// name randomTempPath builds.
func IsOwnRemoteTemp(finalPath, tempPath string) bool {
	if (RemoteTempSpec{FinalPath: finalPath, TempPath: tempPath}).validate() != nil {
		return false
	}
	return isOwnTempName(path.Base(finalPath), path.Base(tempPath))
}

// IsOwnLocalTemp is IsOwnRemoteTemp for a local download temp.
func IsOwnLocalTemp(finalPath, tempPath string) bool {
	if !filepath.IsAbs(finalPath) || !filepath.IsAbs(tempPath) ||
		filepath.Clean(finalPath) != finalPath || filepath.Clean(tempPath) != tempPath ||
		filepath.Dir(finalPath) != filepath.Dir(tempPath) {
		return false
	}
	return isOwnTempName(filepath.Base(finalPath), filepath.Base(tempPath))
}

// RemoveOwnRemoteTemp removes tempPath when it is CatSync's temporary
// object for finalPath (IsOwnRemoteTemp) and a regular file. A missing temp
// is success. It never touches finalPath: the temp name is a separate
// directory entry, so even a temp that is hardlinked to a published final
// only loses its extra name.
func RemoveOwnRemoteTemp(client *sftp.Client, finalPath, tempPath string) error {
	if client == nil {
		return fmt.Errorf("%w: nil sftp client", ErrInvalidRemoteTemp)
	}
	return removeOwnRemoteTemp(clientOps{client}, finalPath, tempPath)
}

func removeOwnRemoteTemp(ops remoteOps, finalPath, tempPath string) error {
	if !IsOwnRemoteTemp(finalPath, tempPath) {
		return fmt.Errorf("%w: %q for %q", ErrNotOwnTemp, tempPath, finalPath)
	}
	fi, err := ops.Lstat(tempPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("multistream: lstat temp: %w", err)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrNotOwnTemp, tempPath)
	}
	if err := ops.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("multistream: remove temp: %w", err)
	}
	return nil
}

// RemoveOwnLocalTemp is RemoveOwnRemoteTemp for a local download temp.
func RemoveOwnLocalTemp(finalPath, tempPath string) error {
	if !IsOwnLocalTemp(finalPath, tempPath) {
		return fmt.Errorf("%w: %q for %q", ErrNotOwnTemp, tempPath, finalPath)
	}
	fi, err := os.Lstat(tempPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("multistream: lstat local temp: %w", err)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrNotOwnTemp, tempPath)
	}
	if err := os.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("multistream: remove local temp: %w", err)
	}
	return nil
}
