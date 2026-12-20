//go:build darwin

package rootpublication

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	darwinAttrBitMapCount = 5
	darwinVolUUIDDomain   = "treedb/darwin-vol-uuid/v1\x00"
	// fgetattrlist reply layout:
	//   uint32 length (4)
	//   attribute_set_t returned (5 * uint32 = 20)
	//   uuid_t vol_uuid (16)
	darwinVolAttrReturnedOff = 4 + 4
	darwinVolUUIDOff         = 4 + 20
	darwinVolUUIDMinLen      = darwinVolUUIDOff + 16
)

func darwinStableVolumeIDFromUUID(uuid [16]byte) uint64 {
	h := sha256.New()
	h.Write([]byte(darwinVolUUIDDomain))
	h.Write(uuid[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return binary.LittleEndian.Uint64(sum[:8])
}

func buildDarwinStableIdentity(dev, ino uint64, volUUID [16]byte, hasVolUUID bool) StableIdentity {
	volID := dev
	if hasVolUUID && volUUID != [16]byte{} {
		volID = darwinStableVolumeIDFromUUID(volUUID)
	}
	var objectID [16]byte
	binary.LittleEndian.PutUint64(objectID[:8], volID)
	binary.LittleEndian.PutUint64(objectID[8:], ino)
	return StableIdentity{
		Platform: "darwin",
		VolumeID: volID,
		ObjectID: objectID,
	}
}

func darwinVolumeUUIDFromFD(fd int) (uuid [16]byte, ok bool, err error) {
	attrList := unix.Attrlist{
		Bitmapcount: darwinAttrBitMapCount,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS,
		Volattr:     unix.ATTR_VOL_INFO | unix.ATTR_VOL_UUID,
	}
	var buf [64]byte
	for {
		_, _, errno := unix.Syscall6(
			unix.SYS_FGETATTRLIST,
			uintptr(fd),
			uintptr(unsafe.Pointer(&attrList)),
			uintptr(unsafe.Pointer(&buf[0])),
			uintptr(len(buf)),
			0,
			0,
		)
		if errno == unix.EINTR {
			continue
		}
		if errno != 0 {
			switch errno {
			case unix.ENOTSUP, unix.EOPNOTSUPP, unix.EINVAL, unix.ENOSYS:
				return [16]byte{}, false, nil
			default:
				return [16]byte{}, false, errno
			}
		}
		break
	}
	length := binary.LittleEndian.Uint32(buf[0:4])
	if length < darwinVolUUIDMinLen || int(length) > len(buf) {
		return [16]byte{}, false, nil
	}
	returnedVol := binary.LittleEndian.Uint32(buf[darwinVolAttrReturnedOff : darwinVolAttrReturnedOff+4])
	if returnedVol&unix.ATTR_VOL_UUID == 0 {
		return [16]byte{}, false, nil
	}
	copy(uuid[:], buf[darwinVolUUIDOff:darwinVolUUIDMinLen])
	if uuid == [16]byte{} {
		return [16]byte{}, false, nil
	}
	return uuid, true, nil
}

func platformStableIdentityFromFile(file *os.File) (StableIdentity, error) {
	if file == nil {
		return StableIdentity{}, os.ErrInvalid
	}
	var stat unix.Stat_t
	for {
		err := unix.Fstat(int(file.Fd()), &stat)
		if err == nil {
			break
		}
		if err != unix.EINTR {
			return StableIdentity{}, fmt.Errorf("fstat stable resource: %w", err)
		}
	}
	volUUID, hasVolUUID, err := darwinVolumeUUIDFromFD(int(file.Fd()))
	if err != nil {
		return StableIdentity{}, fmt.Errorf("fgetattrlist stable resource volume uuid: %w", err)
	}
	return buildDarwinStableIdentity(uint64(stat.Dev), uint64(stat.Ino), volUUID, hasVolUUID), nil
}
