//go:build amd64 && !purego && !noasm

package node

//go:noescape
func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int)

//go:noescape
func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int)

//go:noescape
func searchLeafColumnarV2BE16Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, targetHi uint64, targetLo uint64) (idx int, found int)

//go:noescape
func searchLeafPlainBE16Asm(data *byte, dataLen int, count int, targetHi uint64, targetLo uint64) (idx int, found int)

//go:noescape
func searchLeafColumnarV2VarlenAsm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target *byte, targetLen int) (idx int, found int)

//go:noescape
func searchLeafPlainVarlenAsm(data *byte, dataLen int, count int, target *byte, targetLen int) (idx int, found int)
