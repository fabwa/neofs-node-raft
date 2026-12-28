package putsvc

import (
	"sync"
)

const defaultAllocSize = 1024

var putBytesPool = &sync.Pool{
	New: func() any { return make([]byte, 0, defaultAllocSize) },
}

func getPayload(minSize int) []byte {
	b := putBytesPool.Get().([]byte)
	if cap(b) < minSize {
		putPayload(b)
		return make([]byte, 0, minSize)
	}
	return b
}

func putPayload(p []byte) {
	//nolint:staticcheck
	putBytesPool.Put(p[:0])
}
