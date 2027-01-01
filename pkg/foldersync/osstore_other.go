//go:build !unix

package foldersync

// On a platform with no statfs this store cannot say how much room it has,
// and the engine then answers every proposal "no, free space unknown".
func volumeFree(string) (free, total int64) { return FreeUnknown, 0 }
