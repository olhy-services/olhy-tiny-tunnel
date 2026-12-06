//go:build unix

package telemetry

import "syscall"

// diskUsage reads free space with statfs. Available distinguishes "zero bytes
// free" from "could not read the volume".
func diskUsage(path string) DiskInfo {
	info := DiskInfo{Path: path}
	if path == "" {
		return info
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return info
	}
	total := uint64(st.Blocks) * uint64(st.Bsize)
	free := uint64(st.Bavail) * uint64(st.Bsize)
	if total == 0 {
		return info
	}
	if free > total {
		free = total
	}
	used := total - free
	info.TotalBytes = total
	info.FreeBytes = free
	info.UsedBytes = used
	info.UsedPercent = float64(used) / float64(total) * 100
	info.Available = true
	return info
}
