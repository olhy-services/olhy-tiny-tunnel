//go:build !unix

package telemetry

// diskUsage is a no-op on platforms without statfs. The API reports
// available=false instead of inventing numbers.
func diskUsage(path string) DiskInfo {
	return DiskInfo{Path: path}
}
