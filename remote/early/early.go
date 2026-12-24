// Package early keeps rclone from creating ~/.config/rclone when it is linked
// in. rclone does that before main unless this variable is set. Go initializes
// packages that are ready in the order of their import paths, so this one, which
// needs only os, comes before every package of rclone.
package early

import "os"

func init() {
	os.Setenv("RCLONE_CONFIG", os.DevNull)
}
