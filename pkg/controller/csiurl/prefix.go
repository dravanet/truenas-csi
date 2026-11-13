package csiurl

import "strings"

// strip removes the driver's <nas>: routing prefix from id in place.
func (b *Backend) strip(id *string) {
	*id = strings.TrimPrefix(*id, b.prefix+":")
}

// add adds the driver's <nas>: routing prefix to id in place.
func (b *Backend) add(id *string) {
	if *id != "" {
		*id = b.prefix + ":" + *id
	}
}
