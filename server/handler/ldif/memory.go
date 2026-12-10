/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"github.com/go-ldap/ldif"
	"github.com/spacewander/go-suffix-tree"
)

type ldifMemoryValue struct {
	l *ldif.LDIF
	t *suffix.Tree

	index Index

	// generation identifies this loaded snapshot. It changes whenever the
	// LDIF data is reloaded and invalidates paging cursors from older data.
	generation uint64
}
