/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import "time"

type Options struct {
	BaseDN                  string
	AdminDN                 string
	AllowLocalAnonymousBind bool

	DefaultCompany    string
	DefaultMailDomain string

	TemplateExtraVars      map[string]interface{}
	TemplateEngineDisabled bool
	TemplateDebug          bool

	// PagingTTL is how long a paged search cursor remains valid. Zero
	// selects the default of 15 minutes.
	PagingTTL time.Duration

	templateBasePath string
}
