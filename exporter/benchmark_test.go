//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package exporter_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jwkohnen/conntrack-stats-exporter/exporter"
)

func BenchmarkHandler(b *testing.B) {
	installMockConntrack(b)

	var (
		r = httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", http.NoBody)
		w = nullResponseWriter{}
	)

	b.ResetTimer()

	for range b.N {
		exporter.Handler().ServeHTTP(w, r)
	}
}

func BenchmarkServeHTTP(b *testing.B) {
	installMockConntrack(b)

	var (
		h = exporter.Handler()
		r = httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", http.NoBody)
		w = nullResponseWriter{}
	)

	b.ResetTimer()

	for range b.N {
		h.ServeHTTP(w, r)
	}
}

type nullResponseWriter struct{}

func (nullResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (nullResponseWriter) Header() http.Header         { return http.Header{} }
func (nullResponseWriter) WriteHeader(int)             {}
