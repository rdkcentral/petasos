// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

package redirect

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/rdkcentral/petasos/internal/ring"
)

func TestHandler(t *testing.T) {
	r := ring.New(0, "http")
	h := Handler{Instances: r}

	do := func(device string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v3/device/x/config/", http.NoBody)
		if device != "" {
			req.Header.Set(DeviceNameHeader, device)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	assert.Equal(t, http.StatusBadRequest, do("").Code)
	assert.Equal(t, http.StatusBadRequest, do("not a device").Code)
	assert.Equal(t, http.StatusInternalServerError, do("mac:112233445566").Code)

	r.Update("a", []string{"talaria:6200"}, nil)
	rec := do("MAC:11:22:33:44:55:66")
	assert.Equal(t, http.StatusTemporaryRedirect, rec.Code)
	assert.Equal(t, "http://talaria:6200/api/v3/device/x/config", rec.Header().Get("Location"))
}
