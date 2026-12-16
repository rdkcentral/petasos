// SPDX-FileCopyrightText: 2016 Comcast Cable Communications Management, LLC
// SPDX-License-Identifier: Apache-2.0

// Package redirect serves the primary petasos endpoint, which redirects each
// request to the instance responsible for the device it is for.
package redirect

import (
	"errors"
	"net/http"
	"strings"

	"go.uber.org/zap"

	"github.com/rdkcentral/sallust/sallusthttp"
	"github.com/rdkcentral/wrp-go/v5"
)

// DeviceNameHeader is the request header that names the device.
const DeviceNameHeader = "X-Webpa-Device-Name"

var errMissingDeviceName = errors.New("missing device name header")

// InstanceGetter finds the instance responsible for a key.
type InstanceGetter interface {
	Get(key []byte) (string, error)
}

// deviceHashKey is the consistent hashing key for the device a request is
// for: the canonical form of the ID in the device name header.
func deviceHashKey(request *http.Request) ([]byte, error) {
	name := request.Header.Get(DeviceNameHeader)
	if name == "" {
		return nil, errMissingDeviceName
	}

	id, err := wrp.ParseDeviceID(name)
	if err != nil {
		return nil, err
	}

	return id.Bytes(), nil
}

// Handler redirects every request to the instance responsible for the
// device the request is for.
type Handler struct {
	Instances InstanceGetter
	// Code is the redirect status.  It defaults to 307.
	Code int
}

func (rh Handler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	logger := sallusthttp.Get(request)

	key, err := deviceHashKey(request)
	if err != nil {
		logger.Error("unable to obtain service key from request", zap.Error(err))
		http.Error(response, err.Error(), http.StatusBadRequest)
		return
	}

	instance, err := rh.Instances.Get(key)
	if err != nil {
		logger.Error("unable to find an instance", zap.Error(err))
		http.Error(response, err.Error(), http.StatusInternalServerError)
		return
	}

	instance += strings.TrimRight(request.RequestURI, "/")
	logger.Debug("redirecting", zap.String("instance", instance))

	code := rh.Code
	if code < 300 {
		code = http.StatusTemporaryRedirect
	}
	// the target comes from service discovery, never from the request
	http.Redirect(response, request, instance, code) //nolint:gosec // G710: instance is not request input
}
