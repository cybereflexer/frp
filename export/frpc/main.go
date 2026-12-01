// Copyright 2026 The frp Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

/*
#include <stdlib.h>
#include <stdint.h>

typedef void (*NativeFrpcStatusChangedCallback)(const char* event, const char* configPath);

static void invokeStatusCallback(NativeFrpcStatusChangedCallback cb, const char* event, const char* configPath) {
	cb(event, configPath);
}
*/
import "C"
import (
	"runtime/cgo"
	"unsafe"
)

//export NewClientManager
func NewClientManager(level *C.char, callback C.NativeFrpcStatusChangedCallback) C.uintptr_t {
	cb := func(payload CallbackPayload) {
		evt := C.CString(payload.Event)
		defer C.free(unsafe.Pointer(evt))

		path := C.CString(payload.ConfigPath)
		defer C.free(unsafe.Pointer(path))

		C.invokeStatusCallback(callback, evt, path)
	}

	m := newClientManager(C.GoString(level), cb)
	return C.uintptr_t(cgo.NewHandle(m))
}

//export DestroyClientManager
func DestroyClientManager(handle C.uintptr_t) {
	m := cgo.Handle(handle).Value().(*ClientManager)
	m.logger.Infof("destroy frp client manager")
	m.stopAllClients()
	cgo.Handle(handle).Delete()
}

//export StartClient
func StartClient(handle C.uintptr_t, configPath *C.char) {
	path := C.GoString(configPath)
	m := cgo.Handle(handle).Value().(*ClientManager)
	m.startClient(path)
}

//export StopClient
func StopClient(handle C.uintptr_t, configPath *C.char) {
	path := C.GoString(configPath)
	m := cgo.Handle(handle).Value().(*ClientManager)
	m.stopClient(path)
}

//export StopAllClients
func StopAllClients(handle C.uintptr_t) {
	m := cgo.Handle(handle).Value().(*ClientManager)
	m.stopAllClients()
}

func main() {}
