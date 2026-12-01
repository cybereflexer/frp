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

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fatedier/frp/client"
	"github.com/fatedier/frp/pkg/config"
	"github.com/fatedier/frp/pkg/config/source"
	"github.com/fatedier/frp/pkg/config/v1/validation"
	"github.com/fatedier/frp/pkg/policy/security"
	"github.com/fatedier/golib/log"
)

const (
	EVENT_STARTED = "started"
	EVENT_STOPPED = "stopped"
)

const stopWaitTimeout = 5 * time.Second

type StatusChangedCallback func(payload CallbackPayload)

type CallbackPayload struct {
	Event      string `json:"event"`
	ConfigPath string `json:"config_path"`
}

type ClientInstance struct {
	svr    *client.Service
	cancel context.CancelCauseFunc
	done   chan struct{}
}

type ClientManager struct {
	mu       sync.Mutex
	logger   *log.Logger
	callback StatusChangedCallback
	clients  map[string]*ClientInstance
}

func newClientManager(level string, callback StatusChangedCallback) *ClientManager {
	lv, err := log.ParseLevel(level)
	if err != nil {
		lv = log.InfoLevel
	}

	logger := log.New(
		log.WithCaller(true),
		log.AddCallerSkip(1),
		log.WithLevel(lv),
		log.WithOutput(log.NewConsoleWriter(
			log.ConsoleConfig{Colorful: false},
			os.Stdout,
		)),
	)

	logger.Infof("create frp client manager with log level [%s]", lv.String())
	return &ClientManager{
		clients:  make(map[string]*ClientInstance),
		callback: callback,
		logger:   logger,
	}
}

func (m *ClientManager) startClient(configPath string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	path, err := filepath.Abs(configPath)
	if err != nil {
		return
	}
	if _, ok := m.clients[path]; ok {
		return
	}

	result, err := config.LoadClientConfigResult(path, true)
	if err != nil {
		m.logger.Errorf("load config from [%s] failed: %v", path, err)
		return
	}
	if result.IsLegacyFormat {
		m.logger.Warnf("config file [%s] uses the deprecated ini format", path)
	}

	cs := source.NewConfigSource()
	if err := cs.ReplaceAll(result.Proxies, result.Visitors); err != nil {
		return
	}
	agg := source.NewAggregator(cs)
	if result.Common.Store.IsEnabled() {
		storePath := result.Common.Store.Path
		if storePath != "" && !filepath.IsAbs(storePath) {
			storePath = filepath.Join(filepath.Dir(path), storePath)
		}
		ss, err := source.NewStoreSource(source.StoreSourceConfig{
			Path: storePath,
		})
		if err != nil {
			return
		}
		agg.SetStoreSource(ss)
	}

	uf := security.NewUnsafeFeatures(nil)
	warning, err := validation.ValidateAllClientConfig(result.Common, result.Proxies, result.Visitors, uf)
	if err != nil {
		m.logger.Errorf("validate config from [%s] failed: %v", path, err)
		return
	}
	if warning != nil {
		m.logger.Warnf("config [%s] warning: %v", path, warning)
	}

	m.logger.Infof("start frpc service for config file [%s]", path)
	svr, err := client.NewService(client.ServiceOptions{
		Common:                 result.Common,
		ConfigSourceAggregator: agg,
		UnsafeFeatures:         uf,
		ConfigFilePath:         path,
	})
	if err != nil {
		m.logger.Errorf("create frpc service for [%s] failed: %v", path, err)
		return
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	c := &ClientInstance{
		svr:    svr,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	m.clients[path] = c

	go func() {
		defer close(c.done)

		m.emit(EVENT_STARTED, path)
		err := svr.Run(ctx)
		if err != nil {
			m.logger.Errorf("frpc service for config file [%s] exited with error: %v", path, err)
		}

		m.mu.Lock()
		if cur, ok := m.clients[path]; ok && cur == c {
			delete(m.clients, path)
		}
		m.mu.Unlock()
		m.emit(EVENT_STOPPED, path)
	}()
}

func (m *ClientManager) stopClient(configPath string) {
	path, err := filepath.Abs(configPath)
	if err != nil {
		return
	}

	m.mu.Lock()
	c, ok := m.clients[path]
	if !ok {
		return
	}
	delete(m.clients, path)
	m.mu.Unlock()

	c.cancel(nil)
	select {
	case <-c.done:
	case <-time.After(stopWaitTimeout):
		m.logger.Warnf("frpc service did not exit within %v", stopWaitTimeout)
	}
}

func (m *ClientManager) stopAllClients() {
	m.mu.Lock()

	list := make([]*ClientInstance, 0, len(m.clients))
	for _, c := range m.clients {
		list = append(list, c)
	}
	m.clients = make(map[string]*ClientInstance)
	m.mu.Unlock()

	var wg sync.WaitGroup
	for _, c := range list {
		wg.Add(1)
		go func(c *ClientInstance) {
			defer wg.Done()
			c.cancel(nil)
			select {
			case <-c.done:
			case <-time.After(stopWaitTimeout):
			}
		}(c)
	}
	wg.Wait()
}

func (m *ClientManager) emit(event, configPath string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.logger.Infof("emit client [%s] event [%s]", configPath, event)
	m.callback(CallbackPayload{
		Event:      event,
		ConfigPath: configPath,
	})
}
