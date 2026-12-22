package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/hashicorp/consul/api"
)

// ConsulResolver 从 Consul 健康服务中解析 ping 目标。
// 目标地址优先从 ServiceMeta 的指定字段提取，缺失时回退到 Service.Address。
type ConsulResolver struct {
	client        *api.Client
	services      []string
	metaKey       string // ServiceMeta 中存放目标地址的键名，如 "ping_target"
	passingOnly   bool
	refreshPeriod time.Duration

	mu      sync.RWMutex
	targets []string // 当前解析出的目标列表
}

// NewConsulResolver 创建 Consul 解析器。
func NewConsulResolver(address, token string, services []string, metaKey string, passingOnly bool, refresh time.Duration) (*ConsulResolver, error) {
	cfg := api.DefaultConfig()
	cfg.Address = address
	if token != "" {
		cfg.Token = token
	}

	client, err := api.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("create consul client: %w", err)
	}

	return &ConsulResolver{
		client:        client,
		services:      services,
		metaKey:       metaKey,
		passingOnly:   passingOnly,
		refreshPeriod: refresh,
	}, nil
}

// Start 启动后台轮询，定期刷新目标列表。
// 返回一个 channel，当目标发生变化时发送新的目标切片。
func (r *ConsulResolver) Start(ctx context.Context) <-chan []string {
	ch := make(chan []string, 1)

	go func() {
		ticker := time.NewTicker(r.refreshPeriod)
		defer ticker.Stop()

		// 启动时立即拉取一次
		if targets, changed := r.refresh(); changed {
			ch <- targets
		}

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if targets, changed := r.refresh(); changed {
					select {
					case ch <- targets:
					default:
						// 消费端较慢时丢弃旧通知，避免阻塞轮询
					}
				}
			}
		}
	}()

	return ch
}

// refresh 查询所有配置的服务，合并去重后返回目标列表。
// 第二个返回值表示与上次相比是否发生变化。
func (r *ConsulResolver) refresh() ([]string, bool) {
	var all []string
	seen := make(map[string]struct{})

	for _, svc := range r.services {
		entries, _, err := r.client.Health().Service(svc, "", r.passingOnly, nil)
		log.Printf("consul query service=%s entries=%d err=%v", svc, len(entries), err)
		if err != nil {
			log.Printf("consul resolver: query service %q failed: %v", svc, err)
			continue
		}

		for _, entry := range entries {
			target := r.extractTarget(entry)
			log.Printf("consul extracted target=%q meta=%v serviceAddr=%q nodeAddr=%q",
    				target, entry.Service.Meta, entry.Service.Address, entry.Node.Address)
			if target == "" {
				continue
			}
			if _, ok := seen[target]; ok {
				continue
			}
			seen[target] = struct{}{}
			all = append(all, target)
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if equalStringSlices(r.targets, all) {
		return r.targets, false
	}
	r.targets = all
	return all, true
}

// extractTarget 从单个健康服务条目中提取 ping 目标地址。
// 优先使用 ServiceMeta[metaKey]，否则回退到 Service.Address。
func (r *ConsulResolver) extractTarget(entry *api.ServiceEntry) string {
	if entry.Service == nil {
		return ""
	}

	// 优先从 ServiceMeta 提取
	if r.metaKey != "" && entry.Service.Meta != nil {
		if v, ok := entry.Service.Meta[r.metaKey]; ok && v != "" {
			return v
		}
	}

	// 回退到服务注册的 Address
	if entry.Service.Address != "" {
		return entry.Service.Address
	}

	// 最后回退到节点地址
	if entry.Node != nil && entry.Node.Address != "" {
		return entry.Node.Address
	}

	return ""
}

// equalStringSlices 判断两个字符串切片是否完全一致（顺序敏感）。
func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}