/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package difftracker

import (
	"fmt"
	"strconv"
	"strings"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

type egressConfig struct {
	IdleTimeoutMinutes int32
	IPv4Count          int
	IPv6Count          int
}

func baseEgressConfig(ipv6 bool) egressConfig {
	cfg := egressConfig{IdleTimeoutMinutes: consts.ServiceEgressGatewayIdleTimeoutDefaultMinutes, IPv4Count: 1}
	if ipv6 {
		cfg.IPv6Count = 1
	}
	return cfg
}

func parseEgressConfig(annotations map[string]string, ipv6 bool) (egressConfig, error) {
	var unknown string
	for key := range annotations {
		switch key {
		case consts.PodAnnotationServiceEgressGatewayIdleTimeout, consts.PodAnnotationServiceEgressGatewayPublicIPCount,
			consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6:
			continue
		}
		if isEgressConfigAnnotation(key) && (unknown == "" || key < unknown) {
			unknown = key
		}
	}
	if unknown != "" {
		return egressConfig{}, fmt.Errorf("unknown egress configuration annotation %q", unknown)
	}
	cfg := baseEgressConfig(ipv6)
	if raw, ok := annotations[consts.PodAnnotationServiceEgressGatewayIdleTimeout]; ok {
		minutes, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil || minutes < int64(consts.ServiceEgressGatewayIdleTimeoutMinMinutes) ||
			minutes > int64(consts.ServiceEgressGatewayIdleTimeoutMaxMinutes) {
			return egressConfig{}, fmt.Errorf("%s must be an integer from %d to %d minutes, got %q",
				consts.PodAnnotationServiceEgressGatewayIdleTimeout,
				consts.ServiceEgressGatewayIdleTimeoutMinMinutes,
				consts.ServiceEgressGatewayIdleTimeoutMaxMinutes, raw)
		}
		cfg.IdleTimeoutMinutes = int32(minutes)
	}
	for _, key := range []string{consts.PodAnnotationServiceEgressGatewayPublicIPCount, consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6} {
		raw, ok := annotations[key]
		if !ok {
			continue
		}
		count, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || count < 1 || count > consts.ServiceEgressGatewayPublicIPCountMax {
			return egressConfig{}, fmt.Errorf("%s must be an integer from 1 to %d, got %q", key, consts.ServiceEgressGatewayPublicIPCountMax, raw)
		}
		if key == consts.PodAnnotationServiceEgressGatewayPublicIPCount {
			cfg.IPv4Count = count
		} else if ipv6 {
			cfg.IPv6Count = count
		} else {
			return egressConfig{}, fmt.Errorf("%s requires an IPv6 egress gateway", key)
		}
	}
	return cfg, nil
}

func hasEgressConfig(annotations map[string]string) bool {
	for key := range annotations {
		if isEgressConfigAnnotation(key) {
			return true
		}
	}
	return false
}

func isEgressConfigAnnotation(key string) bool {
	return strings.HasPrefix(key, consts.PodLabelServiceEgressGateway+"-") &&
		key != consts.PodAnnotationServiceEgressGatewayResourceGroup
}
