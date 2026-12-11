// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package capabilities

import (
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
)

func TestConfigVersionInSync(t *testing.T) {
	if ConfigVersion != config.CurrentVersion {
		t.Fatalf("capabilities.ConfigVersion=%d, config.CurrentVersion=%d", ConfigVersion, config.CurrentVersion)
	}
}

func TestTier(t *testing.T) {
	for in, want := range map[string]string{
		"":                  "core",
		"mesh,proxy":        "standard",
		"mesh,proxy,webrtc": "full",
		"mesh":              "custom",
	} {
		var tags []string
		if in != "" {
			tags = strings.Split(in, ",")
		}
		if got := tier(tags); got != want {
			t.Errorf("tier(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestReportMatchesTags(t *testing.T) {
	r := Get()
	if Has("mesh") != containsFeature(r.Features, "mesh") {
		t.Fatal("mesh feature and tag disagree")
	}
}

func containsFeature(fs []Feature, name string) bool {
	for _, f := range fs {
		if f.Name == name {
			return true
		}
	}
	return false
}
