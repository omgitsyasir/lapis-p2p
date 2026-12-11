// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import "github.com/omgitsyasir/lapis-p2p/internal/jsonschema"

// SchemaID is the $id of the config JSON Schema.
const SchemaID = "https://github.com/omgitsyasir/lapis-p2p/schema/config.v1.json"

// JSONSchema returns the JSON Schema of the config file, generated from Config.
func JSONSchema() map[string]any {
	return jsonschema.Document(SchemaID, "lapis-p2p profile configuration", Config{})
}
