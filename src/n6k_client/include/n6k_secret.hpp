#pragma once

#include "duckdb/main/secret/secret.hpp"

namespace duckdb {

class ExtensionLoader;

// DuckDB 2.0.1's MatchScore wants '/' after an authority-only prefix, so it refuses the "n6k://host:" a bare-host SCOPE
// is stored as. NormalizeSecretScope already ends every prefix on a boundary. Secrets loaded from disk don't get this
// class; LookupN6kSecret covers them.
class N6kSecret : public KeyValueSecret {
public:
	using KeyValueSecret::KeyValueSecret;
	explicit N6kSecret(const KeyValueSecret &secret) : KeyValueSecret(secret) {
	}

	int64_t MatchScore(const string &path) const override;
	unique_ptr<const BaseSecret> Clone() const override {
		return make_uniq<N6kSecret>(*this);
	}
};

// Registers the n6k secret type + config provider (CREATE SECRET (TYPE n6k, TOKEN '…', SCOPE 'host')).
void RegisterN6kSecret(ExtensionLoader &loader);

} // namespace duckdb
