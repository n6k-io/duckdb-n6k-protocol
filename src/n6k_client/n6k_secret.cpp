#include "n6k_secret.hpp"
#include "n6k_credentials.hpp"
#include "n6k_endpoint.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret.hpp"

namespace duckdb {

int64_t N6kSecret::MatchScore(const string &path) const {
	auto score = prefix_paths.empty() ? 0 : NumericLimits<int64_t>::Minimum();
	for (auto &prefix : prefix_paths) {
		if (StringUtil::StartsWith(path, prefix)) {
			score = MaxValue<int64_t>(score, NumericCast<int64_t>(prefix.size()));
		}
	}
	return score;
}

static vector<string> NormalizeScope(const vector<string> &input_scope) {
	return n6k::NormalizeSecretScope(input_scope.empty() ? vector<string> {""} : input_scope);
}

static unique_ptr<BaseSecret> CreateN6kSecretFromConfig(ClientContext &context, CreateSecretInput &input) {
	auto secret = make_uniq<N6kSecret>(NormalizeScope(input.scope), input.type, input.provider, input.name);
	secret->TrySetValue("token", input);
	secret->redact_keys = {"token"};
	return std::move(secret);
}

#ifndef WASM_LOADABLE_EXTENSIONS
static bool HasNonEmptyValue(const KeyValueSecret &secret, const char *name) {
	auto value = secret.TryGetValue(name);
	return !value.IsNull() && !value.ToString().empty();
}

// refresh secret: durable credential + bits to mint short-lived JWTs (RFC 8693 or RFC 6749 §6); native-only
static unique_ptr<BaseSecret> CreateN6kRefreshSecretFromConfig(ClientContext &context, CreateSecretInput &input) {
	auto secret = make_uniq<N6kSecret>(NormalizeScope(input.scope), input.type, input.provider, input.name);
	secret->TrySetValue("subject_token", input);
	secret->TrySetValue("refresh_token", input);
	secret->TrySetValue("token_endpoint", input);
	secret->TrySetValue("issuer", input);
	secret->TrySetValue("client_id", input);
	secret->TrySetValue("resource", input);
	secret->redact_keys = {"subject_token", "refresh_token"};
	if (HasNonEmptyValue(*secret, "refresh_token")) {
		if (!HasNonEmptyValue(*secret, "token_endpoint")) {
			throw InvalidInputException("n6k_refresh secret: refresh_token requires token_endpoint");
		}
		if (!HasNonEmptyValue(*secret, "client_id")) {
			throw InvalidInputException("n6k_refresh secret: refresh_token requires client_id");
		}
	}
	return std::move(secret);
}
#endif

void RegisterN6kSecret(ExtensionLoader &loader) {
	SecretType secret_type;
	secret_type.name = "n6k";
	secret_type.deserializer = KeyValueSecret::Deserialize<N6kSecret>;
	secret_type.default_provider = "config";
	loader.RegisterSecretType(secret_type);

	CreateSecretFunction config_fn;
	config_fn.secret_type = "n6k";
	config_fn.provider = "config";
	config_fn.function = CreateN6kSecretFromConfig;
	config_fn.named_parameters["token"] = LogicalType::VARCHAR;
	loader.RegisterFunction(config_fn);

#ifndef WASM_LOADABLE_EXTENSIONS
	SecretType refresh_type;
	refresh_type.name = "n6k_refresh";
	refresh_type.deserializer = KeyValueSecret::Deserialize<N6kSecret>;
	refresh_type.default_provider = "config";
	loader.RegisterSecretType(refresh_type);

	CreateSecretFunction refresh_fn;
	refresh_fn.secret_type = "n6k_refresh";
	refresh_fn.provider = "config";
	refresh_fn.function = CreateN6kRefreshSecretFromConfig;
	refresh_fn.named_parameters["subject_token"] = LogicalType::VARCHAR;
	refresh_fn.named_parameters["refresh_token"] = LogicalType::VARCHAR;
	refresh_fn.named_parameters["token_endpoint"] = LogicalType::VARCHAR;
	refresh_fn.named_parameters["issuer"] = LogicalType::VARCHAR;
	refresh_fn.named_parameters["client_id"] = LogicalType::VARCHAR;
	refresh_fn.named_parameters["resource"] = LogicalType::VARCHAR;
	loader.RegisterFunction(refresh_fn);
#endif
}

} // namespace duckdb
