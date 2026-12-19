#include "hms_kerberos.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include <fstream>

namespace duckdb {

using namespace hms::gss; // NOLINT

static constexpr const char *SECRET_TYPE = "hms_kerberos";
static constexpr const char *PRINCIPAL = "principal";
static constexpr const char *KEYTAB = "keytab";
static constexpr const char *CCACHE = "ccache";
static constexpr const char *SERVICE_PRINCIPAL = "service_principal";

HMSKerberosCredentials::HMSKerberosCredentials(HMSKerberosConfig config_p) : config(std::move(config_p)) {
}

HMSKerberosCredentials::~HMSKerberosCredentials() {
	if (credential) {
		OM_uint32 minor = 0;
		hms::GSSAPI::Get().release_cred(&minor, &credential);
	}
}

gss_cred_id_t HMSKerberosCredentials::Credential() {
	std::lock_guard<std::mutex> guard(lock);
	if (acquired) {
		return credential;
	}
	auto &api = hms::GSSAPI::Get();
	if (config.keytab.empty() && config.ccache.empty()) {
		// The default ticket cache, as kinit left it
		acquired = true;
		return credential;
	}
	if (!api.acquire_cred_from) {
		throw IOException("KEYTAB and CCACHE in an hms_kerberos secret need MIT krb5's GSSAPI library, and %s is not "
		                  "one. Run kinit and leave them out to use the default ticket cache.",
		                  api.library);
	}
	vector<gss_key_value_element_desc> store;
	if (!config.keytab.empty()) {
		// GSSAPI only reports a missing keytab as missing credentials
		if (!std::ifstream(config.keytab, std::ios::binary).good()) {
			throw IOException("The keytab '%s' does not exist or cannot be read", config.keytab);
		}
		// Tickets go to a ticket cache of this catalog's own, in memory, so the user's default cache is left alone
		memory_ccache = "MEMORY:duckdb_hms_" + UUID::ToString(UUID::GenerateRandomUUID());
		store.push_back({"client_keytab", config.keytab.c_str()});
		store.push_back({"ccache", memory_ccache.c_str()});
	} else {
		store.push_back({"ccache", config.ccache.c_str()});
	}
	gss_key_value_set_desc store_set {static_cast<OM_uint32>(store.size()), store.data()};

	OM_uint32 minor = 0;
	gss_name_t name = nullptr;
	if (!config.principal.empty()) {
		gss_buffer_desc principal {config.principal.size(), const_cast<char *>(config.principal.data())};
		auto major = api.import_name(&minor, &principal, hms::GSSKrb5PrincipalName(), &name);
		api.ThrowIfError(major, minor, StringUtil::Format("Invalid Kerberos principal '%s'", config.principal));
	}
	gss_OID_set_desc mechanisms {1, hms::GSSKrb5Mechanism()};
	auto major = api.acquire_cred_from(&minor, name, GSS_C_INDEFINITE, &mechanisms, GSS_C_INITIATE, &store_set,
	                                   &credential, nullptr, nullptr);
	if (name) {
		OM_uint32 ignored = 0;
		api.release_name(&ignored, &name);
	}
	string what;
	if (config.keytab.empty()) {
		what = StringUtil::Format("Could not use the Kerberos ticket cache '%s'", config.ccache);
	} else if (config.principal.empty()) {
		what = StringUtil::Format("Could not get Kerberos credentials from the keytab '%s'", config.keytab);
	} else {
		what = StringUtil::Format("Could not get Kerberos credentials for '%s' from the keytab '%s' (does it hold a "
		                          "key for that principal?)",
		                          config.principal, config.keytab);
	}
	api.ThrowIfError(major, minor, what);
	acquired = true;
	return credential;
}

string HMSKerberosCredentials::ServicePrincipal(const string &host) const {
	auto principal = config.service_principal;
	// Hadoop's placeholder for the metastore's own host name
	auto position = principal.find("_HOST");
	if (position != string::npos) {
		principal.replace(position, 5, StringUtil::Lower(host));
	}
	return principal;
}

static unique_ptr<BaseSecret> CreateHMSKerberosSecret(ClientContext &, CreateSecretInput &input) {
	auto secret = make_uniq<KeyValueSecret>(input.scope, input.type, input.provider, input.name);
	for (auto &option : input.options) {
		auto key = StringUtil::Lower(option.first);
		if (key != PRINCIPAL && key != KEYTAB && key != CCACHE && key != SERVICE_PRINCIPAL) {
			throw InvalidInputException("Unknown option for an hms_kerberos secret: %s", option.first);
		}
		secret->secret_map[Identifier(key)] = option.second;
	}
	// Where the credentials are kept is nobody else's business
	secret->redact_keys = {Identifier(KEYTAB), Identifier(CCACHE)};
	return std::move(secret);
}

void RegisterHMSKerberosSecret(ExtensionLoader &loader) {
	SecretType secret_type;
	secret_type.name = Identifier(SECRET_TYPE);
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	loader.RegisterSecretType(std::move(secret_type));

	CreateSecretFunction function;
	function.secret_type = SECRET_TYPE;
	function.provider = Identifier("config");
	function.function = CreateHMSKerberosSecret;
	for (auto key : {PRINCIPAL, KEYTAB, CCACHE, SERVICE_PRINCIPAL}) {
		function.named_parameters[Identifier(key)] = LogicalType::VARCHAR;
	}
	loader.RegisterFunction(std::move(function));
}

static string SecretValue(const KeyValueSecret &secret, const char *key) {
	Value value;
	if (!secret.TryGetValue(Identifier(key), value) || value.IsNull()) {
		return string();
	}
	return value.ToString();
}

shared_ptr<HMSKerberosCredentials> GetHMSKerberosCredentials(ClientContext &context, const string &endpoint,
                                                             const string &secret_name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	unique_ptr<SecretEntry> entry;
	if (!secret_name.empty()) {
		entry = secret_manager.GetSecretByName(transaction, secret_name);
		if (!entry || !entry->secret) {
			throw InvalidInputException("Secret '%s' does not exist", secret_name);
		}
		if (!StringUtil::CIEquals(entry->secret->GetType().GetIdentifierName(), SECRET_TYPE)) {
			throw InvalidInputException("Secret '%s' is of type %s, an hms_kerberos secret is needed", secret_name,
			                            entry->secret->GetType().GetIdentifierName());
		}
	} else {
		auto match = secret_manager.LookupSecret(transaction, endpoint, SECRET_TYPE);
		if (!match.HasMatch()) {
			return nullptr;
		}
		entry = make_uniq<SecretEntry>(*match.secret_entry);
	}
	auto &secret = dynamic_cast<const KeyValueSecret &>(*entry->secret);
	HMSKerberosConfig config;
	config.principal = SecretValue(secret, PRINCIPAL);
	config.keytab = SecretValue(secret, KEYTAB);
	config.ccache = SecretValue(secret, CCACHE);
	auto service_principal = SecretValue(secret, SERVICE_PRINCIPAL);
	if (!service_principal.empty()) {
		config.service_principal = service_principal;
	}
	if (!config.keytab.empty() && !config.ccache.empty()) {
		throw InvalidInputException("An hms_kerberos secret takes a KEYTAB or a CCACHE, not both");
	}
	return make_shared_ptr<HMSKerberosCredentials>(std::move(config));
}

} // namespace duckdb
