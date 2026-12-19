//===----------------------------------------------------------------------===//
//                         DuckDB
//
// hms_kerberos.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "hms_gssapi.hpp"

#include <mutex>

namespace duckdb {

class ClientContext;
class ExtensionLoader;

//! How a catalog authenticates to a Kerberos-secured metastore, from an hms_kerberos secret
struct HMSKerberosConfig {
	//! The client principal. Empty: the principal of the keytab or the ticket cache
	string principal;
	//! A keytab the client gets its tickets from (MIT krb5). Empty: the tickets come from the ticket cache (kinit)
	string keytab;
	//! The ticket cache to read (MIT krb5). Empty: the default one (KRB5CCNAME)
	string ccache;
	//! The metastore's principal, hive.metastore.kerberos.principal. _HOST stands for the metastore's host; a bare
	//! service name ("hive") is resolved for the host through the Kerberos configuration.
	string service_principal = "hive/_HOST";
};

//! The Kerberos identity a catalog uses for all its connections to the metastore
class HMSKerberosCredentials {
public:
	explicit HMSKerberosCredentials(HMSKerberosConfig config);
	~HMSKerberosCredentials();

	const HMSKerberosConfig &Config() const {
		return config;
	}
	//! The GSSAPI credential to start a connection with: nullptr (GSS_C_NO_CREDENTIAL) for the default ticket cache.
	//! Acquired on first use; GSSAPI renews tickets from a keytab by itself.
	hms::gss::gss_cred_id_t Credential();
	//! The principal of the metastore on this host
	string ServicePrincipal(const string &host) const;

private:
	HMSKerberosConfig config;
	std::mutex lock;
	bool acquired = false;
	hms::gss::gss_cred_id_t credential = nullptr;
	//! The in-memory ticket cache of this catalog, when its tickets come from a keytab
	string memory_ccache;
};

//! Registers the hms_kerberos secret type
void RegisterHMSKerberosSecret(ExtensionLoader &loader);

//! The Kerberos identity for a metastore: the hms_kerberos secret named `secret_name`, or else the one whose scope
//! matches the endpoint best. nullptr when there is none: the metastore is reached without authentication.
shared_ptr<HMSKerberosCredentials> GetHMSKerberosCredentials(ClientContext &context, const string &endpoint,
                                                             const string &secret_name);

} // namespace duckdb
