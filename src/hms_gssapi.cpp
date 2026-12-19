#include "hms_gssapi.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"

#ifndef _WIN32
#include <dlfcn.h>
#endif

#include <mutex>

namespace duckdb {
namespace hms {

static const char *const GSSAPI_LIBRARIES[] = {
#if defined(__APPLE__)
    "/System/Library/Frameworks/GSS.framework/GSS",
#endif
    "libgssapi_krb5.so.2", // MIT krb5
    "libgssapi_krb5.so",
    "libgssapi.so.3", // Heimdal
};

GSSAPI &GSSAPI::Get() {
	static GSSAPI instance;
	static std::once_flag loaded;
	static string load_error;
	std::call_once(loaded, [&]() {
		try {
			instance.Load();
		} catch (std::exception &ex) {
			load_error = ErrorData(ex).RawMessage();
		}
	});
	if (!load_error.empty()) {
		throw IOException(load_error);
	}
	return instance;
}

#ifdef _WIN32
void GSSAPI::Load() {
	throw IOException("Kerberos authentication to Hive Metastore is not supported on Windows");
}
#else
template <class T>
static void Bind(void *handle, const char *symbol, T &target, bool required, const string &library) {
	target = reinterpret_cast<T>(dlsym(handle, symbol));
	if (!target && required) {
		throw IOException("The GSSAPI library %s has no %s", library, symbol);
	}
}

void GSSAPI::Load() {
	void *handle = nullptr;
	for (auto name : GSSAPI_LIBRARIES) {
		handle = dlopen(name, RTLD_NOW | RTLD_LOCAL);
		if (handle) {
			library = name;
			break;
		}
	}
	if (!handle) {
		throw IOException(
		    "Kerberos authentication to Hive Metastore needs the system GSSAPI library (libgssapi_krb5.so.2 "
		    "from MIT krb5, or libgssapi.so.3 from Heimdal), which could not be loaded. Install the "
		    "Kerberos client libraries, e.g. libgssapi-krb5-2 (Debian, Ubuntu) or krb5-libs (RHEL).");
	}
	Bind(handle, "gss_import_name", import_name, true, library);
	Bind(handle, "gss_release_name", release_name, true, library);
	Bind(handle, "gss_init_sec_context", init_sec_context, true, library);
	Bind(handle, "gss_delete_sec_context", delete_sec_context, true, library);
	Bind(handle, "gss_wrap", wrap, true, library);
	Bind(handle, "gss_unwrap", unwrap, true, library);
	Bind(handle, "gss_wrap_size_limit", wrap_size_limit, true, library);
	Bind(handle, "gss_release_buffer", release_buffer, true, library);
	Bind(handle, "gss_display_status", display_status, true, library);
	Bind(handle, "gss_release_cred", release_cred, true, library);
	Bind(handle, "gss_acquire_cred_from", acquire_cred_from, false, library);
	// The handle stays open for the life of the process: contexts and credentials may outlive any one catalog
}
#endif

static string StatusMessages(const GSSAPI &api, gss::OM_uint32 status, int type) {
	string result;
	gss::OM_uint32 context = 0;
	do {
		gss::OM_uint32 minor = 0;
		gss::gss_buffer_desc message {0, nullptr};
		auto major = api.display_status(&minor, status, type, nullptr, &context, &message);
		if (gss::GSS_ERROR(major)) {
			break;
		}
		if (message.length) {
			if (!result.empty()) {
				result += "; ";
			}
			result.append(static_cast<const char *>(message.value), message.length);
		}
		api.release_buffer(&minor, &message);
	} while (context != 0);
	return result;
}

void GSSAPI::ThrowIfError(gss::OM_uint32 major, gss::OM_uint32 minor, const string &what) const {
	if (!gss::GSS_ERROR(major)) {
		return;
	}
	auto message = StatusMessages(*this, major, gss::GSS_C_GSS_CODE);
	auto detail = minor ? StatusMessages(*this, minor, gss::GSS_C_MECH_CODE) : string();
	if (!detail.empty()) {
		message += " (" + detail + ")";
	}
	throw IOException("%s: %s", what, message);
}

// 1.2.840.113554.1.2.1.4
static unsigned char HOST_BASED_SERVICE_BYTES[] = {0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x04};
// 1.2.840.113554.1.2.2.1
static unsigned char KRB5_PRINCIPAL_NAME_BYTES[] = {0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02, 0x01};
// 1.2.840.113554.1.2.2
static unsigned char KRB5_MECHANISM_BYTES[] = {0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02};

gss::gss_OID GSSHostBasedServiceName() {
	static gss::gss_OID_desc oid {sizeof(HOST_BASED_SERVICE_BYTES), HOST_BASED_SERVICE_BYTES};
	return &oid;
}

gss::gss_OID GSSKrb5PrincipalName() {
	static gss::gss_OID_desc oid {sizeof(KRB5_PRINCIPAL_NAME_BYTES), KRB5_PRINCIPAL_NAME_BYTES};
	return &oid;
}

gss::gss_OID GSSKrb5Mechanism() {
	static gss::gss_OID_desc oid {sizeof(KRB5_MECHANISM_BYTES), KRB5_MECHANISM_BYTES};
	return &oid;
}

} // namespace hms
} // namespace duckdb
