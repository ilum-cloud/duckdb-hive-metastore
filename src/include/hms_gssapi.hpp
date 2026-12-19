//===----------------------------------------------------------------------===//
//                         DuckDB
//
// hms_gssapi.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

#include <cstdint>

namespace duckdb {
namespace hms {

//! The parts of the GSSAPI C bindings (RFC 2744) a Kerberos client needs. They are declared here instead of included
//! from <gssapi/gssapi.h>: the extension builds without Kerberos headers and loads the system library (MIT krb5 or
//! Heimdal on Linux, GSS.framework on macOS) only when a Kerberos-secured metastore is attached. The system library
//! also reads the system's Kerberos configuration and ticket caches (KCM included), which a bundled copy would not.
namespace gss {

using OM_uint32 = uint32_t;
using gss_qop_t = OM_uint32;
using gss_cred_usage_t = int;

// Apple's GSS.framework packs these structs to 2 bytes
#if defined(__APPLE__)
#pragma pack(push, 2)
#endif
struct gss_buffer_desc {
	size_t length;
	void *value;
};
struct gss_OID_desc {
	OM_uint32 length;
	void *elements;
};
struct gss_OID_set_desc {
	size_t count;
	gss_OID_desc *elements;
};
struct gss_key_value_element_desc {
	const char *key;
	const char *value;
};
struct gss_key_value_set_desc {
	OM_uint32 count;
	gss_key_value_element_desc *elements;
};
#if defined(__APPLE__)
#pragma pack(pop)
#endif

using gss_buffer_t = gss_buffer_desc *;
using gss_OID = gss_OID_desc *;
using gss_OID_set = gss_OID_set_desc *;
using gss_name_t = void *;
using gss_ctx_id_t = void *;
using gss_cred_id_t = void *;
using gss_channel_bindings_t = void *;

constexpr OM_uint32 GSS_S_COMPLETE = 0;
constexpr OM_uint32 GSS_S_CONTINUE_NEEDED = 1;
inline bool GSS_ERROR(OM_uint32 major) {
	return (major & 0xffff0000u) != 0;
}

constexpr OM_uint32 GSS_C_MUTUAL_FLAG = 2;
constexpr OM_uint32 GSS_C_SEQUENCE_FLAG = 8;
constexpr OM_uint32 GSS_C_CONF_FLAG = 16;
constexpr OM_uint32 GSS_C_INTEG_FLAG = 32;
constexpr OM_uint32 GSS_C_INDEFINITE = 0xffffffffu;
constexpr gss_cred_usage_t GSS_C_INITIATE = 1;
constexpr gss_qop_t GSS_C_QOP_DEFAULT = 0;
constexpr int GSS_C_GSS_CODE = 1;
constexpr int GSS_C_MECH_CODE = 2;

} // namespace gss

//! The system GSSAPI library, loaded on first use
class GSSAPI {
public:
	//! Loads the library, or throws an IOException that says which library is needed
	static GSSAPI &Get();

	using import_name_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_buffer_t, gss::gss_OID, gss::gss_name_t *);
	using release_name_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_name_t *);
	using init_sec_context_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_cred_id_t, gss::gss_ctx_id_t *,
	                                              gss::gss_name_t, gss::gss_OID, gss::OM_uint32, gss::OM_uint32,
	                                              gss::gss_channel_bindings_t, gss::gss_buffer_t, gss::gss_OID *,
	                                              gss::gss_buffer_t, gss::OM_uint32 *, gss::OM_uint32 *);
	using delete_sec_context_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_ctx_id_t *, gss::gss_buffer_t);
	using wrap_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_ctx_id_t, int, gss::gss_qop_t, gss::gss_buffer_t,
	                                  int *, gss::gss_buffer_t);
	using unwrap_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_ctx_id_t, gss::gss_buffer_t, gss::gss_buffer_t,
	                                    int *, gss::gss_qop_t *);
	using wrap_size_limit_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_ctx_id_t, int, gss::gss_qop_t,
	                                             gss::OM_uint32, gss::OM_uint32 *);
	using release_buffer_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_buffer_t);
	using display_status_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::OM_uint32, int, gss::gss_OID, gss::OM_uint32 *,
	                                            gss::gss_buffer_t);
	using acquire_cred_from_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_name_t, gss::OM_uint32, gss::gss_OID_set,
	                                               gss::gss_cred_usage_t, const gss::gss_key_value_set_desc *,
	                                               gss::gss_cred_id_t *, gss::gss_OID_set *, gss::OM_uint32 *);
	using release_cred_t = gss::OM_uint32 (*)(gss::OM_uint32 *, gss::gss_cred_id_t *);

	import_name_t import_name = nullptr;
	release_name_t release_name = nullptr;
	init_sec_context_t init_sec_context = nullptr;
	delete_sec_context_t delete_sec_context = nullptr;
	wrap_t wrap = nullptr;
	unwrap_t unwrap = nullptr;
	wrap_size_limit_t wrap_size_limit = nullptr;
	release_buffer_t release_buffer = nullptr;
	display_status_t display_status = nullptr;
	release_cred_t release_cred = nullptr;
	//! MIT krb5 only (1.11+): acquiring credentials from a keytab or a given ticket cache
	acquire_cred_from_t acquire_cred_from = nullptr;

	//! The library that was loaded
	string library;

	//! Throws an IOException with the GSSAPI messages for major/minor, prefixed with `what`
	void ThrowIfError(gss::OM_uint32 major, gss::OM_uint32 minor, const string &what) const;

private:
	GSSAPI() = default;
	void Load();
};

//! Object identifiers used with GSSAPI
gss::gss_OID GSSHostBasedServiceName();
gss::gss_OID GSSKrb5PrincipalName();
gss::gss_OID GSSKrb5Mechanism();

} // namespace hms
} // namespace duckdb
