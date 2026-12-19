#include "hms_sasl_transport.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"

#include <thrift/transport/TTransportException.h>

namespace duckdb {

using namespace hms::gss; // NOLINT
using apache::thrift::transport::TTransportException;

namespace {

// Status bytes of Thrift's SASL negotiation messages
constexpr uint8_t SASL_START = 1;
constexpr uint8_t SASL_OK = 2;
constexpr uint8_t SASL_BAD = 3;
constexpr uint8_t SASL_ERROR = 4;
constexpr uint8_t SASL_COMPLETE = 5;

// RFC 4752 security layers
constexpr uint8_t LAYER_NONE = 1;
constexpr uint8_t LAYER_INTEGRITY = 2;
constexpr uint8_t LAYER_PRIVACY = 4;

//! The largest message this client accepts, announced to the metastore during negotiation
constexpr uint32_t CLIENT_MAX_MESSAGE = 0xFFFFFF;
//! Sanity limit for one frame or negotiation message
constexpr uint32_t MAX_FRAME = 512u * 1024u * 1024u;

void EncodeLength(uint32_t length, string &out) {
	out.push_back(static_cast<char>((length >> 24) & 0xFF));
	out.push_back(static_cast<char>((length >> 16) & 0xFF));
	out.push_back(static_cast<char>((length >> 8) & 0xFF));
	out.push_back(static_cast<char>(length & 0xFF));
}

uint32_t DecodeLength(const uint8_t *bytes) {
	return (uint32_t(bytes[0]) << 24) | (uint32_t(bytes[1]) << 16) | (uint32_t(bytes[2]) << 8) | uint32_t(bytes[3]);
}

string GSSError(const hms::GSSAPI &api, OM_uint32 major, OM_uint32 minor, const string &what) {
	try {
		api.ThrowIfError(major, minor, what);
	} catch (std::exception &ex) {
		return ErrorData(ex).RawMessage();
	}
	return what;
}

//! Releases a GSSAPI buffer when it goes out of scope
struct OwnedBuffer {
	explicit OwnedBuffer(const hms::GSSAPI &api_p) : api(api_p) {
	}
	~OwnedBuffer() {
		if (buffer.value) {
			OM_uint32 minor = 0;
			api.release_buffer(&minor, &buffer);
		}
	}
	string Contents() const {
		return buffer.length ? string(static_cast<const char *>(buffer.value), buffer.length) : string();
	}
	const hms::GSSAPI &api;
	gss_buffer_desc buffer {0, nullptr};
};

} // namespace

HMSSaslClientTransport::HMSSaslClientTransport(std::shared_ptr<apache::thrift::transport::TTransport> transport_p,
                                               string host_p, shared_ptr<HMSKerberosCredentials> kerberos_p)
    : transport(std::move(transport_p)), host(std::move(host_p)), kerberos(std::move(kerberos_p)) {
}

HMSSaslClientTransport::~HMSSaslClientTransport() {
	ReleaseContext();
}

void HMSSaslClientTransport::ReleaseContext() {
	if (context) {
		OM_uint32 minor = 0;
		hms::GSSAPI::Get().delete_sec_context(&minor, &context, nullptr);
		context = nullptr;
	}
}

bool HMSSaslClientTransport::isOpen() const {
	return authenticated && transport->isOpen();
}

bool HMSSaslClientTransport::peek() {
	return read_offset < read_buffer.size() || transport->peek();
}

void HMSSaslClientTransport::open() {
	if (!transport->isOpen()) {
		transport->open();
	}
	try {
		Negotiate();
	} catch (...) {
		ReleaseContext();
		transport->close();
		throw;
	}
}

void HMSSaslClientTransport::close() {
	authenticated = false;
	ReleaseContext();
	read_buffer.clear();
	read_offset = 0;
	write_buffer.clear();
	transport->close();
}

void HMSSaslClientTransport::SendMessage(uint8_t status, const string &payload) {
	string message;
	message.reserve(5 + payload.size());
	message.push_back(static_cast<char>(status));
	EncodeLength(static_cast<uint32_t>(payload.size()), message);
	message += payload;
	transport->write(reinterpret_cast<const uint8_t *>(message.data()), static_cast<uint32_t>(message.size()));
	transport->flush();
}

string HMSSaslClientTransport::ReceiveMessage(uint8_t &status) {
	uint8_t header[5];
	transport->readAll(header, 5);
	status = header[0];
	auto length = DecodeLength(header + 1);
	if (length > MAX_FRAME) {
		throw TTransportException(StringUtil::Format("The Hive Metastore sent a %u byte SASL message", length));
	}
	string payload(length, '\0');
	if (length) {
		transport->readAll(reinterpret_cast<uint8_t *>(&payload[0]), length);
	}
	if (status == SASL_BAD || status == SASL_ERROR) {
		throw TTransportException(StringUtil::Format("The Hive Metastore at %s refused the Kerberos authentication: %s",
		                                             host, payload.empty() ? "no reason given" : payload));
	}
	if (status != SASL_OK && status != SASL_COMPLETE) {
		throw TTransportException(StringUtil::Format("Unexpected SASL status %d from the Hive Metastore", status));
	}
	return payload;
}

void HMSSaslClientTransport::Negotiate() {
	auto &api = hms::GSSAPI::Get();
	auto credential = kerberos->Credential();

	// The metastore's principal: a full Kerberos principal, or service@host for a bare service name
	auto service = kerberos->ServicePrincipal(host);
	bool host_based = service.find('/') == string::npos && service.find('@') == string::npos;
	if (host_based) {
		service += "@" + StringUtil::Lower(host);
	}
	OM_uint32 minor = 0;
	gss_name_t target = nullptr;
	gss_buffer_desc service_name {service.size(), const_cast<char *>(service.data())};
	auto major = api.import_name(&minor, &service_name,
	                             host_based ? hms::GSSHostBasedServiceName() : hms::GSSKrb5PrincipalName(), &target);
	if (GSS_ERROR(major)) {
		throw TTransportException(GSSError(api, major, minor, "Invalid Hive Metastore principal '" + service + "'"));
	}
	struct NameGuard {
		const hms::GSSAPI &api;
		gss_name_t &name;
		~NameGuard() {
			OM_uint32 ignored = 0;
			api.release_name(&ignored, &name);
		}
	} name_guard {api, target};

	auto failure =
	    StringUtil::Format("Kerberos authentication to the Hive Metastore at %s as %s failed", host, service);
	SendMessage(SASL_START, "GSSAPI");
	// Mutual authentication: the metastore proves it is the principal asked for
	const OM_uint32 requested = GSS_C_MUTUAL_FLAG | GSS_C_SEQUENCE_FLAG | GSS_C_INTEG_FLAG | GSS_C_CONF_FLAG;
	OM_uint32 granted = 0;
	string challenge;
	bool have_challenge = false;
	while (true) {
		gss_buffer_desc input {challenge.size(), const_cast<char *>(challenge.data())};
		OwnedBuffer output(api);
		major =
		    api.init_sec_context(&minor, credential, &context, target, hms::GSSKrb5Mechanism(), requested, 0, nullptr,
		                         have_challenge ? &input : nullptr, nullptr, &output.buffer, &granted, nullptr);
		if (GSS_ERROR(major)) {
			throw TTransportException(GSSError(api, major, minor, failure));
		}
		SendMessage(SASL_OK, output.Contents());
		uint8_t status;
		challenge = ReceiveMessage(status);
		have_challenge = true;
		if (major == GSS_S_COMPLETE) {
			// The context is established: the next message is the metastore's security layer offer
			break;
		}
	}

	// RFC 4752: the offer is the layers the metastore supports and the largest message it accepts
	gss_buffer_desc wrapped_offer {challenge.size(), const_cast<char *>(challenge.data())};
	OwnedBuffer offer(api);
	int confidential = 0;
	major = api.unwrap(&minor, context, &wrapped_offer, &offer.buffer, &confidential, nullptr);
	if (GSS_ERROR(major)) {
		throw TTransportException(GSSError(api, major, minor, failure + " (reading the security layer offer)"));
	}
	auto offered = offer.Contents();
	if (offered.size() != 4) {
		throw TTransportException(failure + ": malformed security layer offer");
	}
	auto layers = static_cast<uint8_t>(offered[0]);
	uint32_t server_max =
	    (uint32_t(uint8_t(offered[1])) << 16) | (uint32_t(uint8_t(offered[2])) << 8) | uint32_t(uint8_t(offered[3]));
	// The strongest protection the metastore offers and the context can give
	if ((layers & LAYER_PRIVACY) && (granted & GSS_C_CONF_FLAG)) {
		layer = LAYER_PRIVACY;
	} else if ((layers & LAYER_INTEGRITY) && (granted & GSS_C_INTEG_FLAG)) {
		layer = LAYER_INTEGRITY;
	} else if (layers & LAYER_NONE) {
		layer = LAYER_NONE;
	} else {
		throw TTransportException(StringUtil::Format("%s: no usable security layer offered (0x%02x)", failure, layers));
	}
	string selection;
	selection.push_back(static_cast<char>(layer));
	selection.push_back(static_cast<char>((CLIENT_MAX_MESSAGE >> 16) & 0xFF));
	selection.push_back(static_cast<char>((CLIENT_MAX_MESSAGE >> 8) & 0xFF));
	selection.push_back(static_cast<char>(CLIENT_MAX_MESSAGE & 0xFF));
	gss_buffer_desc plain_selection {selection.size(), const_cast<char *>(selection.data())};
	OwnedBuffer wrapped_selection(api);
	major = api.wrap(&minor, context, 0, GSS_C_QOP_DEFAULT, &plain_selection, nullptr, &wrapped_selection.buffer);
	if (GSS_ERROR(major)) {
		throw TTransportException(GSSError(api, major, minor, failure + " (selecting the security layer)"));
	}
	SendMessage(SASL_COMPLETE, wrapped_selection.Contents());
	uint8_t status;
	ReceiveMessage(status);
	if (status != SASL_COMPLETE) {
		throw TTransportException(failure + ": the metastore did not complete the negotiation");
	}

	max_plain_chunk = 0;
	if (layer != LAYER_NONE && server_max > 0) {
		OM_uint32 limit = 0;
		major = api.wrap_size_limit(&minor, context, layer == LAYER_PRIVACY, GSS_C_QOP_DEFAULT, server_max, &limit);
		if (GSS_ERROR(major) || limit == 0) {
			throw TTransportException(GSSError(api, major, minor, failure + " (sizing protected messages)"));
		}
		max_plain_chunk = limit;
	}
	authenticated = true;
}

string HMSSaslClientTransport::Wrap(const string &plain) {
	auto &api = hms::GSSAPI::Get();
	gss_buffer_desc input {plain.size(), const_cast<char *>(plain.data())};
	OwnedBuffer output(api);
	OM_uint32 minor = 0;
	int confidential = 0;
	auto major =
	    api.wrap(&minor, context, layer == LAYER_PRIVACY, GSS_C_QOP_DEFAULT, &input, &confidential, &output.buffer);
	if (GSS_ERROR(major)) {
		throw TTransportException(GSSError(api, major, minor, "Protecting a message to the Hive Metastore failed"));
	}
	if (layer == LAYER_PRIVACY && !confidential) {
		throw TTransportException("The Kerberos context could not encrypt a message to the Hive Metastore");
	}
	return output.Contents();
}

void HMSSaslClientTransport::ReadFrame() {
	uint8_t header[4];
	transport->readAll(header, 4);
	auto length = DecodeLength(header);
	if (length > MAX_FRAME) {
		throw TTransportException(StringUtil::Format("The Hive Metastore sent a %u byte frame", length));
	}
	string frame(length, '\0');
	if (length) {
		transport->readAll(reinterpret_cast<uint8_t *>(&frame[0]), length);
	}
	if (layer == LAYER_NONE) {
		read_buffer = std::move(frame);
	} else {
		auto &api = hms::GSSAPI::Get();
		gss_buffer_desc input {frame.size(), const_cast<char *>(frame.data())};
		OwnedBuffer output(api);
		OM_uint32 minor = 0;
		int confidential = 0;
		auto major = api.unwrap(&minor, context, &input, &output.buffer, &confidential, nullptr);
		if (GSS_ERROR(major)) {
			throw TTransportException(
			    GSSError(api, major, minor, "Reading a protected message from the Hive Metastore failed"));
		}
		if (layer == LAYER_PRIVACY && !confidential) {
			throw TTransportException("The Hive Metastore sent an unencrypted message on an encrypted connection");
		}
		read_buffer = output.Contents();
	}
	read_offset = 0;
}

uint32_t HMSSaslClientTransport::read_virt(uint8_t *buf, uint32_t len) {
	if (!authenticated) {
		throw TTransportException(TTransportException::NOT_OPEN, "The Hive Metastore connection is not authenticated");
	}
	while (read_offset >= read_buffer.size()) {
		// An empty frame carries no data: read on
		ReadFrame();
	}
	auto count = MinValue<idx_t>(len, read_buffer.size() - read_offset);
	memcpy(buf, read_buffer.data() + read_offset, count);
	read_offset += count;
	return static_cast<uint32_t>(count);
}

void HMSSaslClientTransport::write_virt(const uint8_t *buf, uint32_t len) {
	if (!authenticated) {
		throw TTransportException(TTransportException::NOT_OPEN, "The Hive Metastore connection is not authenticated");
	}
	write_buffer.append(reinterpret_cast<const char *>(buf), len);
}

void HMSSaslClientTransport::flush() {
	if (!authenticated) {
		throw TTransportException(TTransportException::NOT_OPEN, "The Hive Metastore connection is not authenticated");
	}
	if (write_buffer.empty()) {
		return;
	}
	string frames;
	if (layer == LAYER_NONE) {
		EncodeLength(static_cast<uint32_t>(write_buffer.size()), frames);
		frames += write_buffer;
	} else {
		// One protected frame per chunk the metastore accepts
		idx_t chunk = max_plain_chunk ? max_plain_chunk : write_buffer.size();
		for (idx_t offset = 0; offset < write_buffer.size(); offset += chunk) {
			auto wrapped = Wrap(write_buffer.substr(offset, chunk));
			EncodeLength(static_cast<uint32_t>(wrapped.size()), frames);
			frames += wrapped;
		}
	}
	write_buffer.clear();
	transport->write(reinterpret_cast<const uint8_t *>(frames.data()), static_cast<uint32_t>(frames.size()));
	transport->flush();
}

} // namespace duckdb
