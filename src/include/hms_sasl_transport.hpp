//===----------------------------------------------------------------------===//
//                         DuckDB
//
// hms_sasl_transport.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "hms_kerberos.hpp"

#include <thrift/transport/TTransport.h>

namespace duckdb {

//! The client side of Thrift's SASL transport with the GSSAPI (Kerberos) mechanism, as a metastore with
//! hive.metastore.sasl.enabled expects it. Once authenticated, every message travels in a length-prefixed frame,
//! protected by GSSAPI when the metastore asks for integrity or privacy (hadoop.rpc.protection).
class HMSSaslClientTransport : public apache::thrift::transport::TTransport {
public:
	HMSSaslClientTransport(std::shared_ptr<apache::thrift::transport::TTransport> transport, string host,
	                       shared_ptr<HMSKerberosCredentials> kerberos);
	~HMSSaslClientTransport() override;

	bool isOpen() const override;
	bool peek() override;
	void open() override;
	void close() override;
	uint32_t read_virt(uint8_t *buf, uint32_t len) override;
	void write_virt(const uint8_t *buf, uint32_t len) override;
	void flush() override;

	//! The security layer the metastore and the client agreed on: 1 none, 2 integrity, 4 privacy
	uint8_t SecurityLayer() const {
		return layer;
	}

private:
	void Negotiate();
	void SendMessage(uint8_t status, const string &payload);
	string ReceiveMessage(uint8_t &status);
	void ReadFrame();
	string Wrap(const string &plain);
	void ReleaseContext();

	std::shared_ptr<apache::thrift::transport::TTransport> transport;
	string host;
	shared_ptr<HMSKerberosCredentials> kerberos;
	hms::gss::gss_ctx_id_t context = nullptr;
	bool authenticated = false;
	uint8_t layer = 0;
	//! The largest plain chunk that still wraps into a message the metastore accepts (0: no limit)
	uint32_t max_plain_chunk = 0;
	string read_buffer;
	idx_t read_offset = 0;
	string write_buffer;
};

} // namespace duckdb
