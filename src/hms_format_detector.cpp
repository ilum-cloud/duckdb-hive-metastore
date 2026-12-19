#include "hms_format_detector.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {
namespace hms {

TableFormat FormatDetector::CheckFormatFromParameters(const HMSAPITable &table_data) {
	auto provider = table_data.parameters.find(spark_param::PROVIDER);
	if (provider != table_data.parameters.end()) {
		if (StringUtil::CIEquals(provider->second, format::DELTA)) {
			return TableFormat::DELTA;
		}
		if (StringUtil::CIEquals(provider->second, format::HUDI)) {
			return TableFormat::HUDI;
		}
	}

	auto table_type_it = table_data.parameters.find(table_type::TABLE_TYPE);
	if (table_type_it != table_data.parameters.end()) {
		if (StringUtil::CIEquals(table_type_it->second, table_type::ICEBERG)) {
			return TableFormat::ICEBERG;
		}
		if (StringUtil::CIEquals(table_type_it->second, table_type::DELTA)) {
			return TableFormat::DELTA;
		}
	}
	return TableFormat::UNKNOWN;
}

TableFormat FormatDetector::CheckFormatFromStorageDescriptor(const HMSAPITable &table_data) {
	// Check input format and serialization lib for format indicators
	if (StringUtil::Contains(table_data.input_format, storage_format::ICEBERG_INPUT_FORMAT)) {
		return TableFormat::ICEBERG;
	}
	if (StringUtil::Contains(table_data.input_format, "DELTA") ||
	    StringUtil::Contains(table_data.serialization_lib, storage_format::DELTA_SERDE)) {
		return TableFormat::DELTA;
	}
	if (table_data.input_format == storage_format::HUDI_PARQUET_INPUT ||
	    table_data.input_format == storage_format::HUDI_REALTIME_INPUT) {
		return TableFormat::HUDI;
	}
	if (StringUtil::Contains(table_data.input_format, storage_format::PARQUET_INPUT) ||
	    StringUtil::Contains(table_data.serialization_lib, storage_format::PARQUET_SERDE)) {
		return TableFormat::PARQUET;
	}
	if (StringUtil::Contains(table_data.input_format, storage_format::AVRO_INPUT) ||
	    StringUtil::Contains(table_data.serialization_lib, storage_format::AVRO_SERDE)) {
		return TableFormat::AVRO;
	}
	if (StringUtil::Contains(table_data.input_format, storage_format::TEXT_INPUT) ||
	    StringUtil::Contains(table_data.serialization_lib, storage_format::LAZY_SIMPLE_SERDE)) {
		return TableFormat::CSV;
	}

	return TableFormat::UNKNOWN;
}

FormatDetectionResult FormatDetector::Detect(const HMSAPITable &table_data) {
	auto format = CheckFormatFromParameters(table_data);
	if (format == TableFormat::UNKNOWN) {
		format = CheckFormatFromStorageDescriptor(table_data);
	}

	bool is_partitioned = !table_data.partition_keys.empty();
	return FormatDetectionResult(format, is_partitioned);
}

const char *FormatDetector::GetScanFunctionName(TableFormat format) {
	switch (format) {
	case TableFormat::DELTA:
		return scan_function::DELTA_SCAN;
	case TableFormat::ICEBERG:
		return scan_function::ICEBERG_SCAN;
	case TableFormat::HUDI:
		return scan_function::READ_HUDI;
	case TableFormat::PARQUET:
		return scan_function::PARQUET_SCAN;
	case TableFormat::AVRO:
		return scan_function::READ_AVRO;
	case TableFormat::CSV:
		return scan_function::READ_CSV;
	default:
		return nullptr;
	}
}

bool FormatDetector::RequiresExtension(TableFormat format) {
	return format == TableFormat::DELTA || format == TableFormat::ICEBERG;
}

const char *FormatDetector::GetExtensionName(TableFormat format) {
	switch (format) {
	case TableFormat::DELTA:
		return format::DELTA;
	case TableFormat::ICEBERG:
		return format::ICEBERG;
	case TableFormat::HUDI:
		return format::HUDI;
	default:
		return nullptr;
	}
}

} // namespace hms
} // namespace duckdb
