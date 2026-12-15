#include "hms_path_utils.hpp"
#include "duckdb/common/string_util.hpp"

#include <cstring>

namespace duckdb {
namespace hms {

namespace {
struct SchemeRewrite {
	const char *from;
	const char *to;
};

// S3-API-compatible cloud schemes that DuckDB's httpfs does not recognize
// natively. Rewriting to s3:// lets users reach these stores with a standard
// TYPE S3 secret pointed at the appropriate endpoint.
//
// Azure (abfs/abfss/wasb/wasbs/azure/az) and GCS (gs) are deliberately omitted:
// DuckDB has dedicated handling for them via the azure extension and the
// TYPE GCS secret in httpfs. Rewriting those would break credential routing.
constexpr SchemeRewrite S3_COMPATIBLE_SCHEMES[] = {
    {url::S3A, url::S3},
    {url::OSS, url::S3},
    {url::COSN, url::S3},
    {url::COS, url::S3},
};

// HMS's bundled Hadoop classpath registers a FileSystem for s3a only.
// oss/cos/cosn need extra jars (hadoop-aliyun, hadoop-cos); the bare s3
// scheme is unregistered in modern Hadoop. Rewrite all of these to s3a
// so HMS accepts the LOCATION during CREATE_TABLE. Leave s3a unchanged.
constexpr SchemeRewrite HMS_COMPATIBLE_SCHEMES[] = {
    {url::OSS, url::S3A},
    {url::COSN, url::S3A},
    {url::COS, url::S3A},
    {url::S3, url::S3A},
};
} // namespace

string PathUtils::StripPlaceholder(const string &path) {
	// Check for "-__PLACEHOLDER__" suffix
	if (StringUtil::Contains(path, path::PLACEHOLDER_SUFFIX)) {
		auto placeholder_pos = path.find(path::PLACEHOLDER_SUFFIX);
		if (placeholder_pos != string::npos) {
			return path.substr(0, placeholder_pos);
		}
	}
	return path;
}

string PathUtils::RewriteS3CompatibleScheme(const string &path) {
	for (const auto &rule : S3_COMPATIBLE_SCHEMES) {
		if (StringUtil::StartsWith(path, rule.from)) {
			return string(rule.to) + path.substr(std::strlen(rule.from));
		}
	}
	return path;
}

string PathUtils::RewriteToHMSCompatibleScheme(const string &path) {
	for (const auto &rule : HMS_COMPATIBLE_SCHEMES) {
		if (StringUtil::StartsWith(path, rule.from)) {
			return string(rule.to) + path.substr(std::strlen(rule.from));
		}
	}
	return path;
}

string PathUtils::EnsureTrailingSlash(const string &path) {
	if (!StringUtil::EndsWith(path, "/")) {
		return path + "/";
	}
	return path;
}

string PathUtils::RemoveTrailingSlash(const string &path) {
	if (StringUtil::EndsWith(path, "/")) {
		return path.substr(0, path.length() - 1);
	}
	return path;
}

string PathUtils::GetLocationFromParams(const map<string, string> &parameters) {
	auto location_it = parameters.find("location");
	if (location_it != parameters.end()) {
		return location_it->second;
	}
	auto path_it = parameters.find("path");
	if (path_it != parameters.end()) {
		return path_it->second;
	}
	return string();
}

NormalizedPathResult PathUtils::NormalizeScanPath(const string &storage_path, const HMSAPITable &table_data,
                                                  const FormatDetectionResult &format) {
	NormalizedPathResult result;
	string scan_path = storage_path;

	// A table Spark cannot store the Hive way (CSV, JSON, Delta, ...) gets a placeholder under the warehouse as its
	// location, and the real one in the serde's path parameter. Take that; without it, strip the placeholder suffix,
	// which gives the real location of a table Spark manages itself.
	if (StringUtil::Contains(scan_path, path::PLACEHOLDER)) {
		auto serde_path = table_data.serde_parameters.find("path");
		if (serde_path != table_data.serde_parameters.end() && !serde_path->second.empty()) {
			scan_path = serde_path->second;
		} else {
			auto placeholder_pos = scan_path.find(path::PLACEHOLDER_SUFFIX);
			if (placeholder_pos != string::npos) {
				scan_path = scan_path.substr(0, placeholder_pos);
			}
		}
	}

	// Spark data-source tables may record the real location in their properties.
	if (format.IsDelta() || format.IsHudi()) {
		string param_path = GetLocationFromParams(table_data.parameters);
		if (!param_path.empty()) {
			scan_path = param_path;
		}
	}

	// An Iceberg table's current snapshot is the metadata file the metastore points at (Hive catalogs of Spark and
	// Trino write no version-hint.text): read that one instead of guessing the latest file in the table directory
	if (format.IsIceberg()) {
		auto metadata_location = table_data.parameters.find(iceberg_param::METADATA_LOCATION);
		if (metadata_location != table_data.parameters.end() && !metadata_location->second.empty()) {
			scan_path = metadata_location->second;
		}
	}

	// Handle HTTP to S3 conversion (for MinIO compatibility)
	if (StringUtil::StartsWith(scan_path, url::HTTP)) {
		constexpr size_t HTTP_PREFIX_LEN = 7;
		auto no_scheme = scan_path.substr(HTTP_PREFIX_LEN);
		auto first_slash = no_scheme.find('/');

		if (first_slash != string::npos) {
			string host_port = no_scheme.substr(0, first_slash);
			string path = no_scheme.substr(first_slash + 1);

			// Auto-configure if it looks like a private S3 endpoint (has port)
			// or is not the standard s3.amazonaws.com domain
			bool has_port = host_port.find(':') != string::npos;
			bool is_standard_aws = host_port.find("s3.amazonaws.com") != string::npos;

			if (has_port || !is_standard_aws) {
				result.needs_s3_config = true;
				result.s3_endpoint = host_port;
				scan_path = string(url::S3) + path;
			}
		}
	}
	// Rewrite S3-API-compatible schemes (s3a, oss, cos, cosn) to s3://
	// so existing TYPE S3 secrets apply. Azure/GCS schemes pass through
	// unchanged and rely on their dedicated DuckDB extensions.
	else {
		scan_path = RewriteS3CompatibleScheme(scan_path);
	}

	// Format-specific path adjustments
	if (format.IsDelta()) {
		scan_path = EnsureTrailingSlash(scan_path);
	} else if (format.IsIceberg()) {
		scan_path = RemoveTrailingSlash(scan_path);
	}

	result.scan_path = scan_path;
	return result;
}

bool PathUtils::HasFileExtension(const string &path) {
	auto last_dot = path.find_last_of('.');
	auto last_slash = path.find_last_of('/');
	return last_dot != string::npos && (last_slash == string::npos || last_dot > last_slash);
}

string PathUtils::BuildGlobPattern(const string &path, const FormatDetectionResult &format, bool is_partitioned) {
	// Don't add glob if path already has a file extension
	if (HasFileExtension(path)) {
		return path;
	}
	return AppendGlobPattern(path, format, is_partitioned);
}

string PathUtils::BuildPartitionGlobPattern(const string &path, const FormatDetectionResult &format) {
	// A partition location is a directory even when its name looks like a file, which happens whenever a partition
	// value contains a dot (`amount=10.99`). Always append the pattern; a partition that points at a single file is
	// handled by the caller when the glob comes back empty.
	return AppendGlobPattern(path, format, /*is_partitioned=*/true);
}

string PathUtils::BuildPartitionFallbackGlobPattern(const string &path) {
	// Hive's own writers name files after the task that produced them (`000000_0`), without an extension, so a
	// pattern matching the format's extension finds nothing. Fall back to every file Hive does not consider
	// hidden: it skips names starting with `_` (`_SUCCESS`, `_temporary`) or `.`.
	if (StringUtil::EndsWith(path, "/")) {
		return path + "**/[!_.]*";
	}
	return path + "/**/[!_.]*";
}

string PathUtils::AppendGlobPattern(const string &path, const FormatDetectionResult &format, bool is_partitioned) {
	// Snapshot readers take the table root and select their own files.
	if (format.IsDelta() || format.IsIceberg() || format.IsHudi()) {
		return path;
	}

	string glob;
	if (format.IsParquet()) {
		// An unpartitioned table reads every file Hive does not consider hidden (names starting with `_` or `.`):
		// Hive and Trino write data files without an extension (`000000_0`). A partition falls back to that pattern
		// when the extension finds nothing (BuildPartitionFallbackGlobPattern).
		glob = is_partitioned ? "/**/*.parquet" : "/[!_.]*";
	} else if (format.IsAvro()) {
		// Hive's AvroContainerOutputFormat writes files with no extension
		// (e.g. `000000_0`), while Spark's `format("avro")` writer uses `.avro`.
		// Match any non-underscore-prefixed file so both naming conventions
		// resolve. The `_` prefix exclusion drops Hive marker files (`_SUCCESS`,
		// `_temporary`); as a side effect any user-named file starting with `_`
		// is also skipped — matches the CSV branch below and the Hive
		// convention of treating leading underscores as "hidden".
		glob = is_partitioned ? "/**/[!_]*" : "/[!_]*";
	} else {
		// For CSV/Text, use * to match any file
		// Exclude files starting with _ (like _SUCCESS)
		glob = is_partitioned ? "/**/[!_]*" : "/[!_]*";
	}

	if (StringUtil::EndsWith(path, "/")) {
		return path + glob.substr(1);
	}
	return path + glob;
}

} // namespace hms
} // namespace duckdb
