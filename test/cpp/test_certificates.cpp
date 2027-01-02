#include "test_certificates.hpp"

#include <cstdio>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>

namespace duckdb {
namespace duckskein {

namespace {

struct Certificate {
	std::unique_ptr<EVP_PKEY, void (*)(EVP_PKEY *)> key {EVP_EC_gen("P-256"), EVP_PKEY_free};
	std::unique_ptr<X509, void (*)(X509 *)> x509 {X509_new(), X509_free};
};

void AddExtension(X509 *certificate, X509V3_CTX *context, int id, const string &value) {
	auto extension = X509V3_EXT_conf_nid(nullptr, context, id, value.c_str());
	REQUIRE(extension);
	REQUIRE(X509_add_ext(certificate, extension, -1) == 1);
	X509_EXTENSION_free(extension);
}

// Without an `issuer`, the certificate is for an authority, which signs it itself.
void Sign(Certificate &certificate, const string &name, optional_ptr<Certificate> issuer,
          const string &san_value = "") {
	auto x509 = certificate.x509.get();
	auto issuer_x509 = issuer ? issuer->x509.get() : x509;
	X509_set_version(x509, X509_VERSION_3);
	ASN1_INTEGER_set(X509_get_serialNumber(x509), issuer ? 2 : 1);
	X509_gmtime_adj(X509_getm_notBefore(x509), -60);
	X509_gmtime_adj(X509_getm_notAfter(x509), 3600);
	X509_set_pubkey(x509, certificate.key.get());
	X509_NAME_add_entry_by_txt(X509_get_subject_name(x509), "CN", MBSTRING_ASC,
	                           reinterpret_cast<const unsigned char *>(name.c_str()), -1, -1, 0);
	X509_set_issuer_name(x509, X509_get_subject_name(issuer_x509));

	X509V3_CTX context {};
	X509V3_set_ctx(&context, issuer_x509, x509, nullptr, nullptr, 0);
	if (issuer) {
		AddExtension(x509, &context, NID_ext_key_usage, "serverAuth,clientAuth");
		if (!san_value.empty()) {
			AddExtension(x509, &context, NID_subject_alt_name, san_value);
		}
	} else {
		AddExtension(x509, &context, NID_basic_constraints, "critical,CA:TRUE");
		AddExtension(x509, &context, NID_key_usage, "critical,keyCertSign");
	}
	REQUIRE(X509_sign(x509, issuer ? issuer->key.get() : certificate.key.get(), EVP_sha256()) > 0);
}

template <class WRITE>
void WriteFile(const string &path, WRITE &&write) {
	std::unique_ptr<FILE, int (*)(FILE *)> file(std::fopen(path.c_str(), "wb"), std::fclose);
	REQUIRE(file);
	REQUIRE(write(file.get()) == 1);
}

} // namespace

TestCertificates::TestCertificates(const string &address) : TestCertificates(RawSanTag {}, "IP:" + address, "node") {
}

TestCertificates TestCertificates::ForDns(const string &dns_name) {
	return TestCertificates(RawSanTag {}, "DNS:" + dns_name, dns_name);
}

TestCertificates TestCertificates::ForSan(const string &san_value, const string &cn) {
	return TestCertificates(RawSanTag {}, san_value, cn);
}

TestCertificates::TestCertificates(RawSanTag, const string &san_value, const string &cn) {
	Certificate authority;
	Sign(authority, "authority", nullptr);
	Certificate certificate;
	Sign(certificate, cn, authority, san_value);

	node.tls_ca_path = directory.Path("authority.pem");
	node.tls_cert_path = directory.Path("node.pem");
	node.tls_key_path = directory.Path("node.key");
	WriteFile(node.tls_ca_path, [&](FILE *file) { return PEM_write_X509(file, authority.x509.get()); });
	WriteFile(node.tls_cert_path, [&](FILE *file) { return PEM_write_X509(file, certificate.x509.get()); });
	WriteFile(node.tls_key_path, [&](FILE *file) {
		return PEM_write_PrivateKey(file, certificate.key.get(), nullptr, nullptr, 0, nullptr, nullptr);
	});
}

} // namespace duckskein
} // namespace duckdb
