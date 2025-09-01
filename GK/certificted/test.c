#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <openssl/rsa.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/evp.h>

#define CERT_DIR "/etc/jffs2/cert"
#define CERT_FILE CERT_DIR "/Https.crt"
#define KEY_FILE  CERT_DIR "/HttpsPrivateKey.pem"

int main() {
    int ret = 1;
    RSA *rsa = NULL;
    EVP_PKEY *pkey = NULL;
    X509 *x509 = NULL;
    FILE *f = NULL;

    // Create cert directory if needed
    mkdir(CERT_DIR, 0755);

    OpenSSL_add_all_algorithms();

    // Generate RSA key
    pkey = EVP_PKEY_new();
    rsa = RSA_new();
    BIGNUM *bn = BN_new();
    BN_set_word(bn, RSA_F4);
    RSA_generate_key_ex(rsa, 2048, bn, NULL);
    EVP_PKEY_assign_RSA(pkey, rsa);

    // Generate X509 certificate
    x509 = X509_new();
    ASN1_INTEGER_set(X509_get_serialNumber(x509), 1);
    X509_gmtime_adj(X509_get_notBefore(x509), 0);
    X509_gmtime_adj(X509_get_notAfter(x509), 60L * 60 * 24 * 365 * 10); // 10 years

    X509_set_pubkey(x509, pkey);

    X509_NAME *name = X509_get_subject_name(x509);
    X509_NAME_add_entry_by_txt(name, "C",  MBSTRING_ASC, (unsigned char *)"IN", -1, -1, 0);
    X509_NAME_add_entry_by_txt(name, "O",  MBSTRING_ASC, (unsigned char *)"Web Server", -1, -1, 0);
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, (unsigned char *)"localhost", -1, -1, 0);

    X509_set_issuer_name(x509, name);

    // Sign the certificate
    X509_sign(x509, pkey, EVP_sha256());

    // Write private key
    f = fopen(KEY_FILE, "wb");
    if (!f) { perror("fopen key"); goto cleanup; }
    PEM_write_PrivateKey(f, pkey, NULL, NULL, 0, NULL, NULL);
    fclose(f);

    // Write certificate
    f = fopen(CERT_FILE, "wb");
    if (!f) { perror("fopen cert"); goto cleanup; }
    PEM_write_X509(f, x509);
    fclose(f);

    printf("Certificate and key generated successfully:\n");
    printf("   - %s\n   - %s\n", CERT_FILE, KEY_FILE);
    ret = 0;

cleanup:
    if (ret != 0)
        fprintf(stderr, "Failed to generate certificate\n");

    if (x509) X509_free(x509);
    if (pkey) EVP_PKEY_free(pkey);
    if (bn)   BN_free(bn);

    return ret;
}

