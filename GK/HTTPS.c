#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/md5.h>

#define PORT 443
#define HOST "192.168.29.20"
#define USERNAME "admin"
#define PASSWORD ""
#define API_PATH "/netsdk/System/deviceInfo/macAddress"

// Function to compute the MD5 hash of a string
void md5_hash(const char *input, char *output) {
    unsigned char digest[MD5_DIGEST_LENGTH];
    MD5((unsigned char *)input, strlen(input), digest);
    for (int i = 0; i < MD5_DIGEST_LENGTH; i++) {
        sprintf(&output[i * 2], "%02x", (unsigned int)digest[i]);
    }
}

// Function to compute the Digest Authentication response
char *compute_digest_response(const char *username, const char *password, const char *realm, const char *nonce, const char *uri, const char *method) {
    char ha1[33], ha2[33], response[33];
    char buffer[256];

    // Compute HA1 = MD5(username:realm:password)
    snprintf(buffer, sizeof(buffer), "%s:%s:%s", username, realm, password);
    md5_hash(buffer, ha1);

    // Compute HA2 = MD5(method:uri)
    snprintf(buffer, sizeof(buffer), "%s:%s", method, uri);
    md5_hash(buffer, ha2);

    // Compute response = MD5(HA1:nonce:HA2)
    snprintf(buffer, sizeof(buffer), "%s:%s:%s", ha1, nonce, ha2);
    md5_hash(buffer, response);

    // Allocate memory for the response and return it
    char *result = (char *)malloc(33);
    strcpy(result, response);
    return result;
}

void initialize_openssl() {
    SSL_load_error_strings();
    OpenSSL_add_ssl_algorithms();
}

void cleanup_openssl() {
    EVP_cleanup();
}

SSL_CTX *create_context() {
    const SSL_METHOD *method;
    SSL_CTX *ctx;

    method = SSLv23_client_method();

    ctx = SSL_CTX_new(method);
    if (!ctx) {
        perror("Unable to create SSL context");
        ERR_print_errors_fp(stderr);
        exit(EXIT_FAILURE);
    }

    return ctx;
}

void configure_context(SSL_CTX *ctx) {
    SSL_CTX_set_options(ctx, SSL_OP_NO_SSLv2);

    // Load the self-signed certificate (if required)
    if (SSL_CTX_load_verify_locations(ctx, "camera_cert.crt", NULL) != 1) {
        fprintf(stderr, "Error loading camera certificate\n");
        ERR_print_errors_fp(stderr);
        exit(EXIT_FAILURE);
    }

    // Enable certificate verification
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
}

int main() {
    int sock;
    struct sockaddr_in server_addr;
    SSL_CTX *ctx;
    SSL *ssl;

    // Initialize OpenSSL
    initialize_openssl();
    ctx = create_context();
    configure_context(ctx);

    // Create socket
    sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("Unable to create socket");
        exit(EXIT_FAILURE);
    }

    // Define server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(PORT);
    if (inet_pton(AF_INET, HOST, &server_addr.sin_addr) <= 0) {
        perror("Invalid address/ Address not supported");
        exit(EXIT_FAILURE);
    }

    // Connect to server
    if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        exit(EXIT_FAILURE);
    }

    // Create SSL structure and attach it to the socket
    ssl = SSL_new(ctx);
    SSL_set_fd(ssl, sock);

    // Perform the SSL/TLS handshake
    if (SSL_connect(ssl) <= 0) {
        ERR_print_errors_fp(stderr);
        exit(EXIT_FAILURE);
    }

    // Verify the server's certificate
    if (SSL_get_verify_result(ssl) != X509_V_OK) {
        fprintf(stderr, "Certificate verification failed\n");
        exit(EXIT_FAILURE);
    }

    // Send initial HTTP GET request without authentication
    char request[1024];
    snprintf(request, sizeof(request),
             "GET %s HTTP/1.1\r\n"
             "Host: %s\r\n"
             "Connection: close\r\n\r\n",
             API_PATH, HOST);
    SSL_write(ssl, request, strlen(request));

    // Receive the initial response
    char buffer[4096];
    int bytes = SSL_read(ssl, buffer, sizeof(buffer) - 1);
    buffer[bytes] = 0;
    printf("Initial response:\n%s\n", buffer);

    // Parse the WWW-Authenticate header to extract nonce, realm, etc.
    char *nonce = NULL, *realm = NULL, *opaque = NULL, *qop = NULL;
    char *line = strtok(buffer, "\r\n");
    while (line != NULL) {
        if (strstr(line, "WWW-Authenticate: Digest") != NULL) {
            nonce = strstr(line, "nonce=");
            realm = strstr(line, "realm=");
            opaque = strstr(line, "opaque=");
            qop = strstr(line, "qop=");
            if (nonce) nonce = strdup(nonce + 7);
            if (realm) realm = strdup(realm + 7);
            if (opaque) opaque = strdup(opaque + 8);
            if (qop) qop = strdup(qop + 5);
            if (nonce) nonce[strcspn(nonce, "\",")] = 0;
            if (realm) realm[strcspn(realm, "\",")] = 0;
            if (opaque) opaque[strcspn(opaque, "\",")] = 0;
            if (qop) qop[strcspn(qop, "\",")] = 0;
        }
        line = strtok(NULL, "\r\n");
    }

    if (!nonce || !realm) {
        fprintf(stderr, "Failed to parse WWW-Authenticate header\n");
        exit(EXIT_FAILURE);
    }

    // Compute the Digest Authentication response
    char *response = compute_digest_response(USERNAME, PASSWORD, realm, nonce, API_PATH, "GET");

    // Send the authenticated HTTP GET request
    snprintf(request, sizeof(request),
             "GET %s HTTP/1.1\r\n"
             "Host: %s\r\n"
             "Authorization: Digest username=\"%s\", realm=\"%s\", nonce=\"%s\", uri=\"%s\", response=\"%s\", opaque=\"%s\", qop=%s\r\n"
             "Connection: close\r\n\r\n",
             API_PATH, HOST, USERNAME, realm, nonce, API_PATH, response, opaque, qop);
    SSL_write(ssl, request, strlen(request));

    // Receive the final response
    while ((bytes = SSL_read(ssl, buffer, sizeof(buffer) - 1)) > 0) {
        buffer[bytes] = 0;
        printf("%s", buffer);
    }

    // Clean up
    SSL_shutdown(ssl);
    SSL_free(ssl);
    close(sock);
    SSL_CTX_free(ctx);
    cleanup_openssl();
    free(nonce);
    free(realm);
    free(opaque);
    free(qop);
    free(response);

    return 0;
}
