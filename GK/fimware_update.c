#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <netdb.h>
#include <arpa/inet.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/bio.h>
#include <openssl/buffer.h>

#define HOST "pro.arcisai.io"
#define PORT 443
#define PATH "/files/AU/AU"
#define OUTPUT "AU.zip"



// Function to base64 encode username:password
char* base64_encode(const char *input) {
    BIO *b64, *mem;
    BUF_MEM *buffer;
    size_t len = strlen(input);

    b64 = BIO_new(BIO_f_base64());
    mem = BIO_new(BIO_s_mem());
    b64 = BIO_push(b64, mem);
    BIO_set_flags(b64, BIO_FLAGS_BASE64_NO_NL); // no newlines

    BIO_write(b64, input, len);
    BIO_flush(b64);
    BIO_get_mem_ptr(b64, &buffer);

    char *b64text = (char *)malloc(buffer->length + 1);
    memcpy(b64text, buffer->data, buffer->length);
    b64text[buffer->length] = '\0';

    BIO_free_all(b64);
    return b64text;
}

int main() {
    const char *username = "prong.arcisai.io";
    const char *password = "Raptor@0";

    // Setup auth header
    char credentials[256];
    snprintf(credentials, sizeof(credentials), "%s:%s", username, password);
    char *b64 = base64_encode(credentials);

    // Initialize OpenSSL
    SSL_library_init();
    SSL_load_error_strings();

    const SSL_METHOD *method = TLS_client_method();
    SSL_CTX *ctx = SSL_CTX_new(method);
    SSL *ssl;

    struct hostent *host = gethostbyname(HOST);
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in server;

    server.sin_family = AF_INET;
    server.sin_port = htons(PORT);
    server.sin_addr = *((struct in_addr *)host->h_addr);

    connect(sock, (struct sockaddr*)&server, sizeof(server));

    ssl = SSL_new(ctx);
    SSL_set_fd(ssl, sock);
    SSL_connect(ssl);

    // Compose HTTP request
    char request[1024];
    snprintf(request, sizeof(request),
        "GET %s HTTP/1.1\r\n"
        "Host: %s\r\n"
        "Authorization: Basic %s\r\n"
        "Connection: close\r\n\r\n",
        PATH, HOST, b64);

    // Send request
    SSL_write(ssl, request, strlen(request));

    // Receive response
    FILE *fp = fopen(OUTPUT, "wb");
    char buffer[4096];
    int bytes;
    int header_ended = 0;

    while ((bytes = SSL_read(ssl, buffer, sizeof(buffer))) > 0) {
        if (!header_ended) {
            char *body = strstr(buffer, "\r\n\r\n");
            if (body) {
                header_ended = 1;
                body += 4; // skip \r\n\r\n
                int body_len = bytes - (body - buffer);
                fwrite(body, 1, body_len, fp);
            }
        } else {
            fwrite(buffer, 1, bytes, fp);
        }
    }

    // Cleanup
    fclose(fp);
    SSL_free(ssl);
    close(sock);
    SSL_CTX_free(ctx);
    free(b64);

    printf("Downloaded: %s\n", OUTPUT);
    return 0;
}
