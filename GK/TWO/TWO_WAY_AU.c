#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

#define SERVER_IP "192.168.1.70"
#define SERVER_PORT 8080
#define AUDIO_FILE "received_audio.wav"
#define BUFFER_SIZE 1024

// Function to perform WebSocket handshake
int perform_handshake(int sockfd) {
    const char *handshake_request_template =
        "GET /cgi-bin/Chat HTTP/1.1\r\n"
        "Host: %s:%d\r\n"
        "Connection: Upgrade\r\n"
        "Upgrade: websocket\r\n"
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n";

    char request[BUFFER_SIZE];
    snprintf(request, sizeof(request), handshake_request_template, SERVER_IP, SERVER_PORT);

    if (send(sockfd, request, strlen(request), 0) < 0) {
        perror("Failed to send handshake");
        return -1;
    }

    char response[BUFFER_SIZE];
    int bytes_received = recv(sockfd, response, sizeof(response) - 1, 0);
    if (bytes_received < 0) {
        perror("Failed to receive handshake response");
        return -1;
    }

    response[bytes_received] = '\0';
    printf("Handshake response:\n%s\n", response);

    if (strstr(response, "101 Switching Protocols") == NULL) {
        fprintf(stderr, "Handshake failed\n");
        return -1;
    }

    return 0;
}

// Function to read and parse a WebSocket frame
ssize_t receive_websocket_frame(int sockfd, unsigned char *payload) {
    unsigned char header[2];

    // Read the 2-byte header
    if (recv(sockfd, header, 2, 0) <= 0) {
        perror("Failed to read frame header");
        return -1;
    }

    int fin = (header[0] & 0x80) >> 7;
    int opcode = header[0] & 0x0F;
    int masked = (header[1] & 0x80) >> 7;
    size_t payload_len = header[1] & 0x7F;

    if (opcode == 0x8) {
        printf("Received close frame.\n");
        return 0;
    }

    if (payload_len == 126) {
        unsigned char extended[2];
        if (recv(sockfd, extended, 2, 0) <= 0) {
            perror("Failed to read extended payload length");
            return -1;
        }
        payload_len = (extended[0] << 8) | extended[1];
    } else if (payload_len == 127) {
        fprintf(stderr, "Large payload not supported\n");
        return -1;
    }

    unsigned char mask_key[4] = {0};
    if (masked) {
        if (recv(sockfd, mask_key, 4, 0) <= 0) {
            perror("Failed to read mask key");
            return -1;
        }
    }

    if (payload_len > BUFFER_SIZE) {
        fprintf(stderr, "Payload too large\n");
        return -1;
    }

    if (recv(sockfd, payload, payload_len, 0) <= 0) {
        perror("Failed to read payload");
        return -1;
    }

    // Unmask if needed
    if (masked) {
        for (size_t i = 0; i < payload_len; ++i) {
            payload[i] ^= mask_key[i % 4];
        }
    }

    return payload_len;
}

// Main function to receive audio and handle "Streamend"
int main() {
    int sockfd;
    struct sockaddr_in server_addr;
    FILE *audio_fp = NULL;

    // Create TCP socket
    if ((sockfd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Socket creation failed");
        return EXIT_FAILURE;
    }

    // Configure server address
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(SERVER_PORT);
    inet_pton(AF_INET, SERVER_IP, &server_addr.sin_addr);

    // Connect to server
    if (connect(sockfd, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(sockfd);
        return EXIT_FAILURE;
    }

    printf("Connected to server %s:%d\n", SERVER_IP, SERVER_PORT);

    // Perform handshake
    if (perform_handshake(sockfd) < 0) {
        close(sockfd);
        return EXIT_FAILURE;
    }

    audio_fp = fopen(AUDIO_FILE, "wb");
    if (!audio_fp) {
        perror("Failed to open audio file");
        close(sockfd);
        return EXIT_FAILURE;
    }

    printf("Receiving audio stream...\n");

    unsigned char buffer[BUFFER_SIZE];
    ssize_t bytes_received;
    size_t total_written = 0;

    while ((bytes_received = receive_websocket_frame(sockfd, buffer)) > 0) {
        // Check for "Streamend"
        if (bytes_received == 9 && memcmp(buffer, "Streamend", 9) == 0) {
            printf("Received 'Streamend'. Stopping.\n");
            break;
        }

        // Only write actual audio data
        if (bytes_received > 0) {
            fwrite(buffer, 1, bytes_received, audio_fp);
            total_written += bytes_received;
            printf("Wrote %zd bytes, total: %zu bytes\n", bytes_received, total_written);
        }
    }

    if (audio_fp) {
        fclose(audio_fp);
        printf("Audio file closed.\n");
    }

    close(sockfd);
    printf("Socket closed.\n");

    return EXIT_SUCCESS;
}

