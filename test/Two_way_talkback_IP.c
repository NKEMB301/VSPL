#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/stat.h>

#define SERVER_IP "127.0.0.1"    // IP of the WebSocket server
#define SERVER_PORT 80           // Port number (usually 80 for WebSocket)
#define AUDIO_FILE "/etc/jffs2/ambicam/received_audio.wav"  // Path to your audio file
#define CHUNK_SIZE 180           // Chunk size for sending binary data (in bytes)
#define BUFFER_SIZE 1024         // Buffer size for receiving response

// WebSocket client handshake request headers
const char *handshake_request = 
    "GET /cgi-bin/Chat HTTP/1.1\r\n"
    "Host: 192.168.1.70\r\n"
    "Connection: Upgrade\r\n"
    "Upgrade: websocket\r\n"
    "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
    "Sec-WebSocket-Version: 13\r\n"
    "\r\n";

// Function to perform WebSocket handshake
int perform_handshake(int sockfd) {
    char response[BUFFER_SIZE];
    
    // Send handshake request
    if (send(sockfd, handshake_request, strlen(handshake_request), 0) < 0) {
        perror("Failed to send handshake request");
        return -1;
    }

    // Receive server's handshake response
    int bytes_received = recv(sockfd, response, sizeof(response) - 1, 0);
    if (bytes_received < 0) {
        perror("Failed to receive handshake response");
        return -1;
    }

    response[bytes_received] = '\0';  // Null-terminate the response
    printf("Received handshake response: %s\n", response);

    // Basic check for successful handshake (HTTP 101 response)
    if (strstr(response, "HTTP/1.1 101 Switching Protocols") == NULL) {
        fprintf(stderr, "Handshake failed!\n");
        return -1;
    }

    return 0;
}

// Function to send data as WebSocket frame
void send_websocket_frame(int sockfd, unsigned char *data, size_t length) {
    unsigned char frame[1024];
    int frame_length = 0;
    
    // WebSocket frame structure
    frame[frame_length++] = 0x82; // Final frame, text frame
    if (length <= 125) {
        frame[frame_length++] = length;  // Payload length (7-bit field)
    } else {
        // Handling larger payload length (we will ignore the 16-bit and 64-bit extension for simplicity)
        frame[frame_length++] = 126;
        frame[frame_length++] = (length >> 8) & 0xFF;
        frame[frame_length++] = length & 0xFF;
    }

    // Copy the data to the frame buffer
    memcpy(frame + frame_length, data, length);
    frame_length += length;

    // Send the WebSocket frame
    if (send(sockfd, frame, frame_length, 0) < 0) {
        perror("Failed to send WebSocket frame");
    }
}

// Function to read the audio file and stream it in chunks
void stream_audio(int sockfd) {
    FILE *file = fopen(AUDIO_FILE, "rb");
    if (!file) {
        perror("Failed to open audio file");
        return;
    }

    unsigned char buffer[CHUNK_SIZE];
    size_t bytes_read;

    while ((bytes_read = fread(buffer, 1, CHUNK_SIZE, file)) > 0) {
        send_websocket_frame(sockfd, buffer, bytes_read);
        printf("Sent chunk of size %zu bytes\n", bytes_read);
        usleep(20000); // Sleep for 20ms to simulate frame sending rate
    }

    fclose(file);
}

int main() {
    int sockfd;
    struct sockaddr_in server_addr;

    // Create socket
    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("Socket creation failed");
        exit(EXIT_FAILURE);
    }

    // Configure server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(SERVER_PORT);

    // Convert IP address to binary format
    if (inet_pton(AF_INET, SERVER_IP, &server_addr.sin_addr) <= 0) {
        perror("Invalid address");
        close(sockfd);
        exit(EXIT_FAILURE);
    }

    // Connect to server
    if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(sockfd);
        exit(EXIT_FAILURE);
    }

    printf("Socket connection established.\n");

    // Perform WebSocket handshake
    if (perform_handshake(sockfd) < 0) {
        close(sockfd);
        exit(EXIT_FAILURE);
    }

    // Stream the audio file in chunks over WebSocket
    stream_audio(sockfd);

    // Close the socket after streaming
    close(sockfd);
    printf("Socket connection closed.\n");

    return 0;
}



