#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>
#include "cJSON.h"  // Include the cJSON library

void send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size) {
    struct addrinfo hints, *res;
    int sockfd, status;
    char request[1024];
    size_t received = 0;
    ssize_t bytes;
    char buffer[4096];

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    // Get address info for the localhost on port 80
    if ((status = getaddrinfo("192.168.1.66", "80", &hints, &res)) != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(status));
        return;
    }

    // Create a socket
    if ((sockfd = socket(res->ai_family, res->ai_socktype, res->ai_protocol)) == -1) {
        perror("socket");
        freeaddrinfo(res);
        return;
    }

    // Connect to the server
    if (connect(sockfd, res->ai_addr, res->ai_addrlen) == -1) {
        perror("connect");
        close(sockfd);
        freeaddrinfo(res);
        return;
    }

    // Handle GET and POST requests differently
    if (strcmp(method, "GET") == 0) {
        // Create the HTTP GET request
        snprintf(request, sizeof(request), "%s %s HTTP/1.1\r\nHost: 192.168.1.66\r\nAuthorization: Basic YWRtaW46\r\nConnection: close\r\n\r\n", method, url);
    } else {
        // Create the HTTP POST request
        snprintf(request, sizeof(request), "%s %s HTTP/1.1\r\nHost: 192.168.1.66\r\nAuthorization: Basic YWRtaW46\r\nContent-Type: application/json\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n%s", method, url, strlen(body), body);
    }

    // Send the HTTP request
    if (send(sockfd, request, strlen(request), 0) == -1) {
        perror("send");
        close(sockfd);
        freeaddrinfo(res);
        return;
    }

    // Receive the response in chunks and store it in the response buffer
    while ((bytes = recv(sockfd, buffer, sizeof(buffer) - 1, 0)) > 0) {
        // Make sure we don't overflow the response buffer
        if (received + bytes < response_size - 1) {
            memcpy(response + received, buffer, bytes);
            received += bytes;
        } else {
            // If the response is too large, truncate it
            fprintf(stderr, "Response is too large for the buffer\n");
            break;
        }
    }

    if (bytes == -1) {
        perror("recv");
    }

    // Null-terminate the response string
    response[received] = '\0';

    // Close the connection and free the address info
    close(sockfd);
    freeaddrinfo(res);

    // Find the end of the HTTP headers (indicated by \r\n\r\n)
    char *body_start = strstr(response, "\r\n\r\n");
    if (body_start) {
        body_start += 4;  // Skip the \r\n\r\n to get to the body
        // Shift the body content to the start of the response buffer
        memmove(response, body_start, strlen(body_start) + 1);
    }
}

// Function to parse the JSON response and update the JSON file directly
void parse_and_save_json(const char *response) {
    printf("Extracted JSON to be parsed: %s\n", response);  // Debugging statement

    cJSON *json = cJSON_Parse(response);
    if (json == NULL) {
        const char *error_ptr = cJSON_GetErrorPtr();
        if (error_ptr != NULL) {
            printf("Error before: %s\n", error_ptr);
        }
        printf("Error parsing JSON response.\n");
        return;
    }

    // Open the file to save the updated JSON data
    FILE *file = fopen("vid102data.json", "w");
    if (!file) {
        perror("Failed to open JSON file for writing");
        cJSON_Delete(json);
        return;
    }

    // Write the JSON object to the file
    char *json_string = cJSON_Print(json);  // Convert the JSON object to a string
    fprintf(file, "%s\n", json_string);     // Write the string to the file
    fclose(file);

    printf("JSON file updated successfully\n");

    // Clean up memory
    cJSON_Delete(json);
    free(json_string);
}

int main() {
    char response[4096];  // Buffer to hold the HTTP response

    // Example: Perform the HTTP request with your custom function signature
    send_http_request("/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));

    // Parse the JSON response and directly save it to the JSON file
    parse_and_save_json(response);

    return 0;
}
