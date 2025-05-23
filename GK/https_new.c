#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <curl/curl.h>

#define BASE_URL "https://localhost"
#define USERNAME "admin"
#define PASSWORD ""
#define CA_CERT_FILE "camera_cert.crt"  // Path to the self-signed certificate
#define API_1 "/netsdk/System/deviceInfo/macAddress"
#define API_2 "/Netsdk/Vmukti/DeviceInfo"

// Response write callback function
size_t write_callback_1(void *ptr, size_t size, size_t nmemb, void *userdata) {
    size_t total_size = size * nmemb;
    
    // Print received chunk for debugging
    printf("Received Data: %.*s\n", (int)total_size, (char *)ptr);
    
    // Append data to response buffer
    strncat((char *)userdata, (char *)ptr, total_size);
    
    return total_size;
}

int send_https_request(const char *endpoint, const char *method, const char *data, char *response, size_t response_size) {
    CURL *curl;
    CURLcode res;
    char url[256];
    char error_buffer[CURL_ERROR_SIZE] = {0};

    // Debug output
    printf("\n--- HTTPS Request ---\n");
    printf("BASE_URL: %s\n", BASE_URL);
    printf("Endpoint: %s\n", endpoint);
    printf("Method: %s\n", method);
    if (data && strlen(data) > 0) {
        printf("Data: %s\n", data);
    }

    
    // Construct full URL properly
    if (strncmp(endpoint, "http://", 7) == 0 || strncmp(endpoint, "https://", 8) == 0) {
        snprintf(url, sizeof(url), "%s", endpoint);
    } else {
        snprintf(url, sizeof(url), "%s%s", BASE_URL, endpoint);
    }
    printf("Full URL: %s\n", url);

    // Initialize curl
    curl_global_init(CURL_GLOBAL_DEFAULT);
    curl = curl_easy_init();
    if (!curl) {
        fprintf(stderr, "Failed to initialize CURL.\n");
        return -1;
    }

    // Set options
    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, error_buffer);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 10L);
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 5L);

    // Authentication
    curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_DIGEST);
    curl_easy_setopt(curl, CURLOPT_USERNAME, USERNAME);
    curl_easy_setopt(curl, CURLOPT_PASSWORD, PASSWORD);

    // SSL options - choose either Option 1 or 2 from above
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);    // Option 1 - disable verification
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);    // Option 1 - disable verification
    // OR
    // curl_easy_setopt(curl, CURLOPT_CAINFO, CA_CERT_FILE); // Option 2 - use certificate
    // curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);   // Option 2 - enable verification
    // curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);   // Option 2 - enable verification

    // Request method
    if (strcmp(method, "POST") == 0) {
        curl_easy_setopt(curl, CURLOPT_POST, 1L);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, data);
    } else if (strcmp(method, "PUT") == 0) {
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "PUT");
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, data);
    } else {
        curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
    }

    // Response handling
    memset(response, 0, response_size);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback_1);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, response);
    curl_easy_setopt(curl, CURLOPT_VERBOSE, 1L);

    // Perform request
    res = curl_easy_perform(curl);

    // Get response code
    long http_code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);

    // Debug output
    printf("\n--- Response ---\n");
    printf("Status: %ld\n", http_code);
    printf("Response length: %zu\n", strlen(response));
    printf("Response: %s\n", response);

    // Error handling
    if (res != CURLE_OK) {
        fprintf(stderr, "CURL request failed: %s\n", curl_easy_strerror(res));
        if (strlen(error_buffer) > 0) {
            fprintf(stderr, "CURL error details: %s\n", error_buffer);
        }
        curl_easy_cleanup(curl);
        curl_global_cleanup();
        return -1;
    }

    // Cleanup
    curl_easy_cleanup(curl);
    curl_global_cleanup();
    return 0;
}

// Example Usage
int main_1() {
    char response[4096];  // Response buffer
    
    if (send_https_request(API_1, "GET", "", response, sizeof(response)) == 0) {
        printf("Final Response: %s\n", response);
    } else {
        printf("Failed to send request.\n");
    }
    
    return 0;
}
