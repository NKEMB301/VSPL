#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <curl/curl.h>

#define BASE_URL "https://localhost"
#define USERNAME "admin"
#define PASSWORD ""
#define CA_CERT_FILE "camera_cert.crt"  // Path to the self-signed certificate
#define SERVER_CRT_FILE "server_cert.crt"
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

// Function to send HTTPS request
int send_https_request(const char *endpoint, const char *method, const char *data, char *response, size_t response_size) {
    CURL *curl;
    CURLcode res;
    char url[256];

    printf("BASE_URL:- %s\n", BASE_URL);
    printf("endpoint:- %s\n", endpoint);

    // Construct full URL
    snprintf(url, sizeof(url), "%s%s", BASE_URL, endpoint);
    printf("%s\n\n\n\n", url);

    // Initialize curl
    curl_global_init(CURL_GLOBAL_DEFAULT);
    curl = curl_easy_init();
    if (!curl) {
        fprintf(stderr, "Failed to initialize CURL.\n");
        return -1;
    }

    // Set URL
    curl_easy_setopt(curl, CURLOPT_URL, url);
    //curl_easy_setopt(curl, CURLOPT_PINNEDPUBLICKEY, SERVER_CRT_FILE);

    // Enable Digest Authentication
    curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_DIGEST);
    curl_easy_setopt(curl, CURLOPT_USERNAME, USERNAME);
    curl_easy_setopt(curl, CURLOPT_PASSWORD, PASSWORD);

    // Set SSL certificate for verification
    curl_easy_setopt(curl, CURLOPT_CAINFO, CA_CERT_FILE);  
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);  
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);    

    // Optional: Set a custom Host header (useful if the server expects "localhost")
    // struct curl_slist *headers = NULL;
    // headers = curl_slist_append(headers, "Host: localhost");
    // curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);

    // Set request method
    if (strcmp(method, "POST") == 0) {
        curl_easy_setopt(curl, CURLOPT_POST, 1L);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, data);
    } else if (strcmp(method, "PUT") == 0) {
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "PUT");
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, data);
    } else {
        curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
    }

    // Set response buffer
    memset(response, 0, response_size);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback_1);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, response);

    // Enable verbose output for debugging
    curl_easy_setopt(curl, CURLOPT_VERBOSE, 1L);

    // Perform request
    res = curl_easy_perform(curl);

    // Get HTTP response code
    long http_code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
    printf("HTTP Status Code: %ld\n", http_code);

    // Check for errors
    if (res != CURLE_OK) {
        fprintf(stderr, "CURL request failed: %s\n", curl_easy_strerror(res));
        curl_easy_cleanup(curl);
        curl_global_cleanup();
        return -1;
    }

    // Cleanup
    // curl_slist_free_all(headers);
    curl_easy_cleanup(curl);
    curl_global_cleanup();
    return 0;
}

// --- PTZ request helper function ---
int send_HTTPSPTZ_request(const char *act, char *response, size_t response_size) {
    char endpoint[256];

    // Format PTZ endpoint
    snprintf(endpoint, sizeof(endpoint),
             "/cgi-bin/hi3510/ptzctrl.cgi?-step=0&-act=%s&-speed=6&-presetNUM=1", act);

    return send_https_request(endpoint, "PUT", "", response, response_size);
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
