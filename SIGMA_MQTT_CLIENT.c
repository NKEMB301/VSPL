#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <MQTTClient.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/statvfs.h>
#include <netdb.h>
#include "cJSON.h" 

#include <sys/types.h>  
#include <sys/wait.h>   

// #define MQTT_HOST "tcp://prong.arcisai.io:1883"
#define SAVE_PATH "/etc/jffs2/ambicam/P2Pambicam_min.ini"
#define STREM_CONFIG "/etc/jffs2/ambicam/config.json"
// #define USERNAME "Torque"
// #define PASSWORD "Raptor@0"
#define JSON_BUFFER_SIZE 2048
#define BUFFER_SIZE 4096
#define RECONNECT_INTERVAL 5
#define TIMEOUT 10000L
#define QOS 0

#define SERVER_IP "127.0.0.1"  
#define SERVER_PORT 80         
#define CHUNK_SIZE 180         
#define ABUFFER_SIZE 1024   

#define CA_CERT         "/etc/jffs2/ambicam/vmukti.ca"      
#define CLIENT_CERT     "/etc/jffs2/ambicam/client.crt" 
#define CLIENT_KEY      "/etc/jffs2/ambicam/client.key"  

void reconnect_and_subscribe();
int send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size);
const char* get_system_info();
void sanitize_response(char *response);
void write_wav_header(FILE *file, int sample_rate, int channels, int bits_per_sample);

char MQTT_CLIENT_ID[50];
char MQTT_TOPIC_RECEIVE[50];
char MQTT_TOPIC_SEND[50];
char publishTopic[256];
int inifile_COUNT = 0;
char response[8192];
char NK_SNnumber[50];

char MQTT_GLOBAL_TOPIC_RECEIVE[50];
char MQTT_GLOBAL_TOPIC_SEND[50];
char MQTT_HOST[128];
char USERNAME[64];
char PASSWORD[64];

MQTTClient client;
MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
void handle_case_34();
int load_mqtt_config(const char *filename) {
    FILE *fp = fopen(filename, "r");
    if (!fp) {
        perror("Failed to open config.json");
        return -1;
    }

    char buffer[1024];
    size_t read_size = fread(buffer, 1, sizeof(buffer) - 1, fp);
    fclose(fp);
    buffer[read_size] = '\0';

    cJSON *json = cJSON_Parse(buffer);
    if (!json) {
        printf("Error parsing JSON\n");
        return -1;
    }

    cJSON *broker = cJSON_GetObjectItem(json, "mqttUrl");
    cJSON *username = cJSON_GetObjectItem(json, "username");
    cJSON *password = cJSON_GetObjectItem(json, "password");

    if (!broker || !username || !password) {
        printf("Missing broker/username/password in JSON\n");
        cJSON_Delete(json);
        return -1;
    }

    snprintf(MQTT_HOST, sizeof(MQTT_HOST), "%s", broker->valuestring);
    snprintf(USERNAME, sizeof(USERNAME), "%s", username->valuestring);
    snprintf(PASSWORD, sizeof(PASSWORD), "%s", password->valuestring);

    cJSON_Delete(json);
    return 0;
}

int perform_handshake(int sockfd) {
    const char *handshake_request = 
        "GET /cgi-bin/Chat HTTP/1.1\r\n"
        "Host: 192.168.1.70\r\n"
        "Connection: Upgrade\r\n"
        "Upgrade: websocket\r\n"
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n";

    char response[ABUFFER_SIZE] = {0};

    // Send handshake request
    if (send(sockfd, handshake_request, strlen(handshake_request), 0) < 0) {
        perror("Failed to send handshake request");
        return -1;
    }

    // Receive handshake response
    if (recv(sockfd, response, sizeof(response) - 1, 0) < 0) {
        perror("Failed to receive handshake response");
        return -1;
    }

    // Validate response (simple validation here, more checks may be needed)
    if (strstr(response, "101 Switching Protocols") == NULL) {
        fprintf(stderr, "Handshake failed: %s\n", response);
        return -1;
    }

    printf("Handshake successful:\n%s\n", response);
    return 0;
}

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

void stream_mqtt_audio(int sockfd, unsigned char *audio_data, size_t length) {
    if (length > 0) {
        send_websocket_frame(sockfd, audio_data, length);
        printf("Sent real-time MQTT audio chunk of size %zu bytes\n", length);
    }
}

int P2P_Restart() {
    FILE *fpipe;
    const char *command = "ps | grep P2Pambicam | grep -v grep";  // Exclude grep process itself
    char line[256];  // Buffer to store each line of output
    char pid[10];    // Buffer to store the PID

    // Open the pipe to execute the command
    if (NULL == (fpipe = popen(command, "r"))) {
        perror("popen() failed.");
        return -1;
    }

    // Read the output of the command line by line
    while (fgets(line, sizeof(line), fpipe)) {
        printf("Process Found: %s", line);  // Print the line for debugging

        // Extract the PID (assuming PID is the first value on the line)
        sscanf(line, "%s", pid);  // Extract the first string (which is the PID)
        printf("Killing PID: %s\n", pid);  // Print the PID for debugging

        // Formulate the kill command with the PID
        char kill_command[20];
        snprintf(kill_command, sizeof(kill_command), "kill -9 %s", pid);

        // Execute the kill command
        system(kill_command);
        printf("Process with PID %s killed.\n", pid);
    }

    pclose(fpipe);  // Close the pipe
    return 0;
}

void send_PTZ_request(const char *act) {
    int sockfd;
    struct sockaddr_in server_addr;
    char buffer[1024] = {0};
    char http_request[2048] = {0};

    // Step 1: Create a socket
    if ((sockfd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Socket creation failed");
        return;
    }   

    // Step 2: Define the server address
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(80);
    if (inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr) <= 0) {
        perror("Invalid address or address not supported");
        close(sockfd);
        return;
    }

    // Step 3: Connect to the server
    if (connect(sockfd, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(sockfd);
        return;
    }

    // Step 4: Formulate the dynamic HTTP PUT request
    snprintf(http_request, sizeof(http_request),
        "PUT /cgi-bin/hi3510/ptzctrl.cgi?-step=0&-act=%s&-speed=6&-presetNUM=1 HTTP/1.1\r\n"
        "Host: 127.0.0.1\r\n"
        "User-Agent: Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:132.0) Gecko/20100101 Firefox/132.0\r\n"
        "Accept: */*\r\n"
        "Authorization: Basic YWRtaW46\r\n"
        "X-Requested-With: XMLHttpRequest\r\n"
        "Origin: http://127.0.0.1\r\n"
        "Connection: keep-alive\r\n"
        "Referer: http://127.0.0.1/view.html\r\n"
        "Content-Length: 0\r\n\r\n", act);

    // Step 5: Send the request
    if (send(sockfd, http_request, strlen(http_request), 0) < 0) {
        perror("Send failed");
        close(sockfd);
        return;
    }

    // Step 6: Receive the response
    int n = recv(sockfd, buffer, sizeof(buffer) - 1, 0);
    if (n > 0) {
        buffer[n] = '\0';  // Null-terminate the response
        printf("Server Response:\n%s\n", buffer);
    } else {
        perror("Receive failed");
    }

    // Step 7: Close the socket
    close(sockfd);

}

float get_cpu_usage() {
    FILE *fp;
    char buffer[256];
    unsigned long user, nice, system, idle, iowait, irq, softirq, steal;
    static unsigned long prev_idle = 0, prev_total = 0;

    // Open the file to read CPU stats
    fp = fopen("/proc/stat", "r");
    if (fp == NULL) {
        perror("Failed to open /proc/stat");
        return -1;
    }

    // Read the CPU line
    if (fgets(buffer, sizeof(buffer), fp) == NULL) {
        perror("Failed to read CPU data");
        fclose(fp);
        return -1;
    }
    fclose(fp);

    // Parse the CPU statistics from the first line
    sscanf(buffer, "cpu  %lu %lu %lu %lu %lu %lu %lu %lu", 
           &user, &nice, &system, &idle, &iowait, &irq, &softirq, &steal);

    // Calculate idle and total time
    unsigned long idle_time = idle + iowait;
    unsigned long total_time = user + nice + system + idle + iowait + irq + softirq + steal;

    // Calculate the delta since the last reading
    unsigned long delta_idle = idle_time - prev_idle;
    unsigned long delta_total = total_time - prev_total;

    // Save the current values for the next calculation
    prev_idle = idle_time;
    prev_total = total_time;

    // Calculate the CPU usage percentage
    float cpu_usage = 100.0f * (1.0f - ((float)delta_idle / (float)delta_total));
    
    return cpu_usage;
}

void send_http_request_case40(const char *ip, int port, const char *url, const char *method, const char *data) {
    int sockfd;
    struct sockaddr_in server_addr;
    char request[BUFFER_SIZE];
    int bytes_sent, bytes_received;

    // 1. Create socket
    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("Socket creation failed");
        return;
    }

    // 2. Configure server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &server_addr.sin_addr) <= 0) {
        perror("Invalid IP address");
        close(sockfd);
        return;
    }

    // 3. Connect to the server
    if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(sockfd);
        return;
    }

    // 4. Construct HTTP request
    snprintf(request, sizeof(request),
             "%s %s HTTP/1.1\r\n"
             "Host: %s\r\n"
             "User-Agent: CustomClient/1.0\r\n"
             "Content-Type: application/x-www-form-urlencoded\r\n"
             "Authorization: Basic YWRtaW46\r\n"
             "Content-Length: %lu\r\n"
             "Connection: close\r\n"
             "\r\n"
             "%s",
             method, url, ip, (unsigned long int)strlen(data), data);

    printf("Sending HTTP request:\n%s\n", request);

    // 5. Send the request
    bytes_sent = send(sockfd, request, strlen(request), 0);
    if (bytes_sent < 0) {
        perror("Send failed");
        close(sockfd);
        return;
    }

    // 6. Receive the response
    memset(response, 0, sizeof(response));
    bytes_received = recv(sockfd, response, sizeof(response) - 1, 0);
    if (bytes_received < 0) {
        perror("Receive failed");
    } else {
        printf("Response received:\n%s\n", response);
    }

    // 7. Close the socket
    close(sockfd);
}

void handle_case_0() {

        printf("Case 0: Publishing message to broker every 30 seconds...\n");

        // Get system information in JSON format
        const char* system_info = get_system_info();
        if (system_info == NULL) {
            printf("Failed to retrieve system info\n");
            return;
        }

        printf("Publishing system info: %s\n", system_info);

        // Your message payload logic
        const char* case_0_message = "Keep Alive!";
        printf("Publishing: %s\n", case_0_message);

        // Prepare the MQTT message
        MQTTClient_message pubmsg = MQTTClient_message_initializer;
        //pubmsg.payload = (void*)case_0_message;
        pubmsg.payload = (void*)system_info;
        pubmsg.payloadlen = (int)strlen(system_info); 
        pubmsg.qos = 0;
        pubmsg.retained = 0;

        // Publish the message to the topic
        
        sprintf(publishTopic, "%s0", MQTT_TOPIC_SEND);

        int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
        if (rc != MQTTCLIENT_SUCCESS) {
            printf("Failed to publish message, return code %d\n", rc);
        } else {
            printf("Published case 0 message to topic: %s\n", publishTopic);
        }

}

void handle_case_2() {

        send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "GET", "", response, sizeof(response));

        // Ensure the response is properly null-terminated
        response[sizeof(response) - 1] = '\0';
        printf("Raw HTTP Response: %s\n", response);

        
        sanitize_response(response);

        
        printf("JSON Response: %s\n", response);

        // Prepare the MQTT message
        MQTTClient_message pubmsg = MQTTClient_message_initializer;
        //pubmsg.payload = (void*)case_0_message;
        pubmsg.payload = response;
        pubmsg.payloadlen = (int)strlen(response); 
        pubmsg.qos = 0;
        pubmsg.retained = 0;
 
        sprintf(publishTopic, "%s2", MQTT_TOPIC_SEND);
        int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
        if (rc != MQTTCLIENT_SUCCESS) {
            printf("Failed to publish message, return code %d\n", rc);
        } else {
            printf("Published case 2 message to topic: %s\n", publishTopic);
        }
}

void handle_case_6(){
    printf("FUNCTION:- %s\n\n",__func__);
    send_http_request("http://127.0.0.1/netsdk/video/input/channel/1", "GET", "", response, sizeof(response));
    response[sizeof(response) - 1] = '\0';
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);
    
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = response;
    pubmsg.payloadlen = (int)strlen(response);
    pubmsg.qos = 0;
    pubmsg.retained = 0;
    sprintf(publishTopic, "%s6", MQTT_TOPIC_SEND);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }
    printf("Response: %s\n", response);
}

void handle_case_38(){
    printf("FUNCTION:- %s\n\n",__func__);
    send_http_request("http://127.0.0.1/netsdk/image", "GET", "", response, sizeof(response));
    response[sizeof(response) - 1] = '\0';
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);
    
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = response;
    pubmsg.payloadlen = (int)strlen(response);
    pubmsg.qos = 0;
    pubmsg.retained = 0;
    sprintf(publishTopic, "%s38", MQTT_TOPIC_SEND);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }
    printf("Response: %s\n", response);
}

void handle_case_39(){
    printf("FUNCTION:- %s\n\n",__func__);
    send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));
    response[sizeof(response) - 1] = '\0';
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);
    
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = response;
    pubmsg.payloadlen = (int)strlen(response);
    pubmsg.qos = 0;
    pubmsg.retained = 0;
    sprintf(publishTopic, "%s39", MQTT_TOPIC_SEND);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }
    printf("Response: %s\n", response);
}

const char* get_system_info() {
    const char *TemperatureFile = "/sys/class/thermal/thermal_zone0/temp";
    char buffer[20];
    static char result_buffer[512];  // Increased buffer size for JSON output

    // Open and read the temperature file
    FILE *fp = fopen(TemperatureFile, "r");
    if (fp == NULL) {
        perror("Failed to open temperature file");
        return NULL;
    }

    if (fgets(buffer, sizeof(buffer), fp) == NULL) {
        perror("Failed to read temperature");
        fclose(fp);
        return NULL;
    }
    fclose(fp);

    int temp_millicelsius = atoi(buffer);
    float temperature = temp_millicelsius / 1000.0;  // Convert to °C
    printf("Temperature: %.2f°C\n", temperature);

    // SD Card statistics
    const char *sd_path = "/mnt/tf";
    struct statvfs sd_stat;
    unsigned long total_size = 0, free_size = 0, used_size = 0;
    double used_percentage = 0.0;
    int sd_card_available = 1; // Flag to track if SD card is detected

    if (statvfs(sd_path, &sd_stat) != 0) {
        perror("SD card not detected");
        sd_card_available = 0;  // No SD card found
    } else {
        total_size = (sd_stat.f_blocks * sd_stat.f_frsize) / (1024 * 1024);  // Total size in MB
        free_size = (sd_stat.f_bavail * sd_stat.f_frsize) / (1024 * 1024);   // Available space in MB
        used_size = total_size - free_size;                                  // Used size in MB
        used_percentage = (total_size > 0) ? (100.0 * used_size) / total_size : 0.0;
    }

    // Get CPU usage
    float cpu_usage = get_cpu_usage();
    if (cpu_usage < 0) {
        return NULL;
    }

    // Create a cJSON object for system information
    cJSON *root_obj = cJSON_CreateObject();

    // Add temperature to the JSON object
    cJSON_AddNumberToObject(root_obj, "Temperature_C", temperature);

    // Handle SD card information
    if (sd_card_available) {
        cJSON *sd_card_obj = cJSON_CreateObject();
        cJSON_AddNumberToObject(sd_card_obj, "Total", total_size);
        cJSON_AddNumberToObject(sd_card_obj, "Used", used_size);
        cJSON_AddNumberToObject(sd_card_obj, "Free", free_size);
        cJSON_AddNumberToObject(sd_card_obj, "Used_Percentage", used_percentage);
        cJSON_AddItemToObject(root_obj, "SD_Card", sd_card_obj);
    } else {
        cJSON_AddStringToObject(root_obj, "SD_Card", "Not Detected");
    }

    // Add CPU usage to the root cJSON object
    cJSON_AddNumberToObject(root_obj, "CPU", cpu_usage);

    // Convert the cJSON object to a string and copy it to the result buffer
    snprintf(result_buffer, sizeof(result_buffer), "%s", cJSON_PrintUnformatted(root_obj));

    // Free the cJSON object memory
    cJSON_Delete(root_obj);

    return result_buffer;
}

const char* load_config() {
    FILE *file = fopen(STREM_CONFIG, "r");
    if (file == NULL) {
        printf("Unable to open config.json\n");
        return NULL;
    }

    fseek(file, 0, SEEK_END);
    long fsize = ftell(file);
    fseek(file, 0, SEEK_SET);

    //char *config_data = malloc(fsize + 1);
    char *config_data = malloc((size_t)fsize + 1);
    if (config_data == NULL) {
        printf("Memory allocation failed\n");
        fclose(file);
        return NULL;
    }

    //fread(config_data, 1, fsize, file);
    fread(config_data, 1, (size_t)fsize, file);
    fclose(file);

    config_data[fsize] = '\0';
    return config_data;
}

void sanitize_response(char *response) {
    size_t len = strlen(response);
    for (size_t i = 0; i < len; i++) {
        // Replace non-printable characters with a space
        if ((unsigned char)response[i] < 32 || (unsigned char)response[i] > 126) {
            response[i] = ' ';
        }
    }
}

void save_file_from_message(const char *path, MQTTClient_message *message) {
    if (message == NULL || message->payload == NULL) {
        printf("Error: Invalid message or payload\n");
        return;
    }

    FILE *file = fopen(path, "wb");
    if (file == NULL) {
        printf("Failed to open file: %s\n", path);
        return;
    }

    //size_t written = fwrite(message->payload, 1, message->payloadlen, file);
    size_t written = fwrite(message->payload, 1, (size_t)message->payloadlen, file);
    if (written != (size_t)message->payloadlen) {
        printf("Failed to write entire payload to file\n");
    } else {
        printf("Received and saved file: %s\n", path);
    }

    fclose(file);
}

int send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size) {
    printf("%s: %s\n",__FUNCTION__,body);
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
    if ((status = getaddrinfo("127.0.0.1", "80", &hints, &res)) != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(status));
        return 1;
    }

    // Create a socket
    if ((sockfd = socket(res->ai_family, res->ai_socktype, res->ai_protocol)) == -1) {
        perror("socket");
        freeaddrinfo(res);
        return 1;
    }

    // Connect to the server
    if (connect(sockfd, res->ai_addr, res->ai_addrlen) == -1) {
        perror("connect");
        close(sockfd);
        freeaddrinfo(res);
        return 1;
    }

    // Create the HTTP request
    snprintf(request, sizeof(request), "%s %s HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic YWRtaW46\r\nContent-Type: application/json\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n%s", method, url, strlen(body), body);

    // Send the HTTP request
    if (send(sockfd, request, strlen(request), 0) == -1) {
        perror("send");
        close(sockfd);
        freeaddrinfo(res);
        return 1; 
    }

    // Receive the response in chunks and store it in the response buffer
    while ((bytes = recv(sockfd, buffer, sizeof(buffer) - 1, 0)) > 0) {
        // Make sure we don't overflow the response buffer
        // if (received + bytes < response_size - 1) {
        //     memcpy(response + received, buffer, bytes);
        //     received += bytes;
        // }
        if (received + (size_t)bytes < response_size - 1) {
                memcpy(response + received, buffer, (size_t)bytes);
                received += (size_t)bytes;
            }else {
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
    return 0;

}

void publish_mqtt_message(MQTTClient client, const char* message, int caseValue) {
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = (void *)message;
    pubmsg.payloadlen = (int)strlen(message);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    
    sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, caseValue);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published message to topic: %s\n", publishTopic);
    }
}

int messageArrived(void *context, char *topicName, int topicLen, MQTTClient_message *message) {
    char *caseValue = NULL;  

    if (strncmp(topicName, MQTT_TOPIC_RECEIVE, strlen(MQTT_TOPIC_RECEIVE)) == 0) {
        caseValue = topicName + strlen(MQTT_TOPIC_RECEIVE);  
    }
    else if (strncmp(topicName, "torque/rx/all/", strlen("torque/rx/all/")) == 0) {
        caseValue = topicName + strlen("torque/rx/all/");  
    }

    if (caseValue && strlen(caseValue) > 0) {
        printf("Received message on %s: %s\n", caseValue, (char *)message->payload);
    } else {
        printf("Error: Unable to parse caseValue from topicName.\n");
    }

    switch (atoi(caseValue)) {
        case 0: {
            printf("Handling case 0\n");
            printf("Keep Alive!....\n");
            printf("Received payload: %s\n", (char *)message->payload);

            const char *current_status = strstr((char *)message->payload, "status: online") ? "online" : "offline";

            static char *last_status = NULL;
            if (last_status == NULL || strcmp(last_status, current_status) != 0) {
                last_status = (char *)current_status;

                if (strcmp(current_status, "offline") == 0) {
                    printf("Status changed to offline. Killing P2Pambicam process...\n");

                    char command[256];
                    snprintf(command, sizeof(command), "pid=$(ps w | grep '[P]2Pambicam' | awk '{print $1}') && kill -9 $pid");
                    
                    printf("Executing command: %s\n", command);
                    
                    int ret = system(command);
                    
                    if (ret == -1) {
                        perror("Error executing command");
                    } else {
                        printf("P2Pambicam process killed successfully.\n");
                    }
                } else {
                    printf("Status changed to online. No action needed.\n");
                }
            } else {
                printf("Status unchanged: %s\n", current_status);
            }
            break;  
        }
        case 1:{
            printf("Handling case 1\n");
            save_file_from_message(SAVE_PATH, message);
            inifile_COUNT++;
            if(inifile_COUNT > 1) {
                P2P_Restart();
                printf("Wait for P2Pambicam to restart!\nmax count :-%d\n",inifile_COUNT);
            }
            break;
        }
        case 2: {
            printf("Handling case 2\n");
            send_http_request("/netsdk/video/encode/channel/101", "GET", "", response, sizeof(response));

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s2", MQTT_TOPIC_SEND);

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
        }
        case 3: {
            printf("Handling case 3\n");
            send_http_request("/NetSdk/V2/Image/DWDR", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 4: {
            printf("Handling case 4\n");
            send_http_request("/netsdk/Network/Interface/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);
        
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 5: {
            printf("Handling case 5\n");
            send_http_request("/netsdk/Network/Dns", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 6: {
            printf("Handling case 6\n");
            send_http_request("/netsdk/video/input/channel/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 7: {
            printf("Handling case 7\n");
            send_http_request("/netsdk/System/deviceInfo/macAddress", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 8: {
            printf("Handling case 8\n");
            send_http_request("/netsdk/system/deviceinfo", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
        }
        case 9: {
            printf("Handling case 9\n");
            send_http_request("/NetSDK/System/time/localTime", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 10: {
            printf("Handling case 10\n");
            send_http_request("/NetSDK/Video/motionDetection/channel/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 11: {
            printf("Handling case 11\n");
            send_http_request("/NetSdk/V2/Alarm", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 12: {
            printf("Handling case 12\n");
            send_http_request("/NetSdk/V2/AI/HumanDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 13: {
            printf("Handling case 13\n");
            send_http_request("/NetSdk/V2/AI/FaceDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 14:{
            printf("Handling case 14\n");
            send_http_request("/NetSDK/V2/AI/LineCrossDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 15: {
            printf("Handling case 15\n");
            send_http_request("/NetSdk/V2/AI/HumanCounter", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 16: {
            printf("Handling case 16\n");
            send_http_request("/NetSDK/V2/AI/RegionDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
        }
        case 17: {
            printf("Handling case 17\n");
            send_http_request("/NetSDK/V2/AI/UnattendedObjDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 18: {
            printf("Handling case 18\n");
            send_http_request("/NetSDK/V2/AI/ObjRemoveDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
                
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
        }
        case 19: {
            printf("Handling case 19\n");
            send_http_request("/netsdk/video/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';  
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);
            
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 20:{
            printf("Handling case 20\n");
            send_http_request("/netsdk/video/input/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 21:{
            printf("Handling case 21\n");
            send_http_request("/netsdk/image", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 22:{
            printf("Handling case 22\n");
            char *response2="{\"Data\": \"not supported in your product\"}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("{Data: not supported in your product}");
            break;
        }
        case 23:{
            printf("Handling case 23\n");
            send_http_request("/netsdk/system/time/ntp", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 24:{
            printf("Handling case 24\n");
            send_http_request("/NetSDK/Video/motionDetection/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 25:{
            printf("Handling case 25\n");
            send_http_request("/NetSdk/V2/Alarm", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 26:{
            printf("Handling case 26\n");
            send_http_request("/NetSdk/V2/Image/DWDR", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 27:{
            printf("Handling case 27\n");
            send_http_request("/NetSdk/V2/AI/HumanDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 28:{
            printf("Handling case 28\n");
            send_http_request("/NetSdk/V2/AI/FaceDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 29:{
            printf("Handling case 29\n");
            send_http_request("/NetSdk/V2/AI/LineCrossDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 30:{
            printf("Handling case 30\n");
            send_http_request("/NetSdk/V2/AI/HumanCounter", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 31:{
            printf("Handling case 31\n");
            send_http_request("/NetSDK/V2/AI/RegionDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 32: {
            printf("Handling case 32\n");
            send_http_request("/NetSDK/V2/AI/UnattendedObjDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
            }
        case 33:{
            printf("Handling case 33\n");
            send_http_request("/NetSDK/V2/AI/ObjRemoveDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
            }

        case 34:{
            printf("Handling case 34\n");
            send_http_request("/Netsdk/Vmukti/DeviceInfo", "GET", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }    
        case 35: {
            printf("Handling case 35\n");

            const char* response2 = load_config();
            if (response2 == NULL) {
                printf("Failed to load config.json\n");
                break;  
            }

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = (void*)response2;  
            pubmsg.payloadlen = (int)strlen(response2);  
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published config.json content to topic: %s\n", publishTopic);
            }

            free((void*)response2);
            break;
        }
        case 36: {
            printf("Handling case 36\n");
            int caseValueInt = atoi(caseValue);
            const char* sdcard_path = "/mnt/tf";  
            if (access(sdcard_path, F_OK) == 0) {
                const char* response = "SD card is available, proceeding with download...";
                publish_mqtt_message(client, response, caseValueInt);
                printf("SD card is available, proceeding with download...\n");
            } else {
                const char* response = "Please insert SD card! SD card needed";
                publish_mqtt_message(client, response, caseValueInt);
                printf("Please insert SD card!\n");
                break;
            }

            char* url = (char *)message->payload;
            printf("Received URL: %s\n", url);

            if (access("/tmp/S_Series.tar.gz", F_OK) == 0) {
                printf("Existing file found. Removing /tmp/S_Series.tar.gz...\n");
                system("rm -f /tmp/S_Series.tar.gz");
            }

            char wget_command[512];
            snprintf(wget_command, sizeof(wget_command), "wget -P /tmp/ %s", url);
            //snprintf(wget_command, sizeof(wget_command), "wget --user=prong.arcisai.io --password='Raptor@0' -P /tmp/ %s", url);
            if (system(wget_command) != 0) {
                const char* response = "Download failed";
                publish_mqtt_message(client, response, caseValueInt);
                break;
            }
            printf("File downloaded successfully to /tmp directory\n");

            publish_mqtt_message(client, "Download successful", caseValueInt);

            printf("Creating and executing shell script...\n");
            
            FILE *script_file = fopen("/tmp/OTA.sh", "w");
            if (script_file == NULL) {
                printf("Failed to create shell script file.\n");
                publish_mqtt_message(client, "Shell script creation failed", caseValueInt);
                break;
            }

            fprintf(script_file, 
                "cd /tmp && "
                "tar -xvf /tmp/S_Series.tar.gz > /tmp/tar_output.log 2>&1 && "
                "sleep 3 && "
                "echo 'Checking contents of /tmp after extraction:' && "
                "ls -l /tmp && "
                "if [ -d /tmp/sigma ]; then "
                "    echo 'Rename directories' && "
                "    mv /tmp/sigma /tmp/ambicam && "
                "    echo 'Remove existing ambicam directory from SD card if it exists' && "
                "    rm -rf /mnt/tf/ambicam && "
                "    echo 'Move old directories into SD card' && "
                "    mv /etc/jffs2/ambicam /mnt/tf && "
                "    echo 'New firmware copy!' && "
                "    mv /tmp/ambicam /etc/jffs2/ambicam && "
                "    cd /etc/jffs2/ambicam && "
                "    chmod +x *; "
                "else "
                "    echo 'Error: /tmp/sigma directory not found!'; "
                "    exit 1; "
                "fi");
            
            fclose(script_file);

            if (system("chmod +x /tmp/OTA.sh") != 0) {
                printf("Failed to make shell script executable.\n");
                publish_mqtt_message(client, "Shell script chmod failed", caseValueInt);
                break;
            }

            if (system("/tmp/OTA.sh") != 0) {
                publish_mqtt_message(client, "Shell script execution failed", caseValueInt);
                break;
            }
            
            printf("Shell script executed successfully.\n");

            printf("Rebooting the system...\n");
            if (system("reboot") != 0) {
                publish_mqtt_message(client, "Reboot failed", caseValueInt);
            }

            break;
        }
        case 37: {
            printf("Handling case 37\n");
            const char* response = get_system_info();
            if (response != NULL) {
                publish_mqtt_message(client, response, atoi(caseValue));
                printf("System info:\n%s\n", response);
            } else {
                printf("Failed to fetch system info.\n");
            }
            break;
        }
        case 38: {
            printf("Handling case 38\n");
            send_http_request("http://127.0.0.1/netsdk/image", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 39: {
            printf("Handling case 39\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }


            break;
        }
        case 40: {
            printf("Handling case 40\n");
            const char *ip = "127.0.0.1";
            int port = 80;
            const char *url = "/netsdk/video/encode/channel/102";
            const char *method = "PUT";

            send_http_request_case40(ip, port, url, method, (char *)message->payload);

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 41:{
            printf("Handling case 41\n");
            send_http_request("http://127.0.0.1/netsdk/system/operation/reboot", "PUT", (char *)message->payload, response, sizeof(response)); //this is not a sigma reboot API!.
            response[sizeof(response) - 1] = '\0';
            
            sanitize_response(response);
    
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 42:{
            printf("Handling case 41\n");
            send_http_request("http://127.0.0.1/netsdk/audio/encode/channel/101", "GET", (char *)message->payload, response, sizeof(response)); //this is not a sigma reboot API!.
            response[sizeof(response) - 1] = '\0';
            
            sanitize_response(response);
    
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            break;
        }
        case 43:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/netsdk/audio/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            
            sanitize_response(response);
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 44:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Protocol/CustomEventServer", "GET", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);
            printf("JSON Response: %s\n", response);
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 45:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Protocol/CustomEventServer", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            printf("JSON Response: %s\n", response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 46:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Protocol/CustomEventServer", "GET", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            printf("JSON Response: %s\n", response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 47:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Protocol/CustomEventServer", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            printf("JSON Response: %s\n", response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 48:{
            printf("Handling case 48\n");

            size_t payloadSize = (size_t)message->payloadlen + 1; 
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0'; 
            send_http_request("/netsdk/R.SearchRecord", "PUT", payloadBuffer, response, sizeof(response));

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0; 
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));
            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            free(payloadBuffer);
            break;
        }
        case 49: {
            printf("Handling case 49\n");

            size_t payloadSize = (size_t)message->payloadlen + 1;
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0'; 

            char username[50] = {0};
            char password[50] = {0};
            sscanf(payloadBuffer, "{\"username\":\"%[^\"]\",\"password\":\"%[^\"]\"}", username, password);

            free(payloadBuffer);

            char url[512] = {0};
            snprintf(url, sizeof(url),
                    "http://127.0.0.1/user/add_user.xml?username=admin&password=&content="
                    "<user><add_user name=\"%s\" password=\"%s\" admin=\"\" premit_live=\"yes\" premit_setting=\"\" premit_playback=\"\"/></user>&_=1730018160286",
                    username, password);

            const char *response2 = "{\"Data\": \"User creat successfully!\"}";

            int httpResult = send_http_request(url, "GET", (char *)message->payload, response, sizeof(response));
            if (httpResult != 0) {
                fprintf(stderr, "HTTP request failed\n");
                break;
            }

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = (char *)response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0; 
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 50: {
            printf("Handling case 50\n");

            size_t payloadSize = (size_t)message->payloadlen + 1; 
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0'; 

            char username[50] = {0};
            sscanf(payloadBuffer, "{\"username\":\"%[^\"]\"}", username);

            free(payloadBuffer);

            char url[512] = {0};
            snprintf(url, sizeof(url),
             "http://127.0.0.1/user/del_user.xml?username=admin&password=your_password&content="
             "<user><del_user name=\"%s\"/></user>&_=1730018160286",username);

            char response[1024] = {0};

            int httpResult = send_http_request(url, "GET", (char *)message->payload, response, sizeof(response));
            if (httpResult != 0) {
                fprintf(stderr, "HTTP request failed\n");
                break;
            }

            const char *response2 = "{\"Data\": \"User Deleted Successfully!\"}";

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = (char *)response2; 
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0; 
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 51: {
            printf("Handling case 51\n");

            size_t payloadSize = (size_t)message->payloadlen + 1; 
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0'; 

            send_PTZ_request(payloadBuffer);

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            printf("Waiting for 1 second before sending stop command...\n");
            sleep(1); 

            send_PTZ_request("stop");

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0; 
            pubmsg.retained = 0;

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));
            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            free(payloadBuffer);
            break;
        }
        case 52:{
            printf("Handling case 52\n");
            send_http_request("http://127.0.0.1/NetSDK/PTZ/channel/1/setup", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            printf("JSON Response: %s\n", response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);      
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 53: {
            printf("Handling case 53\n");

            size_t payloadSize = (size_t)message->payloadlen + 1;
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0';

            cJSON *root = cJSON_Parse(payloadBuffer);
            if (!root) {
                fprintf(stderr, "Error parsing JSON: %s\n", cJSON_GetErrorPtr());
                free(payloadBuffer); 
                break;
            }

            cJSON *cruiseModeItem = cJSON_GetObjectItem(root, "cruiseMode");
            if (cJSON_IsString(cruiseModeItem)) {
                char cruiseMode[50];
                strncpy(cruiseMode, cruiseModeItem->valuestring, sizeof(cruiseMode) - 1);
                cruiseMode[sizeof(cruiseMode) - 1] = '\0'; 

                printf("Extracted cruiseMode: %s\n", cruiseMode);

                char secondUrl[200]; 
                snprintf(secondUrl, sizeof(secondUrl), "http://127.0.0.1/NetSDK/PTZ/channel/1/Control?command=%s", cruiseMode);

                char response[1024]; 
                send_http_request("http://127.0.0.1/NetSDK/PTZ/channel/1/setup", "PUT", payloadBuffer, response, sizeof(response));
                response[sizeof(response) - 1] = '\0';
                printf("First API Response: %s\n", response);

                MQTTClient_message pubmsg = MQTTClient_message_initializer;
                pubmsg.payload = response;
                pubmsg.payloadlen = (int)strlen(response);
                pubmsg.qos = 0;
                pubmsg.retained = 0;

                sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));
                int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
                if (rc != MQTTCLIENT_SUCCESS) {
                    printf("Failed to publish message, return code %d\n", rc);
                } else {
                    printf("Published JSON response to topic: %s\n", publishTopic);
                }
                printf("Response: %s\n", response);

                char secondApiResponse[1024];
                send_http_request(secondUrl, "PUT", "", secondApiResponse, sizeof(secondApiResponse)); 
                secondApiResponse[sizeof(secondApiResponse) - 1] = '\0'; 
                printf("Second API Response: %s\n", secondApiResponse);

                cJSON_Delete(root);
            } else {
                fprintf(stderr, "cruiseMode is not a valid string or missing\n");
            }

            free(payloadBuffer);
            break;
        }
        case 54:{
            printf("Handling case 54\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Alarm", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 55:{
            printf("Handling case 55\n");

            size_t payloadSize = (size_t)message->payloadlen + 1;
            char *payloadBuffer = (char *)malloc(payloadSize);
            if (!payloadBuffer) {
                fprintf(stderr, "Failed to allocate memory for payload\n");
                break;
            }

            strncpy(payloadBuffer, (char *)message->payload, payloadSize - 1);
            payloadBuffer[payloadSize - 1] = '\0';
            send_http_request("http://127.0.0.1/NetSdk/V2/Alarm", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            printf("JSON Response: %s\n", response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 56: {
            static int sockfd = -1;

            // Open WebSocket connection if not already open
            if (sockfd == -1) {
                struct sockaddr_in server_addr;
                sockfd = socket(AF_INET, SOCK_STREAM, 0);
                if (sockfd < 0) {
                    perror("Socket creation failed");
                    break;
                }

                memset(&server_addr, 0, sizeof(server_addr));
                server_addr.sin_family = AF_INET;
                server_addr.sin_port = htons(SERVER_PORT);

                if (inet_pton(AF_INET, SERVER_IP, &server_addr.sin_addr) <= 0) {
                    perror("Invalid address");
                    close(sockfd);
                    sockfd = -1;
                    break;
                }

                if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
                    perror("Connection failed");
                    close(sockfd);
                    sockfd = -1;
                    break;
                }

                printf("WebSocket connection established.\n");

                if (perform_handshake(sockfd) < 0) {
                    close(sockfd);
                    sockfd = -1;
                    break;
                }
            }

            // Send received MQTT audio data directly to WebSocket
            send_websocket_frame(sockfd, (unsigned char *)message->payload, message->payloadlen);
            printf("Sent MQTT audio to WebSocket\n");

            // If stream ends, close WebSocket
            if (strcmp((char *)message->payload, "Streamend") == 0) {
                close(sockfd);
                sockfd = -1;
                printf("Audio stream ended. WebSocket connection closed.\n");
            }
            break;
        }
        case 57: {         
            //copy the buzers sound in to the received_audio.wav
            system("cp /etc/jffs2/ambicam/alarm.wav /etc/jffs2/ambicam/received_audio.wav");
            //create audio commnad!
            const char *command = "/etc/jffs2/ambicam/a.out"; 
            int ret = system(command);
            sleep(1);
            if (ret == -1) {    
                perror("Error executing command");
                break;
            } else {        
                printf("Command executed with return value: %d\n", ret);
            }
            break;
        }
        case 58:{
            printf("Handling case 58\n");
            send_http_request("/netsdk/system/time/ntp", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;
        }
        case 59: {
            printf("Handling case 59\n");
            send_http_request("/NetSDK/System/time/timeZone", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';  
            printf("Raw HTTP Response: %s\n", response);
            
            sanitize_response(response);
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 60: {
            printf("Handling case 60\n");
            send_http_request("/NetSDK/System/time/localTime", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';  
            printf("Raw HTTP Response: %s\n", response);

            
            sanitize_response(response);
            
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            
            
            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 61: {
            printf("Handling case 61\n");
            send_http_request("/NetSDK/System/time/timeZone", "GET", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';  
            printf("Raw HTTP Response: %s\n", response);
            
            sanitize_response(response);
            
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;
            
            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            break;
        }
        case 62: {
            // Validate input payload
            if (message == NULL || message->payload == NULL || message->payloadlen <= 0) {
                printf("Invalid payload for case 62\n");
                break;
            }

            // STEP 1: Write payload to config.json
            FILE *fp = fopen(STREM_CONFIG, "w");
            if (fp == NULL) {
                perror("Error opening config.json for writing");
                break;
            }

            size_t written = fwrite(message->payload, 1, message->payloadlen, fp);
            fclose(fp);

            if (written != (size_t)message->payloadlen) {
                printf("Failed to write full payload to config.json (written %zu bytes)\n", written);
                break;
            }

            printf("config.json updated successfully.\n");

            // STEP 2: Prepare response message
            memset(response, 0, sizeof(response));
            snprintf(response, sizeof(response) - 1, "{\"status\":\"success\",\"action\":\"config_updated\"}");

            // STEP 3: Publish response over MQTT
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }

            // STEP 4: Restart MQTT using shell script
            int ret = system("/etc/jffs2/ambicam/ambicam.sh restart_mqtt");
            if (ret != 0) {
                printf("Failed to restart MQTT via shell script, exit code %d\n", ret);
            } else {
                printf("MQTT restarted using ambicam.sh script\n");
            }

            break;
        }
        case 63: {
            // Validate payload
            if (message == NULL || message->payload == NULL || message->payloadlen <= 0) {
                printf("Invalid payload for case 63\n");
                break;
            }

            // Parse JSON payload
            cJSON *root = cJSON_Parse((char *)message->payload);
            if (!root) {
                printf("Failed to parse JSON payload\n");
                break;
            }

            cJSON *nameNode = cJSON_GetObjectItem(root, "Name");
            cJSON *dataNode = cJSON_GetObjectItem(root, "Data");

            if (!cJSON_IsString(nameNode) || !cJSON_IsString(dataNode)) {
                printf("Invalid JSON format: 'Name' or 'Data' missing or not string\n");
                cJSON_Delete(root);
                break;
            }

            const char *targetPath = NULL;

            if (strcmp(nameNode->valuestring, "Https.ca") == 0) {
                targetPath = CA_CERT;
            } else if (strcmp(nameNode->valuestring, "client.crt") == 0) {
                targetPath = CLIENT_CERT;
            } else if (strcmp(nameNode->valuestring, "client.key") == 0) {
                targetPath = CLIENT_KEY;
            } else {
                printf("Unknown certificate name: %s\n", nameNode->valuestring);
                cJSON_Delete(root);
                break;
            }

            // Write the certificate/key data to the appropriate file
            FILE *fp = fopen(targetPath, "w");
            if (fp == NULL) {
                perror("Error opening file for writing");
                cJSON_Delete(root);
                break;
            }

            size_t written = fwrite(dataNode->valuestring, 1, strlen(dataNode->valuestring), fp);
            fclose(fp);

            if (written != strlen(dataNode->valuestring)) {
                printf("Failed to write full payload to file (written %zu bytes)\n", written);
                cJSON_Delete(root);
                break;
            }

            printf("File '%s' updated successfully.\n", targetPath);

            // Prepare and publish success response
            memset(response, 0, sizeof(response));
            snprintf(response, sizeof(response) - 1, "{\"status\":\"success\",\"file\":\"%s\"}", nameNode->valuestring);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish response, return code %d\n", rc);
            } else {
                printf("Published success response to topic: %s\n", publishTopic);
            }

            cJSON_Delete(root);
            break;
        }
        case 64: {
            printf("Handling case 60: Uploading firmware via socket\n");
        
            char* url = (char *)message->payload;
            printf("Received URL: %s\n", url);

            if (access("/tmp/S_Series.tar.gz", F_OK) == 0) {
                printf("Existing file found. Removing /tmp/S_Series.tar.gz...\n");
                system("rm -f /tmp/S_Series.tar.gz");
            }

            char wget_command[512];
            snprintf(wget_command, sizeof(wget_command),
                    "wget --user=prong.arcisai.io --password='Raptor@0' -P /tmp/ %s", url);

            if (system(wget_command) != 0) {
                const char* response = "{\"status\":\"fail\",\"error\":\"Download failed\"}";
                publish_mqtt_message(client, response, atoi(caseValue));
                break;
            }

            printf("File downloaded successfully to /tmp directory\n");

            // ----- Start HTTP Upload -----
            const char *upload_ip = "127.0.0.1";
            const int upload_port = 80;
            const char *file_path = "/tmp/S_Series.tar.gz";  // Use downloaded file
            const char *boundary = "----geckoformboundary9c441ee28da354c5c2458e759391c585";

            char request_header[2048], boundary_start[1024], boundary_end[256], http_response[4096];
            char response[512], publishTopic[256];

            FILE *fp = fopen(file_path, "rb");
            if (!fp) {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"error\":\"File not found\"}");
                goto PUBLISH_RESPONSE;
            }

            fseek(fp, 0, SEEK_END);
            long file_size = ftell(fp);
            rewind(fp);

            snprintf(boundary_start, sizeof(boundary_start),
                    "--%s\r\n"
                    "Content-Disposition: form-data; name=\"Filename\"\r\n\r\n"
                    "%s\r\n"
                    "--%s\r\n"
                    "Content-Disposition: form-data; name=\"Filedata\"; filename=\"%s\"\r\n"
                    "Content-Type: application/octet-stream\r\n\r\n",
                    boundary, file_path, boundary, file_path);

            snprintf(boundary_end, sizeof(boundary_end), "\r\n--%s--\r\n", boundary);

            long total_payload_size = strlen(boundary_start) + file_size + strlen(boundary_end);

            snprintf(request_header, sizeof(request_header),
                    "POST /cgi-bin/upload.cgi HTTP/1.1\r\n"
                    "Host: %s\r\n"
                    "User-Agent: SocketUploader\r\n"
                    "Content-Type: multipart/form-data; boundary=%s\r\n"
                    "Content-Length: %ld\r\n"
                    "Connection: close\r\n\r\n",
                    upload_ip, boundary, total_payload_size);

            int sock = socket(AF_INET, SOCK_STREAM, 0);
            if (sock < 0) {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"error\":\"Socket creation failed\"}");
                fclose(fp);
                goto PUBLISH_RESPONSE;
            }

            struct sockaddr_in server;
            server.sin_family = AF_INET;
            server.sin_port = htons(upload_port);
            inet_pton(AF_INET, upload_ip, &server.sin_addr);

            if (connect(sock, (struct sockaddr *)&server, sizeof(server)) < 0) {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"error\":\"Connect failed\"}");
                close(sock);
                fclose(fp);
                goto PUBLISH_RESPONSE;
            }

            // Send HTTP multipart body
            send(sock, request_header, strlen(request_header), 0);
            send(sock, boundary_start, strlen(boundary_start), 0);

            char buffer[1024];
            size_t read_bytes;
            while ((read_bytes = fread(buffer, 1, sizeof(buffer), fp)) > 0) {
                send(sock, buffer, read_bytes, 0);
            }

            send(sock, boundary_end, strlen(boundary_end), 0);

            int recv_len = recv(sock, http_response, sizeof(http_response) - 1, 0);
            http_response[recv_len > 0 ? recv_len : 0] = '\0';

            fclose(fp);
            close(sock);

            printf("HTTP Response:\n%s\n", http_response);

            if (strstr(http_response, "200 OK")) {
                snprintf(response, sizeof(response), "{\"status\":\"success\",\"message\":\"Firmware uploaded\"}");
            } else {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"message\":\"Upload failed\"}");
            }

            PUBLISH_RESPONSE:
            sanitize_response(response);

            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            snprintf(publishTopic, sizeof(publishTopic), "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));
            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish MQTT message, rc = %d\n", rc);
            } else {
                printf("Published upload result to topic: %s\n", publishTopic);
            }

            break;

        }        
        default:
            printf("Unhandled case %d\n", atoi(caseValue));
            break;
    }
    MQTTClient_freeMessage(&message);
    MQTTClient_free(topicName);
    return 1;
}

void onConnectionLost(void *context, char *cause) {
    printf("Connection lost: %s\n", cause);
    reconnect_and_subscribe();  // Call the reconnect function
}

void reconnect_and_subscribe() {
    int rc;
    printf("Reconnecting process started...\n");
    // Destroy previous client if it exists
    if (client != NULL) {
        printf("Destroying existing client...\n");
        MQTTClient_destroy(&client);
        printf("Client destroyed.\n");
    }

    // Recreate the MQTT client to ensure a clean state
    printf("Creating new MQTT client...\n");
    if (MQTTClient_create(&client, MQTT_HOST, MQTT_CLIENT_ID, MQTTCLIENT_PERSISTENCE_NONE, NULL) != MQTTCLIENT_SUCCESS) {
        printf("Failed to create MQTT client.\n");
        return; // Exit if client creation fails
    }
    printf("MQTT client created.\n");

    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;

    printf("MQTT_TOPIC_RECEIVE: %s\n", MQTT_TOPIC_RECEIVE);
    // Set the callbacks again after client recreation
    MQTTClient_setCallbacks(client, client, onConnectionLost, messageArrived, NULL);
    printf("Callbacks set.\n");

    // Attempt to connect to the MQTT broker
    while ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS) {
        printf("Failed to reconnect, return code %d. Retrying in %d seconds...\n", rc, RECONNECT_INTERVAL);
        sleep(RECONNECT_INTERVAL);  // Wait before retrying
    }
    printf("Successfully reconnected to MQTT broker.\n");

    char subscribeTopic[256];
    sprintf(subscribeTopic, "%s#", MQTT_TOPIC_RECEIVE); // Add '#' wildcard to subscribe to all subtopics
    MQTTClient_subscribe(client, subscribeTopic, 0);

    while (1) {
        handle_case_34();
        sleep(60);  
        handle_case_0();
        sleep(1);  
    }
    
}

int execute_command(const char *command, char *output_buffer, size_t buffer_size) {
    FILE *fp;
    size_t bytes_read;

    // Execute the command
    fp = popen(command, "r");
    if (fp == NULL) {
        return -1;  // Return error code if command execution fails
    }

    // Read the output into the buffer
    bytes_read = fread(output_buffer, 1, buffer_size - 1, fp);
    if (ferror(fp)) {
        pclose(fp);
        return -1;  // Return error code if reading fails
    }

    output_buffer[bytes_read] = '\0';  // Ensure null termination
    pclose(fp);
    return 0;  // Return success
}

void handle_case_34() {
    printf("Entering handle_case_34\n");

    // Send HTTP request
    int http_result = send_http_request("/Netsdk/Vmukti/DeviceInfo", "GET", " ", response, sizeof(response));
    if (http_result != 0) {
        printf("HTTP request failed with code: %d\n", http_result);
        return;
    }

    response[sizeof(response) - 1] = '\0';  // Ensure null-termination
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);  // Sanitize if needed

    // Prepare MQTT message
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = response;
    pubmsg.payloadlen = (int)strlen(response);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    // Publish message
    sprintf(publishTopic, "%s0", MQTT_TOPIC_SEND);
    printf("publishTopic case 0:-%s\n\n\n\n\n\n", publishTopic);
    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }

    printf("Exiting handle_case_0\n");
}

void cameraname_Change(){

    printf("Function Name:- %s\n", __FUNCTION__);

    const char channle[100] = "{\"channelName\": \"ARCIS AI\"}";

    send_http_request("/netsdk/video/encode/channel/101", "PUT", channle, response, sizeof(response));
    response[sizeof(response) - 1] = '\0';  
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);
                
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = response;
    pubmsg.payloadlen = (int)strlen(response);
    pubmsg.qos = 0;
    pubmsg.retained = 0;
    sprintf(publishTopic, "%s19", MQTT_TOPIC_SEND);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }
}

int main() {
    cameraname_Change();
    int rc;
    execute_command("cat /etc/jffs2/BurnUID", NK_SNnumber, sizeof(NK_SNnumber));

    size_t len = strlen(NK_SNnumber);
    if (len > 0 && NK_SNnumber[len - 1] == '\n') {
        NK_SNnumber[len - 1] = '\0';
    }

    printf("%s\n", NK_SNnumber);
    snprintf(MQTT_CLIENT_ID, sizeof(MQTT_CLIENT_ID), "%s", NK_SNnumber);
    snprintf(MQTT_TOPIC_RECEIVE, sizeof(MQTT_TOPIC_RECEIVE), "torque/rx/%s/", NK_SNnumber);
    snprintf(MQTT_TOPIC_SEND, sizeof(MQTT_TOPIC_SEND), "torque/tx/%s/", NK_SNnumber);

    if (load_mqtt_config(STREM_CONFIG) != 0) {
        printf("Failed to load MQTT config. Exiting.\n");
        return EXIT_FAILURE;
    }

    MQTTClient_create(&client, MQTT_HOST, MQTT_CLIENT_ID, MQTTCLIENT_PERSISTENCE_NONE, NULL);
    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;

    MQTTClient_setCallbacks(client, client, onConnectionLost, messageArrived, NULL);

    if ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS) {
        printf("Failed to connect, return code %d\n", rc);
        exit(EXIT_FAILURE);
    }

    char subscribeTopic[256];
    sprintf(subscribeTopic, "%s#", MQTT_TOPIC_RECEIVE);
    MQTTClient_subscribe(client, subscribeTopic, 0);

    //Subscribe to common/global topic
    const char *global_topic = "torque/rx/all/#";
    if (MQTTClient_subscribe(client, global_topic, QOS) != MQTTCLIENT_SUCCESS) {
        printf("Failed to subscribe to global topic: %s\n", global_topic);
    } else {
        printf("Subscribed to global topic: %s\n", global_topic);
    }

    char payload[] = "1"; 
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = payload;
    pubmsg.payloadlen = (int)strlen(payload);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    
    sprintf(publishTopic, "%s1", MQTT_TOPIC_SEND); 
    rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
    }

    printf("Calling handle_case_6()\n");
    handle_case_6();
    printf("Completed handle_case_6()\n");

    sleep(5);

    printf("Calling handle_case_38()\n");
    handle_case_38();
    printf("Completed handle_case_38()\n");

    sleep(5);

    printf("Calling handle_case_39()\n");
    handle_case_39();
    printf("Completed handle_case_39()\n");

    sleep(5);

    printf("Calling handle_case_2()\n");
    handle_case_2();
    printf("Completed handle_case_2()\n");

    sleep(5);

    while (1) {
        handle_case_34();
        sleep(60);  
        handle_case_0();
        sleep(1);  
    }

    MQTTClient_disconnect(client, 10000);
    MQTTClient_destroy(&client);

    return EXIT_SUCCESS;
}
