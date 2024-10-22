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


#define MQTT_HOST "tcp://prong.arcisai.io:1883"
#define SAVE_PATH "/mny/mtd/ipc/ambicam/P2Pambicam_min.ini"
#define STREM_CONFIG "/mny/mtd/ipc/ambicam/config.json"
#define USERNAME "Torque"
#define PASSWORD "Raptor@0"
#define JSON_BUFFER_SIZE 2048
#define RECONNECT_INTERVAL 5 

void reconnect_and_subscribe();
MQTTClient client;
MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;

char MQTT_CLIENT_ID[50];
char MQTT_TOPIC_RECEIVE[50];
char MQTT_TOPIC_SEND[50];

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

     // Check to avoid division by zero or negative values
    if (delta_total == 0) {
        return 0.0;  // No change in total time, return 0 CPU usage
    }


    // Calculate the CPU usage percentage
    float cpu_usage = 100.0 * (1.0 - ((float)delta_idle / (float)delta_total));
    
    return cpu_usage;
}

const char* get_system_info() {
    static char result_buffer[512];  // Increased buffer size to handle larger output
    const char *sd_path = "/mnt/tf";
    struct statvfs sd_stat;

    // Get SD card statistics
    if (statvfs(sd_path, &sd_stat) != 0) {
        perror("Failed to get SD card filesystem statistics");
        return NULL;
    }

    // Calculate SD card usage (sizes in MB)
    unsigned long total_size = (sd_stat.f_blocks * sd_stat.f_frsize) / (1024 * 1024);  // Total size in MB
    unsigned long free_size = (sd_stat.f_bavail * sd_stat.f_frsize) / (1024 * 1024);   // Available size in MB (use f_bavail)
    unsigned long used_size = total_size - free_size;                                  // Used size in MB
    double used_percentage = (100.0 * used_size) / total_size;                         // Used percentage

    // Get CPU usage
    float cpu_usage = get_cpu_usage();
    if (cpu_usage < 0) {
        return NULL;
    }

    // Format the output string with SD card and CPU information
    // snprintf(result_buffer, sizeof(result_buffer), 
    //     "{SD_Card:{ Total: %luMB, Used: %luMB, Free: %luMB ,Used_Percentage: %.2f%% used},\nCPU: %.2f%%}", 
    //     total_size, used_size, free_size, used_percentage, cpu_usage);

    snprintf(result_buffer, sizeof(result_buffer),
        "{SD_Card:{ Total: %luMB, Used: %luMB, Free: %luMB, Used_Percentage: %.2f%%},\nCPU: %.2f%%}",
        total_size, used_size, free_size, used_percentage, cpu_usage);

    return result_buffer;
}

// Load config.json content as a string
const char* load_config() {
    FILE *file = fopen(STREM_CONFIG, "r");
    if (file == NULL) {
        printf("Unable to open config.json\n");
        return NULL;
    }

    fseek(file, 0, SEEK_END);
    long fsize = ftell(file);
    fseek(file, 0, SEEK_SET);

    char *config_data = malloc(fsize + 1);
    if (config_data == NULL) {
        printf("Memory allocation failed\n");
        fclose(file);
        return NULL;
    }

    fread(config_data, 1, fsize, file);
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

    size_t written = fwrite(message->payload, 1, message->payloadlen, file);
    if (written != (size_t)message->payloadlen) {
        printf("Failed to write entire payload to file\n");
    } else {
        printf("Received and saved file: %s\n", path);
    }

    fclose(file);
}

// HTTP request utility functions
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
    if ((status = getaddrinfo("127.0.0.1", "80", &hints, &res)) != 0) {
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

    // Create the HTTP request
    snprintf(request, sizeof(request), "%s %s HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic YWRtaW46\r\nContent-Type: application/json\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n%s", method, url, strlen(body), body);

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

void publish_mqtt_message(MQTTClient client, const char* message, int caseValue) {
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = (void *)message;
    pubmsg.payloadlen = (int)strlen(message);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    char publishTopic[256];
    sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, caseValue);

    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published message to topic: %s\n", publishTopic);
    }
}

int messageArrived(void *context, char *topicName, int topicLen, MQTTClient_message *message) {
 char response[4096];
    char *caseValue = topicName + strlen(MQTT_TOPIC_RECEIVE); // Offset the topic to get the case number
    MQTTClient client = (MQTTClient)context;  // Use the context passed from the main function
    char publishTopic[256];

    // Debugging: print the raw topicName and payload
    printf("Raw topicName: %s\n", topicName);

    // Ensure topicName and payload are properly null-terminated
    if (caseValue && strlen(caseValue) > 0) {
        printf("Received message on %s: %s\n", caseValue, (char *)message->payload);
    } else {
        printf("Error: Unable to parse caseValue from topicName.\n");
    }

    switch (atoi(caseValue)) {
        case 0:
            printf("Handling case 0\n");
            break;
        case 1:
            printf("Handling case 1\n");
            save_file_from_message(SAVE_PATH, message);

            break;
        case 2: {
            printf("Handling case 2\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "GET", "", response, sizeof(response));

            // Ensure the response is properly null-terminated
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
            printf("{Data: not supported in your product}");
            break;
        }
        case 4: {
            printf("Handling case 4\n");
            send_http_request("http://127.0.0.1/netsdk/Network/Interface/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 5: {
            printf("Handling case 5\n");
            send_http_request("http://127.0.0.1/netsdk/Network/Dns", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 6: {
            printf("Handling case 6\n");
            send_http_request("http://127.0.0.1/netsdk/video/input/channel/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 7: {
            printf("Handling case 7\n");
            send_http_request("http://127.0.0.1/netsdk/System/deviceInfo/macAddress", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 8: {
            printf("Handling case 8\n");
            send_http_request("http://127.0.0.1/netsdk/system/deviceinfo", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 9: {
            printf("Handling case 9\n");
            send_http_request("/netsdk/system/time", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 10: {
            printf("Handling case 10\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/motionDetection/channel/1", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 11: {
            printf("Handling case 11\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Alarm", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 12: {
            printf("Handling case 12\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/humanDetect", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 13: {
            printf("Handling case 13\n");
            
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 14:{
            printf("Handling case 14\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 15: {
            printf("Handling case 15\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 16: {
            printf("Handling case 16\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 17: {
            printf("Handling case 17\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 18: {
            printf("Handling case 18\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 19: {
            printf("Handling case 19\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 20:{
            printf("Handling case 20\n");
            send_http_request("http://127.0.0.1//netsdk/video/input/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 21:{
            printf("Handling case 21\n");
            send_http_request("http://127.0.0.1/netsdk/image", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 22:{
            printf("Handling case 22\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 23:{
            printf("Handling case 23\n");
            send_http_request("http://127.0.0.1/netsdk/system/time/ntp", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 24:{
            printf("Handling case 24\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/motionDetection/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 25:{
            printf("Handling case 25\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Alarm", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            break;}
        case 26:{
            printf("Handling case 26\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("{Data: not supported in your product}");
            break;}
        case 27:{
            printf("Handling case 27\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/humanDetect", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 28:{
            printf("Handling case 28\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("{Data: not supported in your product}");
            break;}
        case 29:{
            printf("Handling case 29\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("{Data: not supported in your product}");
            break;}
        case 30:{
            printf("Handling case 30\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 31:{
            printf("Handling case 31\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 32: {
            printf("Handling case 32\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 33:{
            printf("Handling case 33\n");
            char *response2="{Data: not supported in your product}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 34:{
            printf("Handling case 27\n");
            send_http_request("/Netsdk/Vmukti/DeviceInfo", "GET", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 35: {
            printf("Handling case 35\n");

            // Load the config.json content
            const char* response2 = load_config();
            if (response2 == NULL) {
                printf("Failed to load config.json\n");
                break;  // Exit case if the config couldn't be loaded
            }

            // Prepare the MQTT message with the loaded config data
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = (void*)response2;  // Use the config content as payload
            pubmsg.payloadlen = (int)strlen(response2);  // Set payload length
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the config.json content to the MQTT topic
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published config.json content to topic: %s\n", publishTopic);
            }

            // Free the memory allocated for config data
            // free((void*)response2);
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

            // Remove existing file if it exists
            if (access("/tmp/ambicam.tar.gz", F_OK) == 0) {
                printf("Existing file found. Removing /tmp/ambicam.tar.gz...\n");
                system("rm -f /tmp/ambicam.tar.gz");
            }

            // Download the new file
            char wget_command[512];
            snprintf(wget_command, sizeof(wget_command), "wget -P /tmp/ %s", url);
            if (system(wget_command) != 0) {
                const char* response = "Download failed";
                publish_mqtt_message(client, response, caseValueInt);
                break;
            }
            printf("File downloaded successfully to /tmp directory\n");

            publish_mqtt_message(client, "Download successful", caseValueInt);

            printf("Creating and executing shell script...\n");
            
            // Create the shell script file
            FILE *script_file = fopen("/tmp/OTA.sh", "w");
            if (script_file == NULL) {
                printf("Failed to create shell script file.\n");
                publish_mqtt_message(client, "Shell script creation failed", caseValueInt);
                break;
            }

            // Write the shell script content to the file
            fprintf(script_file, 
                "cd /tmp && "
                "tar -xvf /tmp/ambicam.tar.gz > /tmp/tar_output.log 2>&1 && "
                "sleep 3 && "
                "echo 'Checking contents of /tmp after extraction:' && "
                "ls -l /tmp && "
                "if [ -d /tmp/vspl ]; then "
                "    echo 'Rename directories' && "
                "    mv /tmp/vspl /tmp/ambicam && "
                "    echo 'Remove existing ambicam directory from SD card if it exists' && "
                "    rm -rf /mnt/tf/ambicam && "
                "    echo 'Move current firmware into SD card' && "
                "    if [ -d /mny/mtd/ipc/ambicam ]; then "
                "        mv /mny/mtd/ipc/ambicam /mnt/tf/; "
                "    fi; "
                "    echo 'New firmware copy!' && "
                "    mv /tmp/ambicam /mny/mtd/ipc/ && "
                "    cd /mny/mtd/ipc/ambicam && "
                "    chmod +x * && "
                "    mv /mny/mtd/ipc/ambicam/ambicam.sh /mny/mtd/ipc/; "
                "else "
                "    echo 'Error: /tmp/vspl directory not found!' >> /tmp/tar_output.log; "
                "    exit 1; "
                "fi");

            
            fclose(script_file);

            // Make the script executable
            if (system("chmod +x /tmp/OTA.sh") != 0) {
                printf("Failed to make shell script executable.\n");
                publish_mqtt_message(client, "Shell script chmod failed", caseValueInt);
                break;
            }

            // Execute the shell script
            if (system("/tmp/OTA.sh") != 0) {
                publish_mqtt_message(client, "Shell script execution failed", caseValueInt);
                break;
            }
            
            printf("Shell script executed successfully.\n");

            // Reboot the system
            printf("Rebooting the system...\n");
            if (system("reboot") != 0) {
                publish_mqtt_message(client, "Reboot failed", caseValueInt);
            }

            break;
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

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 39: {
            printf("Handling case 39\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 40: {
            printf("Handling case 40\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "PUT", "", response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Print the JSON formatted response (no need to wrap it again)
            printf("JSON Response: %s\n", response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            char publishTopic[256];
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
        case 41:{
            FILE *fp;
            #define BUFFER_SIZE 1024
            char buffer[BUFFER_SIZE];

            // Ping command to send 5 packets to the server
            char *ping_cmd = "ping -c 5 143.244.139.222";

            // Open a pipe to the ping command for reading output
            fp = popen(ping_cmd, "r");
            if (fp == NULL) {
                perror("Error opening pipe");
                return 1;
            }

            // Initialize an empty string for storing the ping result in t  he buffer
            char ping_result[BUFFER_SIZE * 10] = {0}; // Adjust size if needed

            // Read the output of the ping command line by line
            while (fgets(buffer, BUFFER_SIZE, fp) != NULL) {
                // Store the result in the ping_result buffer
                strncat(ping_result, buffer, sizeof(ping_result) - strlen(ping_result) - 1);
            }

            // Close the pipe
            pclose(fp);

            // Print the buffer contents (ping result)
            printf("Ping output:\n%s", ping_result);
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = ping_cmd;
            pubmsg.payloadlen = (int)strlen(ping_cmd);
            pubmsg.qos= 0;
            pubmsg.retained=0;
            char publishTopic[256];
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));
            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc!= MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published ping output to topic: %s\n", publishTopic);
            }
            break;
        }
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

// Function to reconnect and subscribe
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
        // Let the client loop to process MQTT messages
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

int main(int argc, char *argv[]) {
    int rc;
    char NK_SNnumber[20];
    if (execute_command("NK_SNnumber get", NK_SNnumber, sizeof(NK_SNnumber)) != 0) {
        printf("Failed to execute command to get NK_SNnumber\n");
        return EXIT_FAILURE;
    }
    snprintf(MQTT_CLIENT_ID, sizeof(MQTT_CLIENT_ID), "%s",NK_SNnumber);
    printf("MQTT_CLIENT_ID: %s\n",MQTT_CLIENT_ID);
    snprintf(MQTT_TOPIC_RECEIVE, sizeof(MQTT_TOPIC_RECEIVE), "torque/rx/%s/",NK_SNnumber);
    printf("MQTT_TOPIC_RECEIVE: %s\n", MQTT_TOPIC_RECEIVE);
    snprintf(MQTT_TOPIC_SEND, sizeof(MQTT_TOPIC_SEND), "torque/tx/%s/", NK_SNnumber);
    printf("MQTT_TOPIC_SEND: %s\n", MQTT_TOPIC_SEND);
    
    MQTTClient_create(&client, MQTT_HOST, MQTT_CLIENT_ID, MQTTCLIENT_PERSISTENCE_NONE, NULL);

    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;

    
    // Pass the client object as the context to use it in messageArrived callback
    MQTTClient_setCallbacks(client, client, onConnectionLost, messageArrived, NULL);
    if ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS) {
        printf("Failed to connect, return code %d\n", rc);
        exit(EXIT_FAILURE);
    }

    char subscribeTopic[256];
    sprintf(subscribeTopic, "%s#", MQTT_TOPIC_RECEIVE); // Add '#' wildcard to subscribe to all subtopics
    MQTTClient_subscribe(client, subscribeTopic, 0);

    // Prepare the message to trigger case 1
    char payload[] = "1"; // Trigger case 1
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = payload;
    pubmsg.payloadlen = (int)strlen(payload);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    // Publish the message to the send topic
    char publishTopic[256];
    sprintf(publishTopic, "%s1", MQTT_TOPIC_SEND); // Append 1 to the send topic

    printf("pubmsg.payload: %s", (char *)pubmsg.payload);

    rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
    }


    while (1) {
        // Let the client loop to process MQTT messages
        sleep(1);
    }

    MQTTClient_disconnect(client, 10000);
    MQTTClient_destroy(&client);

    return EXIT_SUCCESS;
}

