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
#include <pthread.h>    
#include "cJSON.h" 

#include <sys/types.h>  
#include <sys/wait.h>   

#include <openssl/ssl.h>
#include <openssl/err.h>

#define MQTT_HOST "ssl://provisioningbackup.vmukti.com:8883"
#define MQTT_HOST_BACKUP "ssl://provisioning.vmukti.com:8883"
#define SAVE_PATH "P2Pambicam_min.ini"
#define STREM_CONFIG "config.json"
#define USERNAME "Torque"
#define PASSWORD "Raptor@0"
#define JSON_BUFFER_SIZE 2048
#define BUFFER_SIZE 4096
#define RECONNECT_INTERVAL 5 
#define TIMEOUT 10000L
#define QOS 0

// Paths to SSL certificate files
// #define CA_CERT         "/mny/mtd/ipc/ambicam/vmukti.pem"      
// #define CLIENT_CERT     "/mny/mtd/ipc/ambicam/vmukti.crt" 
// #define CLIENT_KEY      "/mny/mtd/ipc/ambicam/vmukti.key"  

#define CA_CERT         "vmukti.pem"      
#define CLIENT_CERT     "vmukti.crt" 
#define CLIENT_KEY      "vmukti.key"  

void reconnect_and_subscribe();
int send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size);
void handle_case_0(); 
int P2Pconfig_file(const char *NK_SNnumber); 

MQTTClient client;
MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
MQTTClient_SSLOptions ssl_opts = MQTTClient_SSLOptions_initializer;
pthread_mutex_t cpu_mutex = PTHREAD_MUTEX_INITIALIZER;

char MQTT_CLIENT_ID[50];
char MQTT_TOPIC_RECEIVE[50];
char MQTT_TOPIC_SEND[50];
char publishTopic[256];
int inifile_COUNT = 0;  
char response[8192];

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

float get_cpu_usage() {
    pthread_mutex_lock(&cpu_mutex);  // Protect shared variables
    FILE *fp;
    char buffer[256];
    unsigned long user, nice, system, idle, iowait, irq, softirq, steal;
    static unsigned long prev_idle = 0, prev_total = 0;
    
    fp = fopen("/proc/stat", "r");
    if (fp == NULL) {
        perror("Failed to open /proc/stat");
        pthread_mutex_unlock(&cpu_mutex);
        return -1;
    }
    
    if (fgets(buffer, sizeof(buffer), fp) == NULL) {
        perror("Failed to read CPU data");
        fclose(fp);
        pthread_mutex_unlock(&cpu_mutex);
        return -1;
    }
    fclose(fp);

    sscanf(buffer, "cpu %lu %lu %lu %lu %lu %lu %lu %lu", 
           &user, &nice, &system, &idle, &iowait, &irq, &softirq, &steal);

    unsigned long idle_time = idle + iowait;
    unsigned long total_time = user + nice + system + idle + iowait + irq + softirq + steal;

    float cpu_usage = (1.0f - (float)(idle_time - prev_idle) / (total_time - prev_total)) * 100.0;
    
    prev_idle = idle_time;
    prev_total = total_time;
    
    pthread_mutex_unlock(&cpu_mutex);
    return cpu_usage;
}

const char* get_system_info() {
    static char result_buffer[512];  // Buffer for storing the JSON output
    const char *sd_path = "/mnt/tf";
    struct statvfs sd_stat;
    unsigned long total_size = 0, free_size = 0, used_size = 0;
    double used_percentage = 0.0;
    int sd_card_available = 1; // Flag to indicate SD card presence

    // Get SD card statistics
    if (statvfs(sd_path, &sd_stat) != 0) {
        perror("Failed to get SD card filesystem statistics");
        sd_card_available = 0;  // No SD card found
    } else {
        // Calculate SD card usage (sizes in MB)
        total_size = (sd_stat.f_blocks * sd_stat.f_frsize) / (1024 * 1024);  // Total size in MB
        free_size = (sd_stat.f_bavail * sd_stat.f_frsize) / (1024 * 1024);   // Available size in MB
        used_size = total_size - free_size;                                  // Used size in MB
        used_percentage = (total_size > 0) ? (100.0 * used_size) / total_size : 0;
    }

    // Get CPU usage
    float cpu_usage = get_cpu_usage();
    if (cpu_usage < 0) {
        return NULL;
    }

    // Create a cJSON object for system information
    cJSON *root_obj = cJSON_CreateObject();

    // Add SD_Card information only if SD card is available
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

void sanitize_response(char *response) 
{
    size_t len = strlen(response);
    for (size_t i = 0; i < len; i++) 
    {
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

void send_http_request_case40(const char *ip, int port, const char *url, const char *method, const char *data) {
    int sockfd;
    struct sockaddr_in server_addr;
    char request[BUFFER_SIZE], response[BUFFER_SIZE];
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

int send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size) {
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
    int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published JSON response to topic: %s\n", publishTopic);
    }

}

int messageArrived(void *context, char *topicName, int topicLen, MQTTClient_message *message) {
    char *caseValue = topicName + strlen(MQTT_TOPIC_RECEIVE); // Offset the topic to get the case number
    MQTTClient client = (MQTTClient)context;  // Use the context passed from the main function
    
    // Debugging: print the raw topicName and payload
    printf("Raw topicName: %s\n", topicName);

    // Ensure topicName and payload are properly null-terminated
    if (caseValue && strlen(caseValue) > 0) {
        printf("Received message on %s: %s\n", caseValue, (char *)message->payload);
    } else {
        printf("Error: Unable to parse caseValue from topicName.\n");
    }

    switch (atoi(caseValue)) {
        case 0: {
            printf("Handling case 0\n");

            // Determine the current status from the message payload
            const char *current_status = strstr((char *)message->payload, "status: online") ? "online" : "offline";
            printf("current_status: %s\n", current_status);

            static char *last_status = NULL; // Track the last known status

            if (last_status == NULL || strcmp(last_status, current_status) != 0) {
                // Update the last known status
                free(last_status);
                last_status = strdup(current_status);

                if (strcmp(current_status, "offline") == 0) {
                    printf("Status changed to offline. Killing P2Pambicam process...\n");

                    char pid[32];  // Buffer to store the PID

                    // First, get the PID of the process using popen()
                    FILE *fp = popen("pidof P2Pambicam", "r");
                    if (fp == NULL) {
                        perror("Failed to run pidof command");
                    } else {
                        // Read the PID from the command output
                        if (fgets(pid, sizeof(pid), fp) != NULL) {
                            // Remove trailing newline character if any
                            pid[strcspn(pid, "\n")] = 0;

                            printf("Found P2Pambicam PID: %s\n", pid);

                            // Now create the kill command and execute it
                            char command[64];
                            snprintf(command, sizeof(command), "kill -9 %s", pid);
                            printf("Executing command: %s\n", command);

                            int ret = system(command);
                            if (ret == -1) {
                                perror("Error executing kill command");
                            } else if (WIFEXITED(ret) && WEXITSTATUS(ret) != 0) {
                                printf("Kill command exited with non-zero status: %d\n", WEXITSTATUS(ret));
                            } else {
                                printf("P2Pambicam process killed successfully.\n");
                            }
                        } else {
                            printf("No P2Pambicam process found to kill.\n");
                        }
                        // Close the file pointer from popen
                        pclose(fp);
                    }

                    // Sleep for 3 seconds before restarting the process
                    printf("Sleeping for 3 seconds...\n");
                    sleep(3);

                    // Restart the P2Pambicam process
                    printf("Restarting P2Pambicam process...\n");
                    char command[256];
                    snprintf(command, sizeof(command), "/mny/mtd/ipc/ambicam/P2Pambicam -c /mny/mtd/ipc/ambicam/P2Pambicam_min.ini -f -d 7 &");

                    sleep (10);
                    int ret = system(command);
                    if (ret == -1) {
                        perror("Error executing restart command");
                    } else if (WIFEXITED(ret) && WEXITSTATUS(ret) != 0) {
                        printf("Restart command exited with non-zero status: %d\n", WEXITSTATUS(ret));
                    } else {
                        printf("P2Pambicam process restarted successfully.\n");
                    }
                } else {
                    // If the status is online, ensure the process is running
                    printf("Status changed to online. Running P2Pambicam process...\n");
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
                //P2Pambicam process kill because new P2Pambicam_min.ini get! function name P2P_Restart();
                P2P_Restart();
                // Wait for P2Pambicam to restart
                printf("Wait for P2Pambicam to restart!\nmax count :-%d\n",inifile_COUNT);
            }
            break;
        }
        case 2: {
            printf("Handling case 2\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "GET", "", response, sizeof(response));

            // Ensure the response is properly null-terminated
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

        
            sanitize_response(response);

           
            printf("JSON Response: %s\n", response);

            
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
        case 4: {
            printf("Handling case 4\n");
            send_http_request("http://127.0.0.1/netsdk/Network/Interface/1", "GET", "", response, sizeof(response));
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
        case 5: {
            printf("Handling case 5\n");
            send_http_request("http://127.0.0.1/netsdk/Network/Dns", "GET", "", response, sizeof(response));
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
        case 6: {
            printf("Handling case 6\n");
            send_http_request("http://127.0.0.1/netsdk/video/input/channel/1", "GET", "", response, sizeof(response));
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
        case 7: {
            printf("Handling case 7\n");
            send_http_request("http://127.0.0.1/netsdk/System/deviceInfo/macAddress", "GET", "", response, sizeof(response));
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
        case 8: {
            printf("Handling case 8\n");
            send_http_request("http://127.0.0.1/netsdk/system/deviceinfo", "GET", "", response, sizeof(response));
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
        case 9: {
            printf("Handling case 9\n");
            send_http_request("/netsdk/system/time", "GET", "", response, sizeof(response));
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
        case 10: {
            printf("Handling case 10\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/motionDetection/channel/1", "GET", "", response, sizeof(response));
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
        case 11: {
            printf("Handling case 11\n");
            send_http_request("http://127.0.0.1/NetSdk/V2/Alarm", "GET", "", response, sizeof(response));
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
        case 12: {
            printf("Handling case 12\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/humanDetect", "GET", "", response, sizeof(response));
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
        case 13: {
            printf("Handling case 13\n");
            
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
        case 14:{
            printf("Handling case 14\n");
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
        case 15: {
            printf("Handling case 15\n");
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
        case 16: {
            printf("Handling case 16\n");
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
        case 17: {
            printf("Handling case 17\n");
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
        case 18: {
            printf("Handling case 18\n");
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
        case 19: {
            printf("Handling case 19\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 20:{
            printf("Handling case 20\n");
            send_http_request("http://127.0.0.1//netsdk/video/input/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 21:{
            printf("Handling case 21\n");
            send_http_request("http://127.0.0.1/netsdk/image", "PUT", (char *)message->payload, response, sizeof(response));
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
            send_http_request("http://127.0.0.1/netsdk/system/time/ntp", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 24:{
            printf("Handling case 24\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/motionDetection/channel/1", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 25:{
            printf("Handling case 25\n");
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
        case 26:{
            printf("Handling case 26\n");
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
        case 27:{
            printf("Handling case 27\n");
            send_http_request("http://127.0.0.1/NetSDK/Video/humanDetect", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 28:{
            printf("Handling case 28\n");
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
        case 29:{
            printf("Handling case 29\n");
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
        case 30:{
            printf("Handling case 30\n");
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
        case 31:{
            printf("Handling case 31\n");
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
        case 32: {
            printf("Handling case 32\n");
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
        case 33:{
            printf("Handling case 33\n");
            char *response2 = "{\"Data\": \"not supported in your product\"}";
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
        case 34:{
            printf("Handling case 27\n");
            send_http_request("/Netsdk/Vmukti/DeviceInfo", "GET", (char *)message->payload, response, sizeof(response));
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

            if (access("/tmp/ambicam.tar.gz", F_OK) == 0) {
                printf("Existing file found. Removing /tmp/ambicam.tar.gz...\n");
                system("rm -f /tmp/ambicam.tar.gz");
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
        case 39: {
            printf("Handling case 39\n");
            send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));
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
            send_http_request("http://127.0.0.1/netsdk/system/operation/reboot", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 42:{
            printf("Handling case 42\n");
            send_http_request("http://127.0.0.1/netsdk/audio/encode/channel/101", "GET", (char *)message->payload, response, sizeof(response));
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
        case 43:{
            printf("Handling case 43\n");
            send_http_request("http://127.0.0.1/netsdk/audio/encode/channel/101", "PUT", (char *)message->payload, response, sizeof(response));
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
        case 44: {
            printf("Handling case 44\n");  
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
        case 45: {
            printf("Handling case 45\n");  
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
        case 46: {
            printf("Handling case 46\n");  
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
        case 47: {
            printf("Handling case 47\n");  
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
        case 48: {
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

            char *response2 = "{\"Data\": \"User creat successfully!\"}";

            int httpResult = send_http_request(url, "GET", (char *)message->payload, response, sizeof(response));
            if (httpResult != 0) {
                fprintf(stderr, "HTTP request failed\n");
                break;
            }

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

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

            char *response2 = "{\"Data\": \"User Deleted Successfully!\"}";

            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            sanitize_response(response);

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

            break;
        }
        case 51:{
            printf("Handling case 51\n");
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
            break;
        }
        case 52: {
            printf("Handling case 52\n");  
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
        case 53: {
            printf("Handling case 53\n");  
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
        case 54: {
            printf("Handling case 54\n");  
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
        case 55: {
            printf("Handling case 55\n");  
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
        case 56: {
            static FILE *audio_file = NULL;  
            static size_t total_bytes_written = 0;

            if (!audio_file) {
                audio_file = fopen("/mny/mtd/ipc/ambicam/received_audio.wav", "wb");            
                if (!audio_file) {
                    perror("Failed to open audio file for writing");            
                    break;            
                }            
                printf("Audio file opened for writing: received_audio.wav\n");
            }            
            
            printf("Handling case 56: Writing audio chunk to file\n");            
            
            size_t bytes_written = fwrite(message->payload, 1, message->payloadlen, audio_file);
            if (bytes_written != message->payloadlen) {
                perror("Failed to write complete chunk to file");
                fclose(audio_file);
                audio_file = NULL;  
                break;
            }

            total_bytes_written += bytes_written;
            printf("Wrote %zu bytes to audio file, total: %zu bytes\n", bytes_written, total_bytes_written);

            printf("audio recevice!\n\n\n\n\n\n");
            if (strcmp((char *)message->payload, "Streamend") == 0) {
                fclose(audio_file);
                audio_file = NULL;
                printf("Audio stream ended due to zero-length payload. File closed.\n");

                const char *command = "/mny/mtd/ipc/ambicam/VSPL_TWOWAYTALK";
                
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
            break;
        }
        case 57: {         
            //copy the buzzer sound in to the received_audio.wav
            system("cp /mny/mtd/ipc/ambicam/alarm.wav /mny/mtd/ipc/ambicam/received_audio.wav");
            //create audio commnad!
            const char *command = "/mny/mtd/ipc/ambicam/VSPL_TWOWAYTALK"; 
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
        case 60: {
            printf("Handling case 60: Uploading firmware via socket\n");
        
            const char *upload_ip = "127.0.0.1";
            const int upload_port = 80;
            const char *file_path = "IPC-VMUKTI_20241015_ETSV822_4_2_4_16_r_test01(2).rom";
            const char *boundary = "----geckoformboundary9c441ee28da354c5c2458e759391c585";
        
            // HTTP request buffers
            char request_header[2048], boundary_start[1024], boundary_end[256], http_response[4096];
        
            FILE *fp = fopen(file_path, "rb");
            if (!fp) {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"error\":\"File not found\"}");
                goto PUBLISH_RESPONSE;
            }
        
            // Get file size
            fseek(fp, 0, SEEK_END);
            long file_size = ftell(fp);
            rewind(fp);
        
            // Create multipart headers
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
        
            // Create socket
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
        
            // Send HTTP request parts
            send(sock, request_header, strlen(request_header), 0);
            send(sock, boundary_start, strlen(boundary_start), 0);
        
            // Send file data
            char buffer[1024];
            size_t read_bytes;
            while ((read_bytes = fread(buffer, 1, sizeof(buffer), fp)) > 0) {
                send(sock, buffer, read_bytes, 0);
            }
        
            // Send closing boundary
            send(sock, boundary_end, strlen(boundary_end), 0);
        
            // Receive response
            int recv_len = recv(sock, http_response, sizeof(http_response) - 1, 0);
            http_response[recv_len > 0 ? recv_len : 0] = '\0';
        
            fclose(fp);
            close(sock);
        
            printf("HTTP Response:\n%s\n", http_response);
        
            // Build MQTT response
            if (strstr(http_response, "200 OK")) {
                snprintf(response, sizeof(response), "{\"status\":\"success\",\"message\":\"Firmware uploaded\"}");
            } else {
                snprintf(response, sizeof(response), "{\"status\":\"fail\",\"message\":\"Upload failed\"}");
            }
        
        PUBLISH_RESPONSE:
            // Publish result to MQTT
            sanitize_response(response);  // optional: clean JSON if needed
        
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
    printf("%d\n",__LINE__);
    ssl_opts.trustStore = CA_CERT;   
    ssl_opts.keyStore = CLIENT_CERT;    
    ssl_opts.privateKey = CLIENT_KEY;   
    ssl_opts.verify = 1;
    ssl_opts.sslVersion = MQTT_SSL_VERSION_DEFAULT; 
    ssl_opts.enableServerCertAuth = 1;
    
    
    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;
    conn_opts.ssl = &ssl_opts; 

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
    MQTTClient_subscribe(client, subscribeTopic, QOS);

    while (1) {
        handle_case_34();
        sleep(60);  // Keep-alive interval
        handle_case_0();  // Perform regular task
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

int P2Pconfig_file(const char *NK_SNnumber){
    const char *string_1 = NK_SNnumber;
    char string_2[20];
    int found_1 = 0, found_2 = 0 ;
    sprintf(string_2,"RTSP-%s",NK_SNnumber);
    printf("string_2 :- %s \n",string_2);
    FILE *File = fopen(SAVE_PATH ,"r");
    if (File == NULL){
        printf("Failed to open config file\n");
        return -1;
    }
    char line[100];
    while (fgets(line, sizeof(line), File)!= NULL) {
        if(strstr(line,string_1)!=NULL){
            found_1 = 1;
        }
        if(fgets(line,sizeof(line),File) != NULL){
            found_2 =1;
        }
        if(found_1 && found_2){
            return 1; //return 1 when string match!
        }
    }
    fclose(File);

    return 0;//return 0 when string not match!
}

void cameraname_Change(){

    printf("Function Name:- %s\n", __FUNCTION__);

    const char channle[100] = "{\"channelName\": \"ARCIS AI\"}";

    send_http_request("/netsdk/video/encode/channel/101", "PUT", channle, response, sizeof(response));
    response[sizeof(response) - 1] = '\0';  
    printf("Raw HTTP Response: %s\n", response);

    sanitize_response(response);
                
}

#if 0
int main() {
    int rc;
    pthread_t keep_alive_tid;  
    char NK_SNnumber[20];

    if (execute_command("NK_SNnumber get", NK_SNnumber, sizeof(NK_SNnumber)) != 0) {
        printf("Failed to execute command to get NK_SNnumber\n");
        return EXIT_FAILURE;
    }

    size_t len = strlen(NK_SNnumber);
    if (len > 0 && NK_SNnumber[len - 1] == '\n') {
        NK_SNnumber[len - 1] = '\0';
    }

    snprintf(MQTT_CLIENT_ID, sizeof(MQTT_CLIENT_ID), "%s", NK_SNnumber);
    printf("MQTT_CLIENT_ID: %s\n", MQTT_CLIENT_ID);
    snprintf(MQTT_TOPIC_RECEIVE, sizeof(MQTT_TOPIC_RECEIVE), "torque/rx/%s/", NK_SNnumber);
    printf("MQTT_TOPIC_RECEIVE: %s\n", MQTT_TOPIC_RECEIVE);
    snprintf(MQTT_TOPIC_SEND, sizeof(MQTT_TOPIC_SEND), "torque/tx/%s/", NK_SNnumber);
    printf("MQTT_TOPIC_SEND: %s\n", MQTT_TOPIC_SEND);

    MQTTClient_create(&client, MQTT_HOST, MQTT_CLIENT_ID, MQTTCLIENT_PERSISTENCE_NONE, NULL);
   
    ssl_opts.trustStore = CA_CERT;   
    ssl_opts.keyStore = CLIENT_CERT;    
    ssl_opts.privateKey = CLIENT_KEY;   
    ssl_opts.verify = 1;
    ssl_opts.sslVersion = MQTT_SSL_VERSION_DEFAULT; 
    ssl_opts.enableServerCertAuth = 1;

    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;
    conn_opts.ssl = &ssl_opts; 

    MQTTClient_setCallbacks(client, client, onConnectionLost, messageArrived, NULL);

    if ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS) {
        printf("Failed to connect, return code %d\n", rc);
        MQTTClient_destroy(&client);
        return EXIT_FAILURE;
    }
    printf("Connected to MQTT broker at %s\n", MQTT_HOST);

    char subscribeTopic[256];
    snprintf(subscribeTopic, sizeof(subscribeTopic), "%s#", MQTT_TOPIC_RECEIVE);  
    if (MQTTClient_subscribe(client, subscribeTopic, QOS) != MQTTCLIENT_SUCCESS) {
        printf("Failed to subscribe to topic: %s\n", subscribeTopic);
    }

    // if (pthread_create(&keep_alive_tid, NULL, keep_alive_thread, NULL) != 0) {
    //     perror("Failed to create keep-alive thread");
    //     return EXIT_FAILURE;
    // }

    //if (P2Pconfig_file(NK_SNnumber) == 0) {
        char payload[] = "1";  
        MQTTClient_message pubmsg = MQTTClient_message_initializer;
        pubmsg.payload = payload;
        pubmsg.payloadlen = (int)strlen(payload);
        pubmsg.qos = QOS;
        pubmsg.retained = 0;

        snprintf(publishTopic, sizeof(publishTopic), "%s1", MQTT_TOPIC_SEND);  
        printf("Publishing message: %s to topic: %s\n", payload, publishTopic);

        rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
        if (rc != MQTTCLIENT_SUCCESS) {
            printf("Failed to publish message, return code %d\n", rc);
        } else {
            printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
        }
    // } else {
    //     printf("\n\nFile content is correct! No need to request a new .ini file from broker.\n\n");
    // }

    cameraname_Change();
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


    // Join the keep-alive thread to allow cleanup if the main program exits
    //pthread_join(keep_alive_tid, NULL);
     while (1) {
        handle_case_34();
        sleep(60);  // Keep-alive interval
        handle_case_0();  // Perform regular task
        sleep(1); 
    }

    printf("Disconnecting...\n");
    MQTTClient_disconnect(client, TIMEOUT);
    MQTTClient_destroy(&client);

    return EXIT_SUCCESS;
}
#endif 

#if 1 //VSPL
     
void get_ini_files(void)
{
	// Subscribe to topic
    char subscribeTopic[256];
    snprintf(subscribeTopic, sizeof(subscribeTopic), "%s#", MQTT_TOPIC_RECEIVE);
    MQTTClient_subscribe(client, subscribeTopic, 0);

        char payload[] = "1";
        MQTTClient_message pubmsg = MQTTClient_message_initializer;
        pubmsg.payload = payload;
        pubmsg.payloadlen = (int)strlen(payload);
        pubmsg.qos = QOS;
        pubmsg.retained = 0;

        snprintf(publishTopic, sizeof(publishTopic), "%s1", MQTT_TOPIC_SEND);
        printf("Publishing message: %s to topic: %s\n", payload, publishTopic);
        int rc;
        rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
        if (rc != MQTTCLIENT_SUCCESS) {
            printf("Failed to publish message, return code %d\n", rc);
        } else {
            printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
        }
}

int connect_to_broker(const char *broker_uri) {
    int rc;

    MQTTClient_destroy(&client);  // cleanup if already exists
    MQTTClient_create(&client, broker_uri, MQTT_CLIENT_ID, MQTTCLIENT_PERSISTENCE_NONE, NULL);

    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;
    conn_opts.keepAliveInterval = 60;
    conn_opts.cleansession = 1;
    conn_opts.ssl = &ssl_opts;

    MQTTClient_setCallbacks(client, client, onConnectionLost, messageArrived, NULL);

    rc = MQTTClient_connect(client, &conn_opts);
    return rc;
}

int main(void){

    int rc, attempts = 0;
    int using_backup = 0;

    // Prepare SSL options
    ssl_opts.trustStore = CA_CERT;
    ssl_opts.keyStore = CLIENT_CERT;
    ssl_opts.privateKey = CLIENT_KEY;
    ssl_opts.enableServerCertAuth = 1;
    ssl_opts.verify = 1;
    ssl_opts.sslVersion = MQTT_SSL_VERSION_DEFAULT;

    cameraname_Change();

    // Read UID (already in your code)
    execute_command("NK_SNnumber get", MQTT_CLIENT_ID, sizeof(MQTT_CLIENT_ID));
    size_t len = strlen(MQTT_CLIENT_ID);
    if (len > 0 && MQTT_CLIENT_ID[len - 1] == '\n') {
        MQTT_CLIENT_ID[len - 1] = '\0';
    }

    snprintf(MQTT_TOPIC_RECEIVE, sizeof(MQTT_TOPIC_RECEIVE), "torque/rx/%s/", MQTT_CLIENT_ID);
    snprintf(MQTT_TOPIC_SEND, sizeof(MQTT_TOPIC_SEND), "torque/tx/%s/", MQTT_CLIENT_ID);

   int connected = 0;   // flag
    attempts = 0;


	while (!connected) {
        // ---------------- TRY MAIN ----------------
        attempts = 0;
        while (attempts < 3 && !connected) {
            rc = connect_to_broker(MQTT_HOST);
            if (rc == MQTTCLIENT_SUCCESS) {
                printf(" Connected to MAIN broker: %s\n", MQTT_HOST);
                using_backup = 0;
                connected = 1;
                break;
            }
            printf(" MAIN broker failed (%d), retrying... (%d/3)\n", rc, attempts + 1);
            attempts++;
            sleep(1);
        }

        // ---------------- TRY BACKUP ----------------
        attempts = 0;
        while (attempts < 3 && !connected) {
            rc = connect_to_broker(MQTT_HOST_BACKUP);
            if (rc == MQTTCLIENT_SUCCESS) {
                printf(" Connected to BACKUP broker: %s\n", MQTT_HOST_BACKUP);
                using_backup = 1;
                connected = 1;
                break;
            }
            printf(" BACKUP broker failed (%d), retrying... (%d/3)\n", rc, attempts + 1);
            attempts++;
            sleep(1);
        }

	}

    #if 0
        // ---------- CONNECT TO MAIN BROKER (retry 3 times) ----------
        while (attempts < 3) {
            rc = connect_to_broker(MQTT_HOST);
            if (rc == MQTTCLIENT_SUCCESS) {
                printf("Connected to MAIN broker: %s\n", MQTT_HOST);
                break;
                using_backup = 0;
            }
            printf("Main broker connection failed (%d), retrying...\n", rc);
            attempts++;
            sleep(3);
        }

        // ---------- FALLBACK TO BACKUP (retry 3 times) ----------
    if (rc != MQTTCLIENT_SUCCESS) {
        attempts = 0;
        while (attempts < 3) {
            rc = connect_to_broker(MQTT_HOST_BACKUP);
            if (rc == MQTTCLIENT_SUCCESS) {
                printf("Connected to BACKUP broker: %s\n", MQTT_HOST_BACKUP);
                using_backup = 1;   
                break;
            }
            printf("Backup broker connection failed (%d), retrying... (%d/3)\n", rc, attempts + 1);
            attempts++;
            sleep(3);
        }
    }
    #endif
    #if 0
        // ---------- FALLBACK TO BACKUP ----------
        if (attempts >= 3) {
            rc = connect_to_broker(MQTT_HOST_BACKUP);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to connect to BACKUP broker too. Exiting...\n");
                exit(EXIT_FAILURE);
            }
            printf("Connected to BACKUP broker: %s\n", MQTT_HOST_BACKUP);
            using_backup = 1;
        }
    #endif

    // Subscribe to topic
    char subscribeTopic[256];
    snprintf(subscribeTopic, sizeof(subscribeTopic), "%s#", MQTT_TOPIC_RECEIVE);
    MQTTClient_subscribe(client, subscribeTopic, 0);

        char payload[] = "1";
        MQTTClient_message pubmsg = MQTTClient_message_initializer;
        pubmsg.payload = payload;
        pubmsg.payloadlen = (int)strlen(payload);
        pubmsg.qos = QOS;
        pubmsg.retained = 0;

        snprintf(publishTopic, sizeof(publishTopic), "%s1", MQTT_TOPIC_SEND);
        printf("Publishing message: %s to topic: %s\n", payload, publishTopic);

        rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
        if (rc != MQTTCLIENT_SUCCESS) {
            printf("Failed to publish message, return code %d\n", rc);
        } else {
            printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
        }

    // ---------- MAIN LOOP ----------
    int minute_counter = 0;
    while (1) {
        handle_case_34();   // your main task
        sleep(5);
        minute_counter += 5;

        if (minute_counter >= 10) {
            minute_counter = 0;
            int rc_check;

            if (using_backup) {
                // Try reconnect to MAIN
                rc_check = connect_to_broker(MQTT_HOST);
                if (rc_check == MQTTCLIENT_SUCCESS) {
                    printf("Main broker is back. Switching to MAIN broker.\n");
                    using_backup = 0;
			    get_ini_files();
                    snprintf(subscribeTopic, sizeof(subscribeTopic), "%s#", MQTT_TOPIC_RECEIVE);
                    MQTTClient_subscribe(client, subscribeTopic, 0);
                } else {
                    printf("Main broker still unavailable. Staying on BACKUP.\n");
                }
            } else {
                // Check if MAIN broker is alive
                if (!MQTTClient_isConnected(client)) {
                    printf("Lost connection to MAIN broker. Switching to BACKUP...\n");
                    rc_check = connect_to_broker(MQTT_HOST_BACKUP);
                    if (rc_check == MQTTCLIENT_SUCCESS) {
                        using_backup = 1;
                        printf("Connected to BACKUP broker.\n");
			    get_ini_files();
                        snprintf(subscribeTopic, sizeof(subscribeTopic), "%s#", MQTT_TOPIC_RECEIVE);
                        MQTTClient_subscribe(client, subscribeTopic, 0);
                    } else {
                        printf("Failed to connect to BACKUP broker. Will retry next cycle.\n");
                    }
                }
            }
        }
    }


    MQTTClient_disconnect(client, 10000);
    MQTTClient_destroy(&client);

    return EXIT_SUCCESS;
}
#endif
