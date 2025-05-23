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

#define MQTT_HOST "tcp://prong.arcisai.io:1883"
#define SAVE_PATH "/mny/mtd/ipc/ambicam/P2Pambicam_min.ini"
#define STREM_CONFIG "/mny/mtd/ipc/ambicam/config.json"
#define USERNAME "Torque"
#define PASSWORD "Raptor@0"
#define JSON_BUFFER_SIZE 2048
#define RECONNECT_INTERVAL 5 
#define TIMEOUT 10000L
#define QOS 0

void reconnect_and_subscribe();
void send_http_request(const char *url, const char *method, const char *body, char *response, size_t response_size);
void handle_case_0(); //Function declaration

MQTTClient client;
MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;

char MQTT_CLIENT_ID[50];
char MQTT_TOPIC_RECEIVE[50];
char MQTT_TOPIC_SEND[50];

char publishTopic[256];
int inifile_COUNT = 0;  
int http_request_status = 0;  // 0 means success, non-zero means failure

int P2P_Restart() {
    FILE *fpipe;
    char *command = "ps | grep P2Pambicam | grep -v grep";  // Exclude grep process itself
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

void update_imagedata_json(const char *response){
    printf("function name:- %s\n",__func__);
    //Read the current image.json
    FILE *file = fopen("/mny/mtd/ipc/ambicam/imagedata.json", "r");
    if(file == NULL){
        printf("Failed to open imagedata.json\n");
        return;
    }

    //Read the file contents
    char buffer[JSON_BUFFER_SIZE];
    fread(buffer,1,JSON_BUFFER_SIZE,file);
    fclose(file);

    //Parse the existiing Json file
    cJSON *existing_json = cJSON_Parse(buffer);
    if (existing_json == NULL) {
        printf("Failed to parse existing imagedata.json\n");
        return;
    }
    
    // Parse the API response JSON
    cJSON *response_json = cJSON_Parse(response);
    if (response_json == NULL) {
        printf("Failed to parse API response\n");
        cJSON_Delete(existing_json);
        return;
    }

    // Update fields from the response to the existing JSON
    cJSON *BLcompensationMode = cJSON_GetObjectItem(response_json, "BLcompensationMode");
    if (BLcompensationMode) cJSON_ReplaceItemInObject(existing_json, "BLcompensationMode", cJSON_Duplicate(BLcompensationMode, 1));

    cJSON *WDR = cJSON_GetObjectItem(response_json, "WDR");
    if(WDR) cJSON_ReplaceItemInObject(existing_json, "WDR",cJSON_Duplicate(WDR, 1));

    cJSON *awbMode = cJSON_GetObjectItem(response_json, "awbMode");
    if(awbMode) cJSON_ReplaceItemInObject(existing_json, "awbMode",cJSON_Duplicate(awbMode, 1));

    cJSON *denoise3d = cJSON_GetObjectItem(response_json, "denoise3d");
    if(denoise3d) cJSON_ReplaceItemInObject(existing_json, "denoise3d",cJSON_Duplicate(denoise3d, 1));

    cJSON *exposureMode = cJSON_GetObjectItem(response_json, "exposureMode");
    if(exposureMode) cJSON_ReplaceItemInObject(existing_json, "exposureMode",cJSON_Duplicate(exposureMode, 1));

    cJSON *imageStyle =cJSON_GetObjectItem(response_json, "imageStyle");
    if(imageStyle) cJSON_ReplaceItemInObject(existing_json, "imageStyle",cJSON_Duplicate(imageStyle,1));

     cJSON *irCutFilter = cJSON_GetObjectItem(response_json, "irCutFilter");
    if (irCutFilter) cJSON_ReplaceItemInObject(existing_json, "irCutFilter", cJSON_Duplicate(irCutFilter, 1));

    cJSON *lowlightMode = cJSON_GetObjectItem(response_json, "lowlightMode");
    if (lowlightMode) cJSON_ReplaceItemInObject(existing_json, "lowlightMode", cJSON_Duplicate(lowlightMode, 1));

    cJSON *manualSharpness = cJSON_GetObjectItem(response_json, "manualSharpness");
    if (manualSharpness) cJSON_ReplaceItemInObject(existing_json, "manualSharpness", cJSON_Duplicate(manualSharpness, 1));

    cJSON *sceneMode = cJSON_GetObjectItem(response_json, "sceneMode");
    if (sceneMode) cJSON_ReplaceItemInObject(existing_json, "sceneMode", cJSON_Duplicate(sceneMode, 1));

    cJSON *videoMode = cJSON_GetObjectItem(response_json, "videoMode");
    if (videoMode) cJSON_ReplaceItemInObject(existing_json, "videoMode", cJSON_Duplicate(videoMode, 1));

     // Write the updated JSON back to the file
    file = fopen("/mny/mtd/ipc/ambicam/imagedata.json", "w");
    if (file == NULL) {
        printf("Failed to open imagedata.json for writing\n");
        cJSON_Delete(existing_json);
        cJSON_Delete(response_json);
        return;
    }

    // Write the updated JSON to file
    char *updated_json_str = cJSON_Print(existing_json);
    fprintf(file, "%s", updated_json_str);
    fclose(file);

    // Clean up
    free(updated_json_str);
    cJSON_Delete(existing_json);
    cJSON_Delete(response_json);
    printf("imagedata.json updated successfully\n");

}

// Function to read vid102data.json and send a filtered PUT request
void initialize_from_imagedata() {
    char buffer[JSON_BUFFER_SIZE];
    char response[JSON_BUFFER_SIZE];

    // Open and read the imagedata.json file
    FILE *file = fopen("/mny/mtd/ipc/ambicam/imagedata.json", "r");
    if (file == NULL) {
        printf("Failed to open imagedata.json\n");
        return;
    }

    // Read the file contents into the buffer
    size_t bytesRead = fread(buffer, 1, JSON_BUFFER_SIZE, file);
    fclose(file);

    // Ensure the buffer is null-terminated (for safety in string handling)
    if (bytesRead >= JSON_BUFFER_SIZE) {
        printf("Error: JSON data is too large to fit in the buffer.\n");
        return;
    }
    buffer[bytesRead] = '\0';  // Null-terminate the string

    // Parse the imagedata.json file
    cJSON *json = cJSON_Parse(buffer);
    if (json == NULL) {
        printf("Failed to parse imagedata.json\n");
        return;
    }

    // Convert the JSON object to a string to send in the PUT request
    char *requestData = cJSON_PrintUnformatted(json);
    if (requestData == NULL) {
        printf("Failed to convert JSON to string\n");
        cJSON_Delete(json);
        return;
    }

    // Log the request data (for debugging purposes)
    printf("PUT Request Data: %s\n", requestData);

    // Send the PUT request (replace send_http_request with your actual HTTP request function)
    send_http_request("http://127.0.0.1/netsdk/image", "PUT", requestData, response, sizeof(response));

    // Log the response from the server
    printf("Server Response: %s\n", response);

    // Clean up
    cJSON_Delete(json);
    free(requestData);
}

// Function to read the JSON file and make the PUT request
void initialize_from_vid102data() {
    char buffer[JSON_BUFFER_SIZE];
    char response[JSON_BUFFER_SIZE];

    // Open and read the vid102data.json file
    FILE *file = fopen("/mny/mtd/ipc/ambicam/vid102data.json", "r");
    if (file == NULL) {
        printf("Failed to open vid102data.json\n");
        return;
    }
    
    fread(buffer, 1, JSON_BUFFER_SIZE, file);
    fclose(file);

    // Parse the JSON data
    cJSON *json = cJSON_Parse(buffer);
    if (json == NULL) {
        printf("Failed to parse vid102data.json\n");
        return;
    }

    // Prepare the PUT request data
    char requestData[JSON_BUFFER_SIZE];
    snprintf(requestData, sizeof(requestData), "{"
        "\"id\": %d, "
        "\"enabled\": %s, "
        "\"videoInputChannelID\": %d, "
        "\"codecType\": \"%s\", "
        "\"h264Profile\": \"%s\", "
        "\"freeResolution\": %s, "
        "\"channelName\": \"%s\", "
        "\"bitRateControlType\": \"%s\", "
        "\"resolution\": \"%s\", "
        "\"constantBitRate\": %d, "
        "\"frameRate\": %d, "
        "\"keyFrameInterval\": %d, "
        "\"ImageTransmissionModel\": %d, "
        "\"gop\": %d"
        "}",
        cJSON_GetObjectItem(json, "id")->valueint,
        cJSON_IsTrue(cJSON_GetObjectItem(json, "enabled")) ? "true" : "false",
        cJSON_GetObjectItem(json, "videoInputChannelID")->valueint,
        cJSON_GetObjectItem(json, "codecType")->valuestring,
        cJSON_GetObjectItem(json, "h264Profile")->valuestring,
        cJSON_IsTrue(cJSON_GetObjectItem(json, "freeResolution")) ? "true" : "false",
        cJSON_GetObjectItem(json, "channelName")->valuestring,
        cJSON_GetObjectItem(json, "bitRateControlType")->valuestring,
        cJSON_GetObjectItem(json, "resolution")->valuestring,
        cJSON_GetObjectItem(json, "constantBitRate")->valueint,
        cJSON_GetObjectItem(json, "frameRate")->valueint,
        cJSON_GetObjectItem(json, "keyFrameInterval")->valueint,
        cJSON_GetObjectItem(json, "ImageTransmissionModel")->valueint,
        cJSON_GetObjectItem(json, "gop")->valueint
    );

    // Log the request data
    printf("PUT Request Data: %s\n", requestData);

    // Send the PUT request
    send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "PUT", requestData, response, sizeof(response));

    // Log the response from the server
    printf("Response: %s\n", response);

    // Clean up the JSON object
    cJSON_Delete(json);
}

// Function to update vid102data.json
void update_vid102data_json(const char *response) {
    // Read the current vid102data.json
    FILE *file = fopen("/mny/mtd/ipc/ambicam/vid102data.json", "r");
    if (file == NULL) {
        printf("Failed to open vid102data.json\n");
        return;
    }
    
    // Read the file contents
    char buffer[JSON_BUFFER_SIZE];
    fread(buffer, 1, JSON_BUFFER_SIZE, file);
    fclose(file);

    // Parse the existing JSON file
    cJSON *existing_json = cJSON_Parse(buffer);
    if (existing_json == NULL) {
        printf("Failed to parse existing vid102data.json\n");
        return;
    }

    // Parse the API response JSON
    cJSON *response_json = cJSON_Parse(response);
    if (response_json == NULL) {
        printf("Failed to parse API response\n");
        cJSON_Delete(existing_json);
        return;
    }

    // Update fields from the response to the existing JSON
    cJSON *id = cJSON_GetObjectItem(response_json, "id");
    if (id) cJSON_ReplaceItemInObject(existing_json, "id", cJSON_Duplicate(id, 1));

    cJSON *enabled = cJSON_GetObjectItem(response_json, "enabled");
    if (enabled) cJSON_ReplaceItemInObject(existing_json, "enabled", cJSON_Duplicate(enabled, 1));

    cJSON *videoInputChannelID = cJSON_GetObjectItem(response_json, "videoInputChannelID");
    if (videoInputChannelID) cJSON_ReplaceItemInObject(existing_json, "videoInputChannelID", cJSON_Duplicate(videoInputChannelID, 1));

    cJSON *codecType = cJSON_GetObjectItem(response_json, "codecType");
    if (codecType) cJSON_ReplaceItemInObject(existing_json, "codecType", cJSON_Duplicate(codecType, 1));

    cJSON *h264Profile = cJSON_GetObjectItem(response_json, "h264Profile");
    if (h264Profile) cJSON_ReplaceItemInObject(existing_json, "h264Profile", cJSON_Duplicate(h264Profile, 1));

    cJSON *freeResolution = cJSON_GetObjectItem(response_json, "freeResolution");
    if (freeResolution) cJSON_ReplaceItemInObject(existing_json, "freeResolution", cJSON_Duplicate(freeResolution, 1));

    cJSON *channelName = cJSON_GetObjectItem(response_json,"channelName");
    if (channelName) cJSON_ReplaceItemInObject(existing_json, "channelName", cJSON_Duplicate(channelName, 1));

    cJSON *bitRateControlType = cJSON_GetObjectItem(response_json, "bitRateControlType");
    if (bitRateControlType) cJSON_ReplaceItemInObject(existing_json, "bitRateControlType", cJSON_Duplicate(bitRateControlType, 1));

    cJSON *resolution = cJSON_GetObjectItem(response_json, "resolution");
    if (resolution) cJSON_ReplaceItemInObject(existing_json, "resolution", cJSON_Duplicate(resolution, 1));

    cJSON *constantBitRate = cJSON_GetObjectItem(response_json,"constantBitRate");
    if (constantBitRate) cJSON_ReplaceItemInObject(existing_json, "constantBitRate",cJSON_Duplicate(constantBitRate, 1));
    
    cJSON *frameRate = cJSON_GetObjectItem(response_json,"frameRate");
    if (frameRate) cJSON_ReplaceItemInObject(existing_json, "frameRate", cJSON_Duplicate(frameRate, 1));

    cJSON *keyFrameInterval = cJSON_GetObjectItem(response_json,"keyFrameInterval");
    if (keyFrameInterval) cJSON_ReplaceItemInObject(existing_json, "keyFrameInterval", cJSON_Duplicate(keyFrameInterval, 1));

    cJSON *ImageTransmissionModel = cJSON_GetObjectItem(response_json,"ImageTransmissionModel");
    if (ImageTransmissionModel) cJSON_ReplaceItemInObject(existing_json, "ImageTransmissionModel", cJSON_Duplicate(ImageTransmissionModel, 1));

    cJSON *gop = cJSON_GetObjectItem(response_json,"gop");
    if (gop) cJSON_ReplaceItemInObject(existing_json, "gop", cJSON_Duplicate(gop, 1));


    // Write the updated JSON back to the file
    file = fopen("/mny/mtd/ipc/ambicam/vid102data.json", "w");
    if (file == NULL) {
        printf("Failed to open vid102data.json for writing\n");
        cJSON_Delete(existing_json);
        cJSON_Delete(response_json);
        return;
    }

    // Write the updated JSON to file
    char *updated_json_str = cJSON_Print(existing_json);
    fprintf(file, "%s", updated_json_str);
    fclose(file);

    // Clean up
    free(updated_json_str);
    cJSON_Delete(existing_json);
    cJSON_Delete(response_json);

    printf("vid102data.json updated successfully\n");
}

// Function to read vid102data.json and send a filtered PUT request
void initialize_from_vid1data() {
    char buffer[JSON_BUFFER_SIZE];
    char response[JSON_BUFFER_SIZE];

    // Open and read the vid1data.json file
    FILE *file = fopen("/mny/mtd/ipc/ambicam/vid1data.json", "r");
    if (file == NULL) {
        printf("Failed to open vid1data.json\n");
        return;
    }
    
    fread(buffer, 1, JSON_BUFFER_SIZE, file);
    fclose(file);

    // Parse the vid1data.json file
    cJSON *json = cJSON_Parse(buffer);
    if (json == NULL) {
        printf("Failed to parse vid1data.json\n");
        return;
    }

    // Convert the JSON object to a string to send in the PUT request
    char *requestData = cJSON_PrintUnformatted(json);

    // Log the request data
    printf("PUT Request Data: %s\n", requestData);

    // Send the PUT request
    send_http_request("http://127.0.0.1/netsdk/video/input/channel/1", "PUT", requestData, response, sizeof(response));

    // Log the response from the server
    printf("Server Response: %s\n", response);

    // Clean up
    cJSON_Delete(json);
    free(requestData);
}

// Function to extract required fields from API response and save them to vid102data.json
void update_vid1data_json(const char *response) {
    // Parse the API response JSON
    cJSON *response_json = cJSON_Parse(response);
    if (response_json == NULL) {
        printf("Failed to parse API response\n");
        return;
    }

    // Extract the required fields
    cJSON *brightnessLevel = cJSON_GetObjectItem(response_json, "brightnessLevel");
    cJSON *contrastLevel = cJSON_GetObjectItem(response_json, "contrastLevel");
    cJSON *enabled = cJSON_GetObjectItem(response_json, "enabled");
    cJSON *flipEnabled = cJSON_GetObjectItem(response_json, "flipEnabled");
    cJSON *hueLevel = cJSON_GetObjectItem(response_json, "hueLevel");
    cJSON *mirrorEnabled = cJSON_GetObjectItem(response_json, "mirrorEnabled");
    cJSON *powerLineFrequencyMode = cJSON_GetObjectItem(response_json, "powerLineFrequencyMode");
    cJSON *saturationLevel = cJSON_GetObjectItem(response_json, "saturationLevel");
    cJSON *sharpnessLevel = cJSON_GetObjectItem(response_json, "sharpnessLevel");

    // Create a new JSON object to store the extracted data
    cJSON *new_json = cJSON_CreateObject();
    if (brightnessLevel) cJSON_AddItemToObject(new_json, "brightnessLevel", cJSON_Duplicate(brightnessLevel, 1));
    if (contrastLevel) cJSON_AddItemToObject(new_json, "contrastLevel", cJSON_Duplicate(contrastLevel, 1));
    if (enabled) cJSON_AddItemToObject(new_json, "enabled", cJSON_Duplicate(enabled, 1));
    if (flipEnabled) cJSON_AddItemToObject(new_json, "flipEnabled", cJSON_Duplicate(flipEnabled, 1));
    if (hueLevel) cJSON_AddItemToObject(new_json, "hueLevel", cJSON_Duplicate(hueLevel, 1));
    if (mirrorEnabled) cJSON_AddItemToObject(new_json, "mirrorEnabled", cJSON_Duplicate(mirrorEnabled, 1));
    if (powerLineFrequencyMode) cJSON_AddItemToObject(new_json, "powerLineFrequencyMode", cJSON_Duplicate(powerLineFrequencyMode, 1));
    if (saturationLevel) cJSON_AddItemToObject(new_json, "saturationLevel", cJSON_Duplicate(saturationLevel, 1));
    if (sharpnessLevel) cJSON_AddItemToObject(new_json, "sharpnessLevel", cJSON_Duplicate(sharpnessLevel, 1));

    // Convert the new JSON object to a string
    char *new_json_str = cJSON_PrintUnformatted(new_json);

    // Write the extracted data to vid102data.json
    FILE *file = fopen("/mny/mtd/ipc/ambicam/vid1data.json", "w");
    if (file == NULL) {
        printf("Failed to open vid1data.json for writing\n");
        cJSON_Delete(new_json);
        free(new_json_str);
        return;
    }
    
    fprintf(file, "%s", new_json_str);
    fclose(file);

    printf("Saved filtered data to vid1data.json: %s\n", new_json_str);

    // Clean up
    cJSON_Delete(new_json);
    cJSON_Delete(response_json);
    free(new_json_str);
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

     // Check to avoid division by zero or negative values
    if (delta_total == 0) {
        return 0.0;  // No change in total time, return 0 CPU usage
    }


    // Calculate the CPU usage percentage
    float cpu_usage = 100.0f * (1.0f - ((float)delta_idle / (float)delta_total));
    
    return cpu_usage;
}

const char* get_system_info() {
    static char result_buffer[512];  // Buffer for storing the JSON output
    const char *sd_path = "/mnt/tf";
    struct statvfs sd_stat;

    // Get SD card statistics
    if (statvfs(sd_path, &sd_stat) != 0) {
        perror("Failed to get SD card filesystem statistics");
        return NULL;
    }

    // Calculate SD card usage (sizes in MB)
    unsigned long total_size = (sd_stat.f_blocks * sd_stat.f_frsize) / (1024 * 1024);  // Total size in MB
    unsigned long free_size = (sd_stat.f_bavail * sd_stat.f_frsize) / (1024 * 1024);   // Available size in MB
    unsigned long used_size = total_size - free_size;                                  // Used size in MB
    double used_percentage = (100.0 * used_size) / total_size;                         // Used percentage

    // Get CPU usage
    float cpu_usage = get_cpu_usage();
    if (cpu_usage < 0) {
        return NULL;
    }

    // Create a cJSON object for system information
    cJSON *root_obj = cJSON_CreateObject();

    // Create and add SD_Card information as a nested object
    cJSON *sd_card_obj = cJSON_CreateObject();
    cJSON_AddNumberToObject(sd_card_obj, "Total", total_size);
    cJSON_AddNumberToObject(sd_card_obj, "Used", used_size);
    cJSON_AddNumberToObject(sd_card_obj, "Free", free_size);
    cJSON_AddNumberToObject(sd_card_obj, "Used_Percentage", used_percentage);

    // Add the SD_Card object to the root cJSON object
    cJSON_AddItemToObject(root_obj, "SD_Card", sd_card_obj);

    // Add CPU usage to the root cJSON object
    cJSON_AddNumberToObject(root_obj, "CPU", cpu_usage);

    // Convert the cJSON object to a string and copy it to the result buffer
    snprintf(result_buffer, sizeof(result_buffer), "%s", cJSON_PrintUnformatted(root_obj));

    // Free the cJSON object memory
    cJSON_Delete(root_obj);

    // Return the result buffer containing the JSON string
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
        http_request_status = 1; 
        return;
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
    http_request_status = 0; 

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

int messageArrived(void *context, char *topicName, int topicLen, MQTTClient_message *message) {
    char response[4096];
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
            printf("Keep Alive!....\n");

            // Determine the current status from the message payload
            char *current_status = strstr((char *)message->payload, "status: online") ? "online" : "offline";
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

            // Publish the JSON response to the MQTT topic
            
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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            update_vid1data_json(response);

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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            if (http_request_status == 0)
            {
                send_http_request("http://127.0.0.1/netsdk/video/input/channel/1", "GET", "", response, sizeof(response));
                response[sizeof(response) - 1] = '\0';
            
                // Sanitize the response if needed
                sanitize_response(response);
                update_vid1data_json(response);
            } 
            else {
                printf("Failed to execute PUT request\n");
            }
            break;
            }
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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);

            if (http_request_status == 0)
            {
                send_http_request("http://127.0.0.1/netsdk/image", "GET", "", response, sizeof(response));
                response[sizeof(response) - 1] = '\0';
            
                // Sanitize the response if needed
                sanitize_response(response);
                update_imagedata_json(response);
            } 
            else {
                printf("Failed to execute PUT request\n");
            }

            break;
            }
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
            char *response2="{\"Data\": \"not supported in your product\"}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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
            char *response2="{\"Data\": \"not supported in your product\"}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            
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
            char *response2="{\"Data\": \"not supported in your product\"}";
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response2;
            pubmsg.payloadlen = (int)strlen(response2);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published config.json content to topic: %s\n", publishTopic);
            }

            // // Free the memory allocated for config data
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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            update_imagedata_json(response);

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
            
            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            update_vid102data_json(response);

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

            sprintf(publishTopic, "%s%d", MQTT_TOPIC_SEND, atoi(caseValue));

            int rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
            if (rc != MQTTCLIENT_SUCCESS) {
                printf("Failed to publish message, return code %d\n", rc);
            } else {
                printf("Published JSON response to topic: %s\n", publishTopic);
            }
            printf("Response: %s\n", response);
            if (http_request_status == 0)
            {
                send_http_request("http://127.0.0.1/netsdk/video/encode/channel/102", "GET", "", response, sizeof(response));
                response[sizeof(response) - 1] = '\0';
                // Sanitize the response if needed
                sanitize_response(response);
                update_vid102data_json(response);
            } 
            else {
                printf("Failed to execute PUT request\n");
            }
            break;
        }
        case 41:{
            printf("Handling case 41\n");
            send_http_request("http://127.0.0.1/netsdk/system/operation/reboot", "PUT", (char *)message->payload, response, sizeof(response));
            response[sizeof(response) - 1] = '\0';
            printf("Raw HTTP Response: %s\n", response);

            // Sanitize the response if needed
            sanitize_response(response);

            // Prepare the MQTT message with the raw JSON response
            MQTTClient_message pubmsg = MQTTClient_message_initializer;
            pubmsg.payload = response;
            pubmsg.payloadlen = (int)strlen(response);
            pubmsg.qos = 0;
            pubmsg.retained = 0;

            // Publish the JSON response to the MQTT topic
            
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
            // Sanitize the response if needed
            sanitize_response(response);

            // Prepare the MQTT message with the raw JSON response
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

            // Publish the JSON response to the MQTT topic
            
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

            // Publish the JSON response to the MQTT topic
            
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
    MQTTClient_subscribe(client, subscribeTopic, QOS);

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

int main() {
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
    MQTTClient_subscribe(client, subscribeTopic, QOS);

    // Prepare the message to trigger case 1
    char payload[] = "1"; // Trigger case 1
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    pubmsg.payload = payload;
    pubmsg.payloadlen = (int)strlen(payload);
    pubmsg.qos = 0;
    pubmsg.retained = 0;

    // Publish the message to the send topic
    
    sprintf(publishTopic, "%s1", MQTT_TOPIC_SEND); // Append 1 to the send topic
    printf("pubmsg.payload: %s", (char *)pubmsg.payload);

    rc = MQTTClient_publishMessage(client, publishTopic, &pubmsg, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Failed to publish message, return code %d\n", rc);
    } else {
        printf("Published message to trigger case 1 to topic: %s\n", publishTopic);
    }

    // Initialize and make the PUT request based on vid102data.json
    initialize_from_vid102data();
    sleep (5);
    // Initialize and make the PUT request based on vid1data.json
    initialize_from_vid1data();
    sleep (5);
    // Initialize and make the PUT request based on vid1data.json
    initialize_from_imagedata();
    sleep (5);
    // Wait for messages and print "Keep Alive" every few seconds
    while (1) {
        sleep(30);  // Sleep for 1 seconds, modify if you need different intervals
        handle_case_0();
    }
    // Disconnect client
    printf("Disconnecting...\n");
    MQTTClient_disconnect(client, TIMEOUT);
    MQTTClient_destroy(&client);

    return EXIT_SUCCESS;
}

