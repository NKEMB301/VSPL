#include <stdio.h>
#include <stdlib.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <errno.h>
#include <sys/ioctl.h>
#include <sys/stat.h>

#define AUDIO_DEVICE "/dev/snd/pcmC0D0p"
#define BUFFER_SIZE 4096

int main(int argc, char *argv[]) {
    int audio_fd, file_fd;
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read, bytes_written;
    const char *filename;
    struct stat st;
    
    // Use default sound file or one provided as argument
    if (argc > 1) {
        filename = argv[1];
    } else {
        filename = "/usr/share/mp3/ding";
    }
    
    printf("Attempting to play audio file: %s\n", filename);
    
    // Check if file exists
    if (stat(filename, &st) != 0) {
        printf("Error: File %s does not exist\n", filename);
        return 1;
    }
    
    // Open the audio file
    file_fd = open(filename, O_RDONLY);
    if (file_fd < 0) {
        printf("Failed to open audio file: %s (error: %s)\n", filename, strerror(errno));
        return 1;
    }
    
    // Open the audio device
    audio_fd = open(AUDIO_DEVICE, O_WRONLY);
    if (audio_fd < 0) {
        printf("Failed to open audio device: %s (error: %s)\n", AUDIO_DEVICE, strerror(errno));
        close(file_fd);
        return 1;
    }
    
    printf("Audio device opened successfully\n");
    
    // Read from file and write to audio device
    int total_written = 0;
    while ((bytes_read = read(file_fd, buffer, BUFFER_SIZE)) > 0) {
        printf("Read %zd bytes from file\n", bytes_read);
        
        bytes_written = write(audio_fd, buffer, bytes_read);
        if (bytes_written < 0) {
            printf("Write to audio device failed: %s\n", strerror(errno));
            break;
        }
        
        total_written += bytes_written;
        printf("Wrote %zd bytes to audio device (total: %d)\n", bytes_written, total_written);
    }
    
    if (bytes_read < 0) {
        printf("Error reading from file: %s\n", strerror(errno));
    }
    
    printf("Audio playback completed. Total bytes written: %d\n", total_written);
    
    // Close file descriptors
    close(file_fd);
    close(audio_fd);
    
    return 0;
}

