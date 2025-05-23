#include <stdio.h>
#include <zlib.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <string.h>
#include <unistd.h>

int main() {
    const char *gz_file = "A_Series.tar.gz";
    const char *tar_file = "A_Series.tar";
    const char *output_dir = "A_Series";

    // Step 1: Decompress A_Series.tar.gz -> A_Series.tar
    gzFile in = gzopen(gz_file, "rb");
    if (!in) {
        perror("gzopen failed");
        return 1;
    }

    FILE *out = fopen(tar_file, "wb");
    if (!out) {
        perror("fopen failed");
        gzclose(in);
        return 1;
    }

    char buffer[4096];
    int bytes;
    while ((bytes = gzread(in, buffer, sizeof(buffer))) > 0) {
        fwrite(buffer, 1, bytes, out);
    }

    gzclose(in);
    fclose(out);

    printf("✅ Decompressed to: %s\n", tar_file);

    // Step 2: Create folder and extract using tar (if available)
    mkdir(output_dir, 0755);

    char cmd[512];
    snprintf(cmd, sizeof(cmd), "tar -xvf %s -C %s", tar_file, output_dir);

    int result = system(cmd);
    if (result != 0) {
        fprintf(stderr, "❌ Failed to extract tar archive. Ensure 'tar' command is available.\n");
        return 1;
    }

    printf("✅ Extracted contents to folder: %s/\n", output_dir);
    return 0;
}

