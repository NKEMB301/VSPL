#include <stdio.h>
#include <zlib.h>

int main() {
    gzFile gzfp = gzopen("A_Series.tar.gz", "rb");
    if (!gzfp) {
        perror("gzopen failed");
        return 1;
    }

    FILE *out = fopen("A_Series.tar", "wb");
    if (!out) {
        perror("fopen failed");
        return 1;
    }

    char buffer[4096];
    int bytes;
    while ((bytes = gzread(gzfp, buffer, sizeof(buffer))) > 0) {
        fwrite(buffer, 1, bytes, out);
    }

    gzclose(gzfp);
    fclose(out);

    printf("Decompressed to A_Series.tar\n");
    return 0;
}

