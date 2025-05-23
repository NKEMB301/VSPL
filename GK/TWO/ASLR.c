// aslr_test.c
#include <stdio.h>
#include <stdlib.h>

int main() {
    printf("Address of main:   %p\n", main);
    void *p = malloc(10);
    printf("Address of malloc: %p\n", p);
    return 0;
}

