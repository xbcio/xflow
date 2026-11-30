/* Dynamically linked guest for the sandbox integration tests: reads all of
 * stdin and echoes it on stdout as "dyn:<data>\n". It goes through libc
 * (stdio, malloc) so a missing loader or libc is observable. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(void) {
	char *buf = malloc(4096);
	if (!buf) return 3;
	size_t n = fread(buf, 1, 4095, stdin);
	buf[n] = 0;
	printf("dyn:%s\n", buf);
	free(buf);
	return 0;
}
