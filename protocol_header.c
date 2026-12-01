#include "protocol_header.h"
#include "operations.h"

#include <string.h>

int protocol_header(int fd)
{
    static const unsigned char version[] = { 'A', 'M', 'Q', 'P', 0, 0, 9, 1 };
    unsigned char header[sizeof(version)];
    if (read_exact(fd, header, sizeof(header)) < 0)
        return -1;
    if (memcmp(header, version, sizeof(version)) != 0) {
        write_exact(fd, version, sizeof(version));
        return -1;
    }
    return 0;
}
