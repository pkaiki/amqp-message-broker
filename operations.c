#include "operations.h"

#include <errno.h>
#include <unistd.h>

int read_exact(int fd, void *buffer, size_t length)
{
    unsigned char *next = buffer;
    while (length != 0) {
        ssize_t count = read(fd, next, length);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            if (count == 0)
                errno = EIO;
            return -1;
        }
        next += count;
        length -= (size_t)count;
    }
    return 0;
}

int write_exact(int fd, const void *buffer, size_t length)
{
    const unsigned char *next = buffer;
    while (length != 0) {
        ssize_t count = write(fd, next, length);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            if (count == 0)
                errno = EIO;
            return -1;
        }
        next += count;
        length -= (size_t)count;
    }
    return 0;
}
