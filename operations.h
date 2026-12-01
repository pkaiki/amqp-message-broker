#pragma once

#include <stddef.h>

int read_exact(int fd, void *buffer, size_t length);
int write_exact(int fd, const void *buffer, size_t length);
