#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include "operations.h"
#include "frame.h"

void read_channel_open(int fd);

void channel_open_ok(int fd);

void read_channel_close(int fd);

void channel_close_ok(int fd);
