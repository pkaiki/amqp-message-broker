#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include <string.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <netinet/in.h>
#include "operations.h"
#include "frame.h"

void basic_consume_ok(int fd);

void basic_deliver(int fd, char queue_name[], char data[]);

int read_basic_ack(int fd);
