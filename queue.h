#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include <string.h>
#include <netinet/in.h>
#include "operations.h"

void queue_declare_ok(int fd, char queue_name[]);
