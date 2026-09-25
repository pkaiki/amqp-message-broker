#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include <netinet/in.h>

#include "operations.h"
#include "program.h"
#include "queue.h"
#include "protocol_header.h"
#include "connection.h"
#include "channel.h"
#include "basic.h"
#include "frame.h"

void start(int fd);
