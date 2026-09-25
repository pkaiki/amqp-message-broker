#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include <netinet/in.h>
#include "operations.h"

int read_AMQP_frame(int fd, char data[]);

int treat_method(uint8_t payload[], char queue_name[]);

void treat_content_body(uint8_t payload[], uint8_t payload_size, char data[]);

void read_queue_declare(uint8_t payload[], char queue_name[]);

void read_queue_consume(uint8_t payload[], char queue_name[]);

void read_queue_publish(uint8_t payload[], char queue_name[]);
