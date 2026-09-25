#pragma once

#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include "operations.h"
#include "frame.h"

void connection_start(int fd);

void read_connection_start_ok(int fd);

void connection_tune(int fd);

void read_connection_tune_ok(int fd);

void read_connection_open(int fd);

void connection_open_ok(int fd);

void read_connection_close(int fd);

void connection_close_ok(int fd);
