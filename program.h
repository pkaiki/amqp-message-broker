#include <stdio.h>
#include <unistd.h>
#include <stdint.h>
#include <fcntl.h>
#include <string.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include "operations.h"
#include "basic.h"

void PROGRAM_queue_declare(int fd, char queue_name[]);

void PROGRAM_queue_consume(int fd, char queue_name[]);

void PROGRAM_queue_publish(int fd, char queue_name[], char data[]);

void PROGRAM_queue_publish(int fd, char queue_name[], char data[]);
