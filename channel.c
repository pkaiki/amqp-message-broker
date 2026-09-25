#include "channel.h"

const char* CHANNEL_OPEN_OK =
	"\x01\x00\x01\x00\x00\x00\x08\x00\x14\x00\x0b\x00\x00\x00\x00\xce";
	
const int CHANNEL_OPEN_OK_SIZE = 16;

const char* CHANNEL_CLOSE_OK = 
	"\x01\x00\x01\x00\x00\x00\x04\x00\x14\x00\x29\xce";

const int CHANNEL_CLOSE_OK_SIZE = 12;

void read_channel_open(int fd){
  char queue_name[MAXLINE+1];
  read_AMQP_frame(fd, queue_name);
}

void channel_open_ok(int fd){
	write_exact(fd, CHANNEL_OPEN_OK, CHANNEL_OPEN_OK_SIZE);
}

void read_channel_close(int fd){
	char queue_name[MAXLINE+1];
	read_AMQP_frame(fd, queue_name);
}

void channel_close_ok(int fd){
	write_exact(fd, CHANNEL_CLOSE_OK, CHANNEL_CLOSE_OK_SIZE);
}
