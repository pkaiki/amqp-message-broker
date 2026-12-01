#include "start.h"

void start(int fd){
  char queue_name[MAXLINE+1];
  int operation;
  char data[MAXLINE+1];
 
	if (protocol_header(fd) < 0) return;
	connection_start(fd);
  read_connection_start_ok(fd);
	connection_tune(fd);
	read_connection_tune_ok(fd);
	read_connection_open(fd);
	connection_open_ok(fd);
  read_channel_open(fd);
	channel_open_ok(fd);

  operation = read_AMQP_frame(fd, queue_name);
  if (operation < 0) return;

  if(operation == 1){
    queue_declare_ok(fd, queue_name);
    PROGRAM_queue_declare(fd, queue_name);
  }

  if(operation == 2){
    basic_consume_ok(fd);
    PROGRAM_queue_consume(fd, queue_name);
  }

  if(operation == 3){
    if (read_AMQP_frame(fd, data) != 0 || read_AMQP_frame(fd, data) != 0) return;
    PROGRAM_queue_publish(fd, queue_name, data);
  }

  read_channel_close(fd);
	channel_close_ok(fd);
  read_connection_close(fd);
	connection_close_ok(fd);	
}
