#include "queue.h"

const char* QUEUE_DECLARE_OK_1 = 
	"\x01\x00\x01";

const int QUEUE_DECLARE_OK_SIZE_1 = 3;

const char* QUEUE_DECLARE_OK_2 = 
  "\x00\x32\x00\x0b";

const int QUEUE_DECLARE_OK_SIZE_2 = 4;

const char* QUEUE_DECLARE_OK_3 = 
  "\x00\x00\x00\x00\x00\x00\x00\x00\xce";

const int QUEUE_DECLARE_OK_SIZE_3 = 9;

void queue_declare_ok(int fd, char queue_name[]){
  char buffer[MAXLINE+1];
  int offset = 0;
  //queue 3 ja inclui \xce
  uint32_t length = QUEUE_DECLARE_OK_SIZE_2 + 1 + strlen(queue_name) + QUEUE_DECLARE_OK_SIZE_3-1;
  length = htonl(length);
  uint8_t queue_name_size = strlen(queue_name);

  memcpy(buffer + offset, QUEUE_DECLARE_OK_1, QUEUE_DECLARE_OK_SIZE_1);
  offset += QUEUE_DECLARE_OK_SIZE_1;
  memcpy(buffer + offset, &length, sizeof(uint32_t));
  offset += sizeof(uint32_t);
	memcpy(buffer + offset, QUEUE_DECLARE_OK_2, QUEUE_DECLARE_OK_SIZE_2);
  offset += QUEUE_DECLARE_OK_SIZE_2;
  memcpy(buffer + offset, &queue_name_size, 1);
  offset += 1;
  memcpy(buffer + offset, queue_name, strlen(queue_name));
  offset += strlen(queue_name);
  memcpy(buffer + offset, QUEUE_DECLARE_OK_3, QUEUE_DECLARE_OK_SIZE_3);
  offset += QUEUE_DECLARE_OK_SIZE_3;

	write_exact(fd, buffer, offset);
}


