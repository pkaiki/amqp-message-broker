#include "basic.h"

uint64_t htonll(uint64_t value){
  union {
    uint64_t ll;
    uint8_t c[8];
  } test = { 0x0102030405060708ULL };
  if (test.c[0] == 0x01){
    return value;
  }
  else {
    return (((uint64_t)htonl((uint32_t)(value & 0xFFFFFFFF))) << 32) |
       htonl((uint32_t)(value >> 32));
  }
}

const char* BASIC_CONSUME_OK =
  "\x01\x00\x01\x00\x00\x00\x24\x00\x3c\x00\x15\x1f\x61\x6d\x71\x2e"
  "\x63\x74\x61\x67\x2d\x55\x5a\x4b\x54\x45\x70\x45\x49\x57\x41\x69"
  "\x46\x2d\x2d\x48\x78\x72\x72\x73\x70\x4f\x67\xce";

//16*2 + 12 = 44
const int BASIC_CONSUME_OK_SIZE = 44;

const char* BASIC_DELIVER_1 =
  "\x01\x00\x01";

const char* BASIC_DELIVER_2 =
  "\x00\x3c\x00\x3c\x1f\x61\x6d\x71\x2e"
  "\x63\x74\x61\x67\x2d\x2d\x77\x48\x58\x30\x7a\x6d\x30\x78\x37\x6b"
  "\x61\x75\x31\x45\x42\x32\x77\x6b\x4b\x75\x67\x00\x00\x00\x00\x00"
  "\x00\x00\x01\x00";

//3
const int BASIC_DELIVER_SIZE_1 = 3;

//9 + 2*16 + 6 = 47
const int BASIC_DELIVER_SIZE_2 = 45;

const char* BASIC_DELIVER_CONTENT_HEADER_1 = 
  "\x02\x00\x01\x00\x00\x00\x0f\x00\x3c\x00\x00";

const int BASIC_DELIVER_CONTENT_HEADER_SIZE_1 = 11;

const char* BASIC_DELIVER_CONTENT_HEADER_2 = 
  "\x10\x00\x01\xce";

const int BASIC_DELIVER_CONTENT_HEADER_SIZE_2 = 4;

void basic_consume_ok(int fd){
	write_exact(fd, BASIC_CONSUME_OK, BASIC_CONSUME_OK_SIZE);
}

const char end = '\xce';

void basic_deliver(int fd, char queue_name[], char data[]){
  char buffer[MAXLINE+1];
  int offset = 0;
  uint32_t basic_deliver_length = 0;
  uint16_t queue_name_size = strlen(queue_name);
  queue_name_size = htons(queue_name_size);
  basic_deliver_length += strlen(queue_name) + BASIC_DELIVER_SIZE_2 + 2;
  basic_deliver_length = htonl(basic_deliver_length);
  uint8_t type = 3;
  uint16_t channel = 1;
  channel = htons(channel);
  uint32_t payload_size = strlen(data);
  payload_size = htonl(payload_size);
  uint64_t body_size = strlen(data);
  body_size = htonll(body_size);

  memcpy(buffer + offset, BASIC_DELIVER_1, BASIC_DELIVER_SIZE_1);
  offset += BASIC_DELIVER_SIZE_1;
  memcpy(buffer + offset, &basic_deliver_length, sizeof(uint32_t));
  offset += sizeof(uint32_t);
  memcpy(buffer + offset, BASIC_DELIVER_2, BASIC_DELIVER_SIZE_2);
  offset += BASIC_DELIVER_SIZE_2;
  memcpy(buffer + offset, &queue_name_size, sizeof(uint16_t));
  offset += sizeof(uint16_t);
  memcpy(buffer + offset, queue_name, strlen(queue_name));
  offset += strlen(queue_name);
  memcpy(buffer + offset, &end, 1);
  offset += 1;
  memcpy(buffer + offset, BASIC_DELIVER_CONTENT_HEADER_1, BASIC_DELIVER_CONTENT_HEADER_SIZE_1);
  offset += BASIC_DELIVER_CONTENT_HEADER_SIZE_1;
  memcpy(buffer + offset, &body_size, sizeof(uint64_t));
  offset += sizeof(uint64_t);
  memcpy(buffer + offset, BASIC_DELIVER_CONTENT_HEADER_2, BASIC_DELIVER_CONTENT_HEADER_SIZE_2);
  offset += BASIC_DELIVER_CONTENT_HEADER_SIZE_2;
  memcpy(buffer + offset, &type, sizeof(uint8_t));
  offset += sizeof(uint8_t);
  memcpy(buffer + offset, &channel, sizeof(uint16_t));
  offset += sizeof(uint16_t);
  memcpy(buffer + offset, &payload_size, sizeof(uint32_t));
  offset += sizeof(uint32_t);
  memcpy(buffer + offset, data, strlen(data));
  offset += strlen(data);
  memcpy(buffer + offset, &end, 1);
  offset += 1;

	write_exact(fd, buffer, offset);
}

//retorna 0 se leu o basic ack corretamente
int read_basic_ack(int fd){
  char queue_name[MAXLINE+1];
	if(read_AMQP_frame(fd, queue_name) == 4) return 0;
  return 1;
}
