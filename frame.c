#include "frame.h"

int read_AMQP_frame(int fd, char data[]){
	char buffer8[sizeof(uint8_t)];
	char buffer16[sizeof(uint16_t)];
	char buffer32[sizeof(uint32_t)];
	uint8_t type;
	uint16_t channel;
	uint32_t payload_size;
	uint8_t payload[MAXLINE+1];
	uint8_t frame_end;

	if(read_exact(fd, buffer8, sizeof(uint8_t)) < 0){
    return 0;
  }
	type = *((uint8_t*)buffer8);

	if (read_exact(fd, buffer16, sizeof(uint16_t)) < 0) return 0;
	channel = ntohs(*((uint16_t*)buffer16));

	if (read_exact(fd, buffer32, sizeof(uint32_t)) < 0) return 0;
	payload_size = ntohl(*((uint32_t*)buffer32));

	if (payload_size > MAXLINE || read_exact(fd, payload, payload_size) < 0) return 0;

	if (read_exact(fd, buffer8, sizeof(uint8_t)) < 0) return 0;
	frame_end = *((uint8_t*)buffer8);

  if(type == 1) return treat_method(payload, data);
  if(type == 2);
  if(type == 3) treat_content_body(payload, payload_size, data);

	return 0;
}

int treat_method(uint8_t payload[], char queue_name[]){
	uint16_t class_id;
	uint16_t method_id;

	class_id = ntohs(*((uint16_t*)(payload)));
	method_id = ntohs(*((uint16_t*)(payload + sizeof(uint16_t))));

	if(class_id == 50 && method_id == 10){
    read_queue_declare(payload, queue_name);
    return 1;
	}

	if(class_id == 60 && method_id == 20){
    read_queue_consume(payload, queue_name);
    return 2;
	}

	if(class_id == 60 && method_id == 40){
    read_queue_publish(payload, queue_name);
    return 3;
	}

  if(class_id == 60 && method_id == 80) return 4;
}

void treat_content_body(uint8_t payload[], uint8_t payload_size, char data[]){
  for(int i=0; i<payload_size; i++){
    data[i] = *((uint8_t*)(payload + i * sizeof(char)));
  }
  data[payload_size] = '\0';
}

void read_queue_declare(uint8_t payload[], char queue_name[]){
    size_t payload_state = 2*sizeof(uint16_t);

		uint16_t ticket = ntohs(*((uint16_t*)(payload + payload_state)));
		payload_state += sizeof(uint16_t);

		uint8_t queue_name_size = *((uint8_t*)(payload + payload_state));
		payload_state += sizeof(uint8_t);

		for(int i=0; i<queue_name_size; i++){
			queue_name[i] = *((uint8_t*)(payload + payload_state + i * sizeof(char)));
		}

    queue_name[queue_name_size] = '\0';

		payload_state += (queue_name_size) * sizeof(char);
}

void read_queue_consume(uint8_t payload[], char queue_name[]){
    size_t payload_state = 2*sizeof(uint16_t);

		uint16_t ticket = ntohs(*((uint16_t*)(payload + payload_state)));
		payload_state += sizeof(uint16_t);

		uint8_t queue_name_size = *((uint8_t*)(payload + payload_state));
		payload_state += sizeof(uint8_t);

		for(int i=0; i<queue_name_size; i++){
			queue_name[i] = *((uint8_t*)(payload + payload_state + i * sizeof(char)));
		}

    queue_name[queue_name_size] = '\0';

		payload_state += (queue_name_size) * sizeof(char);
}

void read_queue_publish(uint8_t payload[], char queue_name[]){
    size_t payload_state = 2*sizeof(uint16_t);

		uint16_t ticket = ntohs(*((uint16_t*)(payload + payload_state)));
		payload_state += sizeof(uint16_t);

		uint8_t exchange = *((uint8_t*)(payload + payload_state));
		payload_state += sizeof(uint8_t);

		uint8_t queue_name_size = *((uint8_t*)(payload + payload_state));
		payload_state += sizeof(uint8_t);

		for(int i=0; i<queue_name_size; i++){
			queue_name[i] = *((uint8_t*)(payload + payload_state + i * sizeof(char)));
		}

    queue_name[queue_name_size] = '\0';

		payload_state += (queue_name_size) * sizeof(char);
}
